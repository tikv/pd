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
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/schedulingpb"

	"github.com/tikv/pd/pkg/core"
	scheduling "github.com/tikv/pd/pkg/mcs/scheduling/server"
	"github.com/tikv/pd/pkg/storage"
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
	proxy := &GrpcServer{Server: &Server{cfg: config.NewConfig()}}
	serve := func(addr string, limit int) net.Listener {
		listener, err := net.Listen("tcp4", addr)
		re.NoError(err)
		transport := grpc.NewServer(grpc.MaxRecvMsgSize(limit))
		(&scheduling.Service{Server: new(scheduling.Server)}).RegisterGRPCService(transport)
		t.Cleanup(transport.Stop)
		go func() { _ = transport.Serve(listener) }()
		return listener
	}
	legacy := serve("127.0.0.1:0", legacyGRPCMaxRecvMsgSize)
	host := "http://" + legacy.Addr().String()
	defer proxy.closeDelegateClient(host)
	dial := func() (*grpc.ClientConn, schedulingpb.Scheduling_RegionHeartbeatClient) {
		conn, err := proxy.getDelegateClient(t.Context(), host)
		re.NoError(err)
		stream, _, _, err := createRegionHeartbeatSchedulingStream(t.Context(), conn)
		re.NoError(err)
		return conn, stream
	}
	oldConn, oldStream := dial()
	re.NoError(legacy.Close())
	serve(legacy.Addr().String(), 150<<20+512<<10)
	request := &schedulingpb.RegionHeartbeatRequest{BucketMeta: &metapb.BucketMeta{Keys: [][]byte{make([]byte, legacyGRPCMaxRecvMsgSize+1)}}}
	_ = oldStream.Send(request)
	errCh := make(chan error, 1)
	forwardRegionHeartbeatToScheduling(nil, oldStream, nil, errCh, func(err error) {
		re.True(needRebuildSchedulingConn(t.Context(), err))
		proxy.closeDelegateClientConn(host, oldConn)
	})
	re.Equal(codes.ResourceExhausted, status.Code(<-errCh))
	newConn, newStream := dial()
	proxy.closeDelegateClientConn(host, oldConn)
	cached, _ := proxy.clientConns.Load(host)
	re.Same(newConn, cached)
	re.NoError(newStream.Send(request))
	_, err := newStream.Recv()
	re.NoError(err)
	for _, err := range []error{io.EOF, status.Error(codes.Unknown, "invalid store ID 2, not found"), status.Error(codes.Canceled, "canceled")} {
		re.False(needRebuildSchedulingConn(t.Context(), err))
	}
	re.False(needRebuildSchedulingConn(oldStream.Context(), status.Error(codes.Unavailable, "unavailable")))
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
	responses []*pdpb.RegionHeartbeatResponse
}

func (s *testPDHeartbeatServer) Send(response *pdpb.RegionHeartbeatResponse) error {
	s.responses = append(s.responses, response)
	return nil
}
