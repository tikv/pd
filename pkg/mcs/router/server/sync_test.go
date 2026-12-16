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
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"

	"github.com/tikv/pd/pkg/utils/grpcutil"
)

// unavailableRegionSyncServer accepts the client request, then fails Recv with Unavailable.
type unavailableRegionSyncServer struct {
	pdpb.UnimplementedPDServer
	started chan struct{}
}

func (s *unavailableRegionSyncServer) SyncRegions(stream pdpb.PD_SyncRegionsServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	select {
	case s.started <- struct{}{}:
	default:
	}
	return status.Error(codes.Unavailable, "leader unavailable")
}

func TestRegionSyncerRecvErrorTriggersMembershipCheck(t *testing.T) {
	defer goleak.VerifyNone(t)
	re := require.New(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	re.NoError(err)
	remote := &unavailableRegionSyncServer{started: make(chan struct{}, 1)}
	grpcServer := grpc.NewServer()
	pdpb.RegisterPDServer(grpcServer, remote)
	served := make(chan error, 1)
	go func() { served <- grpcServer.Serve(listener) }()
	defer func() {
		grpcServer.Stop()
		re.NoError(<-served)
	}()

	syncer := NewRegionSyncer(t.Context(), nil, nil, &grpcutil.TLSConfig{}, "test", "")
	syncer.pdLeaderAddr.Store("http://" + listener.Addr().String())
	defer syncer.Stop()
	syncer.startSyncWithLeader()
	select {
	case <-remote.started:
	case <-time.After(5 * retryInterval):
		t.Fatal("region sync stream did not reach the server")
	}
	select {
	case <-syncer.checkMembershipCh:
	case <-time.After(5 * retryInterval):
		t.Fatal("membership check was not triggered within 5s after a non-canceled receive error")
	}
}

type holdRegionSyncServer struct {
	pdpb.UnimplementedPDServer
	started chan struct{}
}

func (s *holdRegionSyncServer) SyncRegions(stream pdpb.PD_SyncRegionsServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	select {
	case s.started <- struct{}{}:
	default:
	}
	<-stream.Context().Done()
	return status.Error(codes.Canceled, "client canceled")
}

func TestRegionSyncerLocalCancelDoesNotTriggerMembershipCheck(t *testing.T) {
	defer goleak.VerifyNone(t)
	re := require.New(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	re.NoError(err)
	remote := &holdRegionSyncServer{started: make(chan struct{}, 1)}
	grpcServer := grpc.NewServer()
	pdpb.RegisterPDServer(grpcServer, remote)
	served := make(chan error, 1)
	go func() { served <- grpcServer.Serve(listener) }()
	defer func() {
		grpcServer.Stop()
		re.NoError(<-served)
	}()

	syncer := NewRegionSyncer(t.Context(), nil, nil, &grpcutil.TLSConfig{}, "test", "")
	syncer.pdLeaderAddr.Store("http://" + listener.Addr().String())
	defer syncer.Stop()
	syncer.startSyncWithLeader()
	select {
	case <-remote.started:
	case <-time.After(5 * retryInterval):
		t.Fatal("region sync stream did not reach the server")
	}
	syncer.Stop()
	re.Empty(syncer.checkMembershipCh)
	re.Empty(syncer.reconnectCh)
}

const (
	disableClientStreamingFailpoint     = "github.com/tikv/pd/pkg/mcs/router/server/disableClientStreaming"
	pauseBeforeSyncRegionRetryFailpoint = "github.com/tikv/pd/pkg/mcs/router/server/pauseBeforeSyncRegionRetry"
)

// TestRegionSyncerSyncRegionErrorTriggersMembershipCheck covers the membership
// check after syncRegion returns a non-canceled error. A handler status is
// delivered to Recv, so disableClientStreaming replaces that result.
func TestRegionSyncerSyncRegionErrorTriggersMembershipCheck(t *testing.T) {
	defer goleak.VerifyNone(t)
	re := require.New(t)
	re.NoError(failpoint.Enable(disableClientStreamingFailpoint, "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable(disableClientStreamingFailpoint))
	}()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	re.NoError(err)
	remote := &holdRegionSyncServer{started: make(chan struct{}, 1)}
	grpcServer := grpc.NewServer()
	pdpb.RegisterPDServer(grpcServer, remote)
	served := make(chan error, 1)
	go func() { served <- grpcServer.Serve(listener) }()
	defer func() {
		grpcServer.Stop()
		re.NoError(<-served)
	}()

	syncer := NewRegionSyncer(t.Context(), nil, nil, &grpcutil.TLSConfig{}, "test", "")
	syncer.pdLeaderAddr.Store("http://" + listener.Addr().String())
	defer syncer.Stop()

	syncer.startSyncWithLeader()
	select {
	case <-remote.started:
	case <-time.After(5 * retryInterval):
		t.Fatal("region sync stream did not reach the server")
	}
	select {
	case <-syncer.checkMembershipCh:
	case <-time.After(5 * retryInterval):
		t.Fatal("membership check was not triggered within 5s after syncRegion failed")
	}
}

func TestRegionSyncerSyncRegionErrorCancelDoesNotTriggerMembershipCheck(t *testing.T) {
	defer goleak.VerifyNone(t)
	re := require.New(t)
	re.NoError(failpoint.Enable(disableClientStreamingFailpoint, "return(true)"))
	paused := make(chan struct{})
	release := make(chan struct{})
	var signalPaused sync.Once
	re.NoError(failpoint.EnableCall(pauseBeforeSyncRegionRetryFailpoint, func() {
		signalPaused.Do(func() { close(paused) })
		<-release
	}))
	defer func() {
		re.NoError(failpoint.Disable(disableClientStreamingFailpoint))
		re.NoError(failpoint.Disable(pauseBeforeSyncRegionRetryFailpoint))
	}()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	re.NoError(err)
	remote := &holdRegionSyncServer{started: make(chan struct{}, 1)}
	grpcServer := grpc.NewServer()
	pdpb.RegisterPDServer(grpcServer, remote)
	served := make(chan error, 1)
	go func() { served <- grpcServer.Serve(listener) }()
	defer func() {
		grpcServer.Stop()
		re.NoError(<-served)
	}()

	syncer := NewRegionSyncer(t.Context(), nil, nil, &grpcutil.TLSConfig{}, "test", "")
	syncer.pdLeaderAddr.Store("http://" + listener.Addr().String())
	defer syncer.Stop()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	syncer.startSyncWithLeader()
	select {
	case <-paused:
	case <-time.After(5 * retryInterval):
		t.Fatal("region sync did not pause before the retry wait")
	}
	syncer.cancelFunc()
	close(release)
	syncer.Stop()
	re.Empty(syncer.checkMembershipCh)
}
