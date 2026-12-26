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

package pd

import (
	"context"
	"errors"
	"maps"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/client/clients/tso"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/circuitbreaker"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	resourcegroupmetrics "github.com/tikv/pd/client/resource_group/controller/metrics"
	sd "github.com/tikv/pd/client/servicediscovery"
)

type serviceModeTestPD struct {
	*tsoRetryTestServer
	meta_storagepb.UnimplementedMetaStorageServer
	url           string
	unimplemented bool
	tsoURLs       atomic.Pointer[[]string]
}

func (s *serviceModeTestPD) GetMembers(context.Context, *pdpb.GetMembersRequest) (*pdpb.GetMembersResponse, error) {
	member := &pdpb.Member{MemberId: 1, ClientUrls: []string{s.url}}
	return &pdpb.GetMembersResponse{Header: &pdpb.ResponseHeader{ClusterId: 1}, Members: []*pdpb.Member{member}, Leader: member}, nil
}

func (s *serviceModeTestPD) GetClusterInfo(context.Context, *pdpb.GetClusterInfoRequest) (*pdpb.GetClusterInfoResponse, error) {
	if s.unimplemented {
		return nil, status.Error(codes.Unimplemented, "GetClusterInfo is unavailable")
	}
	tsoURLs := []string{s.url}
	if urls := s.tsoURLs.Load(); urls != nil {
		tsoURLs = *urls
	}
	return &pdpb.GetClusterInfoResponse{
		Header: &pdpb.ResponseHeader{ClusterId: 1}, ServiceModes: []pdpb.ServiceMode{pdpb.ServiceMode_PD_SVC_MODE}, TsoUrls: tsoURLs,
	}, nil
}

func (*serviceModeTestPD) Get(context.Context, *meta_storagepb.GetRequest) (*meta_storagepb.GetResponse, error) {
	return &meta_storagepb.GetResponse{Header: &meta_storagepb.ResponseHeader{Revision: 1}}, nil
}

type serviceModeTestTSO struct {
	tsopb.UnimplementedTSOServer
	pd            *serviceModeTestPD
	url           string
	failFind      atomic.Bool
	failFindAfter atomic.Int32
	finds         atomic.Int32
	primaryURL    atomic.Pointer[string]
	secondaryURLs atomic.Pointer[[]string]
	tsoRequests   atomic.Int32
	logical       atomic.Int64
	findStarted   chan struct{}
	releaseFind   <-chan struct{}
}

func (s *serviceModeTestTSO) FindGroupByKeyspaceID(ctx context.Context, _ *tsopb.FindGroupByKeyspaceIDRequest) (*tsopb.FindGroupByKeyspaceIDResponse, error) {
	finds := s.finds.Add(1)
	if s.findStarted != nil {
		select {
		case s.findStarted <- struct{}{}:
		default:
		}
		select {
		case <-s.releaseFind:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if limit := s.failFindAfter.Load(); s.failFind.Load() || limit > 0 && finds > limit {
		return nil, status.Error(codes.Unavailable, "tso is not ready")
	}
	primaryURL := s.url
	if url := s.primaryURL.Load(); url != nil {
		primaryURL = *url
	}
	members := []*tsopb.KeyspaceGroupMember{{Address: primaryURL, IsPrimary: true}}
	if urls := s.secondaryURLs.Load(); urls != nil {
		for _, url := range *urls {
			members = append(members, &tsopb.KeyspaceGroupMember{Address: url})
		}
	}
	return &tsopb.FindGroupByKeyspaceIDResponse{
		Header: &tsopb.ResponseHeader{ClusterId: 1}, ModRevision: 1,
		KeyspaceGroup: &tsopb.KeyspaceGroup{Members: members},
	}, nil
}

func (s *serviceModeTestTSO) Tso(stream tsopb.TSO_TsoServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		s.tsoRequests.Add(1)
		if err := stream.Send(&tsopb.TsoResponse{
			Header:    &tsopb.ResponseHeader{ClusterId: 1},
			Count:     req.GetCount(),
			Timestamp: &pdpb.Timestamp{Physical: 100, Logical: s.logical.Add(int64(req.GetCount()))},
		}); err != nil {
			return err
		}
	}
}

func newServiceModeTestClient(t *testing.T, unimplemented bool, options ...opt.ClientOption) (*client, *serviceModeTestTSO) {
	t.Helper()
	// Drive notifications explicitly so background polling cannot change the mode during assertions.
	const skipModeUpdate = "github.com/tikv/pd/client/servicediscovery/skipUpdateServiceMode"
	require.NoError(t, failpoint.Enable(skipModeUpdate, "return"))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(skipModeUpdate)) })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	url := "http://" + listener.Addr().String()
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	pdServer := &serviceModeTestPD{tsoRetryTestServer: &tsoRetryTestServer{}, url: url, unimplemented: unimplemented}
	tsoServer := &serviceModeTestTSO{url: url, pd: pdServer}
	pdpb.RegisterPDServer(server, pdServer)
	meta_storagepb.RegisterMetaStorageServer(server, pdServer)
	tsopb.RegisterTSOServer(server, tsoServer)
	healthpb.RegisterHealthServer(server, health.NewServer())
	go func() { _ = server.Serve(listener) }()
	options = append([]opt.ClientOption{opt.WithMaxErrorRetry(1)}, options...)
	cli, err := NewClientWithContext(t.Context(), "test", []string{url}, SecurityOption{}, options...)
	require.NoError(t, err)
	t.Cleanup(cli.Close)
	return cli.(*client), tsoServer
}

func TestServiceModeSwitchRetriesFailedInitialization(t *testing.T) {
	c, server := newServiceModeTestClient(t, false)
	oldClient := c.inner.getTSOClient()
	server.failFind.Store(true)
	c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
	require.Same(t, oldClient, c.inner.getTSOClient())
	require.False(t, oldClient.IsClosed())
	require.Equal(t, pdpb.ServiceMode_API_SVC_MODE, c.inner.serviceMode)
	rmDiscovery := c.inner.getResourceManagerDiscovery()
	require.NotNil(t, rmDiscovery, "RM discovery must not depend on TSO initialization")
	require.Positive(t, server.finds.Load(), "the target discovery must have been attempted")
	finds := server.finds.Load()
	c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
	require.Greater(t, server.finds.Load(), finds, "the advertised mode must not suppress a failed TSO retry")
	require.Same(t, oldClient, c.inner.getTSOClient())
	require.Same(t, rmDiscovery, c.inner.getResourceManagerDiscovery(), "TSO retries must preserve RM discovery")
	_, _, err := c.GetTS(t.Context())
	require.NoError(t, err, "the old provider must remain usable")

	server.failFind.Store(false)
	c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
	require.NotSame(t, oldClient, c.inner.getTSOClient())
	require.True(t, oldClient.IsClosed())
	require.Equal(t, pdpb.ServiceMode_API_SVC_MODE, c.inner.serviceMode)
	require.Equal(t, tsoProviderTSOServer, c.inner.getTSOProvider())
	require.Same(t, rmDiscovery, c.inner.getResourceManagerDiscovery())

	c.inner.setServiceMode(pdpb.ServiceMode_PD_SVC_MODE)
	require.Equal(t, tsoProviderPD, c.inner.getTSOProvider())
	require.Nil(t, c.inner.getResourceManagerDiscovery())
	_, _, err = c.GetTS(t.Context())
	require.NoError(t, err)
}

func TestServiceModeRecoveryWithUnavailableFirstTSOServer(t *testing.T) {
	c, healthy := newServiceModeTestClient(t, false)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	unavailable := &serviceModeTestTSO{}
	unavailable.failFind.Store(true)
	tsopb.RegisterTSOServer(server, unavailable)
	go func() { _ = server.Serve(listener) }()
	urls := []string{"http://" + listener.Addr().String(), healthy.url}
	healthy.pd.tsoURLs.Store(&urls)

	oldClient := c.inner.getTSOClient()
	healthy.failFind.Store(true)
	c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
	require.Same(t, oldClient, c.inner.getTSOClient())
	require.False(t, oldClient.IsClosed())
	require.Equal(t, pdpb.ServiceMode_API_SVC_MODE, c.inner.serviceMode)

	finds := healthy.finds.Load()
	healthy.failFind.Store(false)
	// Each new discovery chooses independently. With two URLs, 64 attempts
	// make the probability of missing the healthy endpoint less than 1e-19.
	for range 64 {
		c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
		if c.inner.getTSOProvider() == tsoProviderTSOServer {
			break
		}
	}
	require.Equal(t, tsoProviderTSOServer, c.inner.getTSOProvider(),
		"recovery must reach a healthy TSO server while the first remains unavailable")
	require.Greater(t, healthy.finds.Load(), finds)
	require.Equal(t, healthy.url, c.inner.tsoSvcDiscovery.GetServingURL())
	require.True(t, oldClient.IsClosed())
}

func TestServiceModeSwitchPreservesProviderUntilTSOReady(t *testing.T) {
	for name, retry := range map[string]bool{"initial switch": false, "retry after failure": true} {
		t.Run(name, func(t *testing.T) {
			c, server := newServiceModeTestClient(t, false, opt.WithCustomTimeoutOption(200*time.Millisecond))
			oldClient := c.inner.getTSOClient()
			if retry {
				server.failFind.Store(true)
				c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
				server.failFind.Store(false)
			}
			// The secondary can answer membership queries, but the reported primary
			// only accepts TCP connections and cannot serve gRPC or timestamps.
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, listener.Close()) })
			unavailablePrimary := "http://" + listener.Addr().String()
			server.primaryURL.Store(&unavailablePrimary)
			finds := server.finds.Load()
			c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
			require.Greater(t, server.finds.Load(), finds, "the secondary must answer discovery")
			require.Same(t, oldClient, c.inner.getTSOClient(), "unusable TSO must not replace the active provider")
			require.False(t, oldClient.IsClosed())
			rmDiscovery := c.inner.getResourceManagerDiscovery()
			require.NotNil(t, rmDiscovery)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, _, err = c.GetTS(ctx)
			require.NoError(t, err, "PD must remain usable after unsuccessful TSO preparation")

			server.primaryURL.Store(nil)
			c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
			require.NotSame(t, oldClient, c.inner.getTSOClient())
			require.True(t, oldClient.IsClosed())
			require.Positive(t, server.tsoRequests.Load(), "the replacement must allocate before publication")
			require.Same(t, rmDiscovery, c.inner.getResourceManagerDiscovery())
			_, _, err = c.GetTS(ctx)
			require.NoError(t, err)
		})
	}
}

type serviceModeRejectedTSOStream struct {
	grpc.ClientStream
	sent chan struct{}
}

func (s *serviceModeRejectedTSOStream) SendMsg(any) error {
	select {
	case s.sent <- struct{}{}:
		return nil
	case <-s.Context().Done():
		return s.Context().Err()
	}
}

func (s *serviceModeRejectedTSOStream) RecvMsg(any) error {
	select {
	case <-s.sent:
		return status.Error(codes.FailedPrecondition, "not leader")
	case <-s.Context().Done():
		return s.Context().Err()
	}
}

func TestServiceModeFailedProbeCancelsMembershipRefresh(t *testing.T) {
	var finds atomic.Int32
	var candidateConnections sync.Map
	refreshes := make(chan struct{}, 2)
	c, _ := newServiceModeTestClient(t, false, opt.WithCustomTimeoutOption(100*time.Millisecond),
		opt.WithGRPCDialOptions(
			grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if method == "/tsopb.TSO/FindGroupByKeyspaceID" {
					candidateConnections.Store(cc, struct{}{})
					if finds.Add(1) > 1 {
						select {
						case refreshes <- struct{}{}:
						default:
						}
						<-ctx.Done()
						return ctx.Err()
					}
				}
				return invoke(ctx, method, req, reply, cc, opts...)
			}),
			grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, stream grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				clientStream, err := stream(ctx, desc, cc, method, opts...)
				if err == nil && method == "/tsopb.TSO/Tso" {
					candidateConnections.Store(cc, struct{}{})
					return &serviceModeRejectedTSOStream{ClientStream: clientStream, sent: make(chan struct{}, 1)}, nil
				}
				return clientStream, err
			})))
	oldClient := c.inner.getTSOClient()
	candidate, discovery, err := c.inner.prepareTSOClient(pdpb.ServiceMode_API_SVC_MODE, 1)
	require.NoError(t, err)
	closed := make(chan struct{})
	closeStarted := false
	t.Cleanup(func() {
		c.inner.cancel()
		if !closeStarted {
			candidate.Close()
			discovery.Close()
			return
		}
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Error("failed candidate did not stop after root cancellation")
		}
	})
	// Leave a stream with a known leader error before probing the candidate.
	// The probe then enters the synchronous refresh before completing.
	request, _, err := dispatchTSOAttempt(t.Context(), candidate, nil)
	require.NoError(t, err)
	_, _, err = request.Wait()
	require.ErrorContains(t, err, "not leader")
	probeCtx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	request, _, err = dispatchTSOAttempt(probeCtx, candidate, nil)
	require.NoError(t, err)
	// The background discovery loop and dispatcher must both be in a query
	// before its one-second timeout can expire and start another retry.
	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()
	for range 2 {
		select {
		case <-refreshes:
		case <-timer.C:
			t.Fatal("candidate dispatcher did not enter membership refresh")
		}
	}
	_, _, err = request.Wait()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	closeStarted = true
	go func() {
		discovery.Cancel()
		candidate.Close()
		discovery.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("failed candidate cleanup waited for membership retries")
	}
	require.Same(t, oldClient, c.inner.getTSOClient())
	require.False(t, oldClient.IsClosed())
	candidateConnections.Range(func(cc, _ any) bool {
		require.Equal(t, connectivity.Shutdown, cc.(*grpc.ClientConn).GetState())
		return true
	})
	_, _, err = c.GetTS(t.Context())
	require.NoError(t, err, "candidate cleanup must preserve the active provider")
}

func TestServiceModeRollbackReusesRetainedPDProvider(t *testing.T) {
	c, server := newServiceModeTestClient(t, false)
	oldClient := c.inner.getTSOClient()
	server.failFind.Store(true)
	c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
	require.Same(t, oldClient, c.inner.getTSOClient())
	require.NotNil(t, c.inner.getResourceManagerDiscovery())
	c.inner.setServiceMode(pdpb.ServiceMode_PD_SVC_MODE)
	require.Same(t, oldClient, c.inner.getTSOClient())
	require.False(t, oldClient.IsClosed())
	require.Equal(t, pdpb.ServiceMode_PD_SVC_MODE, c.inner.serviceMode)
	require.Nil(t, c.inner.getResourceManagerDiscovery())
	_, _, err := c.GetTS(t.Context())
	require.NoError(t, err)
}

func TestServiceModeRuntimeSwitchUsesSingleInitializationAttempt(t *testing.T) {
	c, server := newServiceModeTestClient(t, false, opt.WithMaxErrorRetry(3))
	oldClient := c.inner.getTSOClient()
	server.failFind.Store(true)
	finds := server.finds.Load()
	c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
	require.Equal(t, int32(1), server.finds.Load()-finds, "runtime switching must return after one initialization attempt")
	require.Same(t, oldClient, c.inner.getTSOClient())
	require.NotNil(t, c.inner.getResourceManagerDiscovery(), "failed TSO initialization must not delay RM discovery")

	finds = server.finds.Load()
	c.ResetTSOClient()
	require.Equal(t, int32(3), server.finds.Load()-finds, "explicit reset must retain the configured initialization budget")
	require.Same(t, oldClient, c.inner.getTSOClient())
}

func TestServiceModeRecoveryDoesNotWaitForMembershipRefresh(t *testing.T) {
	c, server := newServiceModeTestClient(t, false, opt.WithCustomTimeoutOption(200*time.Millisecond))
	oldClient := c.inner.getTSOClient()
	server.failFind.Store(true)
	c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
	require.Same(t, oldClient, c.inner.getTSOClient())
	rmDiscovery := c.inner.getResourceManagerDiscovery()
	require.NotNil(t, rmDiscovery)

	// Recovery learns a usable primary once. Later membership queries fail,
	// while that primary continues serving timestamps.
	finds := server.finds.Load()
	server.failFindAfter.Store(finds + 1)
	server.failFind.Store(false)
	switched := make(chan struct{})
	go func() {
		c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
		close(switched)
	}()
	t.Cleanup(func() {
		c.inner.cancel()
		select {
		case <-switched:
		case <-time.After(5 * time.Second):
			t.Error("service-mode recovery did not stop after cancellation")
		}
	})
	select {
	case <-switched:
	case <-time.After(time.Second):
		require.Greater(t, server.finds.Load(), finds, "recovery must attempt discovery")
		t.Fatal("runtime recovery waited for a redundant membership refresh")
	}
	require.NotSame(t, oldClient, c.inner.getTSOClient())
	require.True(t, oldClient.IsClosed())
	require.Equal(t, tsoProviderTSOServer, c.inner.getTSOProvider())
	require.Positive(t, server.tsoRequests.Load(), "the replacement must serve TSO before publication")
	require.Same(t, rmDiscovery, c.inner.getResourceManagerDiscovery())
	_, _, err := c.GetTS(t.Context())
	require.NoError(t, err)
}

func TestServiceModeSwitchIgnoresPDOnlyFollowerProxy(t *testing.T) {
	for _, duringSwitch := range []bool{false, true} {
		name := "enabled before switch"
		if duringSwitch {
			name = "enabled during switch"
		}
		t.Run(name, func(t *testing.T) {
			c, primary := newServiceModeTestClient(t, false, opt.WithCustomTimeoutOption(200*time.Millisecond))
			oldClient := c.inner.getTSOClient()
			var secondaryRequests atomic.Int32
			var secondaryURLs []string
			for range 2 {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				require.NoError(t, err)
				secondary := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
					secondaryRequests.Add(1)
					<-stream.Context().Done()
					return stream.Context().Err()
				}))
				t.Cleanup(secondary.Stop)
				go func() { _ = secondary.Serve(listener) }()
				secondaryURLs = append(secondaryURLs, "http://"+listener.Addr().String())
			}
			primary.secondaryURLs.Store(&secondaryURLs)
			primary.findStarted = make(chan struct{}, 1)
			releaseFind := make(chan struct{})
			primary.releaseFind = releaseFind
			release := sync.OnceFunc(func() { close(releaseFind) })
			t.Cleanup(release)
			if !duringSwitch {
				require.NoError(t, c.UpdateOption(opt.EnableTSOFollowerProxy, true))
			}
			switched := make(chan struct{})
			go func() {
				c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
				close(switched)
			}()
			select {
			case <-primary.findStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("standalone discovery did not start")
			}
			if duringSwitch {
				require.NoError(t, c.UpdateOption(opt.EnableTSOFollowerProxy, true))
			}
			release()
			select {
			case <-switched:
			case <-time.After(5 * time.Second):
				t.Fatal("service-mode switch did not finish")
			}
			// A second notification must not restart a failing proxy-based probe.
			c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
			require.Equal(t, tsoProviderTSOServer, c.inner.getTSOProvider(),
				"healthy primary must be installed despite unresponsive secondaries")
			require.True(t, oldClient.IsClosed())
			require.Positive(t, primary.tsoRequests.Load(), "readiness must reach the healthy primary")
			require.Zero(t, secondaryRequests.Load(), "standalone TSO must not health-check secondary members")
			require.True(t, c.inner.option.GetEnableTSOFollowerProxy(), "the shared PD option must be preserved")
			_, _, err := c.GetTS(t.Context())
			require.NoError(t, err)

			c.inner.setServiceMode(pdpb.ServiceMode_PD_SVC_MODE)
			require.Equal(t, tsoProviderPD, c.inner.getTSOProvider())
			require.True(t, c.inner.option.GetEnableTSOFollowerProxy())
			_, _, err = c.GetTS(t.Context())
			require.NoError(t, err, "PD follower proxy must remain usable after switching back")
		})
	}
}

type serviceModeRecoveryTestPD struct {
	*serviceModeTestPD
	mode atomic.Int32
}

func (s *serviceModeRecoveryTestPD) GetClusterInfo(context.Context, *pdpb.GetClusterInfoRequest) (*pdpb.GetClusterInfoResponse, error) {
	mode := pdpb.ServiceMode(s.mode.Load())
	response := &pdpb.GetClusterInfoResponse{
		Header: &pdpb.ResponseHeader{ClusterId: 1}, ServiceModes: []pdpb.ServiceMode{mode},
	}
	if mode == pdpb.ServiceMode_API_SVC_MODE {
		response.TsoUrls = []string{s.url}
	}
	return response, nil
}

func TestServiceModeRecoveryObservesPDMode(t *testing.T) {
	const fastModeUpdate = "github.com/tikv/pd/client/servicediscovery/fastUpdateServiceMode"
	require.NoError(t, failpoint.Enable(fastModeUpdate, "return(true)"))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(fastModeUpdate)) })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	url := "http://" + listener.Addr().String()
	pdServer := &serviceModeRecoveryTestPD{
		serviceModeTestPD: &serviceModeTestPD{tsoRetryTestServer: &tsoRetryTestServer{}, url: url},
	}
	pdServer.mode.Store(int32(pdpb.ServiceMode_API_SVC_MODE))
	tsoServer := &serviceModeTestTSO{url: url, pd: pdServer.serviceModeTestPD}
	tsoServer.failFind.Store(true)
	pdpb.RegisterPDServer(server, pdServer)
	meta_storagepb.RegisterMetaStorageServer(server, pdServer)
	tsopb.RegisterTSOServer(server, tsoServer)
	go func() { _ = server.Serve(listener) }()

	cli, err := NewClientWithContext(t.Context(), "test", []string{url}, SecurityOption{},
		opt.WithMaxErrorRetry(3), opt.WithEnableRouterClient(false))
	require.NoError(t, err)
	t.Cleanup(cli.Close)
	c := cli.(*client)
	require.Nil(t, c.inner.getTSOClient(), "cold API-mode initialization must have failed")
	finds := tsoServer.finds.Load()
	require.GreaterOrEqual(t, finds, int32(3), "startup must retain its initialization retry budget")
	require.Eventually(t, func() bool {
		return tsoServer.finds.Load() > finds
	}, 2*time.Second, 10*time.Millisecond, "a same-mode recovery attempt must occur")

	pdServer.mode.Store(int32(pdpb.ServiceMode_PD_SVC_MODE))
	// Separate the 10 ms mode poll from the obsolete three-second retry budget.
	require.Eventually(t, func() bool {
		return c.inner.getTSOClient() != nil
	}, 700*time.Millisecond, 10*time.Millisecond,
		"obsolete API-mode discovery must not delay PD-mode recovery")
	physical, _, err := c.GetTS(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(100), physical)
}

func TestServiceModeSwitchCompatibility(t *testing.T) {
	t.Run("older server", func(t *testing.T) {
		c, server := newServiceModeTestClient(t, true)
		require.Equal(t, pdpb.ServiceMode_PD_SVC_MODE, c.inner.serviceMode)
		require.Equal(t, tsoProviderPD, c.inner.getTSOProvider())
		require.Zero(t, server.finds.Load())
		_, _, err := c.GetTS(t.Context())
		require.NoError(t, err)
	})
	t.Run("proxy only affects tso", func(t *testing.T) {
		c, server := newServiceModeTestClient(t, false, opt.WithTSOServerProxyOption(true))
		oldClient := c.inner.getTSOClient()
		c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
		require.Same(t, oldClient, c.inner.getTSOClient())
		require.Equal(t, pdpb.ServiceMode_API_SVC_MODE, c.inner.serviceMode)
		require.Equal(t, tsoProviderPD, c.inner.getTSOProvider())
		require.NotNil(t, c.inner.getResourceManagerDiscovery())
		require.Zero(t, server.finds.Load())
		c.inner.setServiceMode(pdpb.ServiceMode_PD_SVC_MODE)
		require.Same(t, oldClient, c.inner.getTSOClient())
		require.Nil(t, c.inner.getResourceManagerDiscovery())
		_, _, err := c.GetTS(t.Context())
		require.NoError(t, err)
	})
	t.Run("unknown mode", func(t *testing.T) {
		c, _ := newServiceModeTestClient(t, false)
		oldClient := c.inner.getTSOClient()
		for _, mode := range []pdpb.ServiceMode{pdpb.ServiceMode_UNKNOWN_SVC_MODE, pdpb.ServiceMode(100)} {
			c.inner.setServiceMode(mode)
			require.Same(t, oldClient, c.inner.getTSOClient())
			require.Equal(t, pdpb.ServiceMode_PD_SVC_MODE, c.inner.serviceMode)
		}
	})
}

func TestCloseUninitializedTSOClient(t *testing.T) {
	cli := tso.NewClient(t.Context(), opt.NewOption(), sd.NewMockServiceDiscovery(nil, nil), &tso.MSStreamBuilderFactory{})
	require.NotPanics(t, cli.Close)
}

func TestTSOProviderReplacementPreservesRequests(t *testing.T) {
	for _, api := range []string{"async", "sync"} {
		for _, stop := range []string{"replace", "caller cancellation", "deadline", "client cancellation", "provider close"} {
			t.Run(api+"/"+stop, func(t *testing.T) {
				c, server := newServiceModeTestClient(t, false)
				server.pd.received = make(chan struct{})
				server.pd.blockFirst = true
				timeout := 5 * time.Second
				if stop == "deadline" {
					timeout = 100 * time.Millisecond
				}
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				type result struct {
					physical, logical int64
					err               error
				}
				completed := make(chan result, 1)
				var future tso.TSFuture
				if api == "async" {
					future = c.GetTSAsync(ctx)
				} else {
					go func() {
						p, l, err := c.GetTS(ctx)
						completed <- result{p, l, err}
					}()
				}
				select {
				case <-server.pd.received:
				case <-ctx.Done():
					t.Fatal("the first request did not reach the old provider")
				}
				switch stop {
				case "caller cancellation":
					cancel()
				case "deadline":
					<-ctx.Done()
				case "client cancellation":
					c.inner.cancel()
				case "provider close":
					c.inner.getTSOClient().Close()
				}
				if stop != "client cancellation" && stop != "provider close" {
					c.ResetTSOClient()
				}
				if api == "async" {
					p, l, err := future.Wait()
					completed <- result{p, l, err}
				}
				select {
				case got := <-completed:
					switch stop {
					case "replace":
						require.NoError(t, got.err)
						require.Equal(t, int64(100), got.physical)
						require.Equal(t, int64(1), got.logical)
						require.Equal(t, int32(2), server.pd.requests.Load())
					case "deadline":
						require.ErrorIs(t, got.err, context.DeadlineExceeded)
						require.Equal(t, int32(1), server.pd.requests.Load())
					default:
						require.True(t, errors.Is(got.err, context.Canceled) || status.Code(got.err) == codes.Canceled, "%v", got.err)
						require.Equal(t, int32(1), server.pd.requests.Load())
					}
				case <-time.After(5 * time.Second):
					t.Fatal("the timestamp request did not complete")
				}
			})
		}
	}
}

func TestServiceModePreparationKeepsForegroundAvailable(t *testing.T) {
	for name, retry := range map[string]bool{"initial switch": false, "retry after failure": true} {
		t.Run(name, func(t *testing.T) {
			c, server := newServiceModeTestClient(t, false)
			if retry {
				server.failFind.Store(true)
				c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
				server.failFind.Store(false)
			}
			server.findStarted = make(chan struct{}, 1)
			releaseFind := make(chan struct{})
			server.releaseFind = releaseFind
			release := sync.OnceFunc(func() { close(releaseFind) })
			t.Cleanup(release)
			switched := make(chan struct{})
			go func() {
				c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
				close(switched)
			}()
			select {
			case <-server.findStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("target discovery did not start")
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			completed := make(chan error, 1)
			go func() {
				_, _, err := c.GetTS(ctx)
				_ = c.GetResourceManagerServiceURL()
				completed <- err
			}()
			select {
			case err := <-completed:
				require.NoError(t, err, "the old provider must serve while its successor is prepared")
			case <-ctx.Done():
				t.Fatal("foreground timestamp acquisition waited for target discovery")
			}
			reset := make(chan struct{})
			go func() {
				c.ResetTSOClient()
				close(reset)
			}()
			release()
			select {
			case <-switched:
			case <-time.After(5 * time.Second):
				t.Fatal("service-mode switch did not finish")
			}
			select {
			case <-reset:
			case <-time.After(5 * time.Second):
				t.Fatal("concurrent TSO reset did not finish")
			}
			require.Equal(t, tsoProviderTSOServer, c.inner.getTSOProvider())
			rm := c.inner.getResourceManagerDiscovery()
			c.ResetTSOClient()
			require.Same(t, rm, c.inner.getResourceManagerDiscovery(), "a TSO reset must preserve the RM discovery")
		})
	}
}
func TestServiceModePreparationCanceled(t *testing.T) {
	c, server := newServiceModeTestClient(t, false)
	oldClient := c.inner.getTSOClient()
	server.findStarted = make(chan struct{}, 1)
	server.releaseFind = make(chan struct{})
	switched := make(chan struct{})
	go func() {
		c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
		close(switched)
	}()
	select {
	case <-server.findStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("target discovery did not start")
	}
	c.inner.cancel()
	select {
	case <-switched:
	case <-time.After(5 * time.Second):
		t.Fatal("canceled preparation did not stop")
	}
	require.Same(t, oldClient, c.inner.getTSOClient())
	require.Equal(t, pdpb.ServiceMode_PD_SVC_MODE, c.inner.serviceMode)
	require.Nil(t, c.inner.getResourceManagerDiscovery())
}

func TestTSOProviderCleanupKeepsForegroundAvailable(t *testing.T) {
	c, _ := newServiceModeTestClient(t, false)
	c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
	discovery := &delayedDialServiceDiscovery{
		ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
		dialStarted:      make(chan struct{}), resumeDial: make(chan struct{}), dialFinished: make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(discovery.resumeDial) })
	t.Cleanup(release)
	oldClient := tso.NewClient(c.inner.ctx, c.inner.option, discovery, &tso.MSStreamBuilderFactory{})
	t.Cleanup(func() {
		release()
		oldClient.Close()
		discovery.Close()
	})
	oldClient.Setup()
	select {
	case <-discovery.dialStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("old provider connection update did not start")
	}
	c.inner.Lock()
	initialClient := c.inner.tsoClient
	initialDiscovery := c.inner.tsoSvcDiscovery
	c.inner.tsoClient, c.inner.tsoSvcDiscovery = oldClient, discovery
	c.inner.Unlock()
	initialClient.Close()
	initialDiscovery.Close()
	reset := make(chan struct{})
	go func() {
		c.inner.setServiceMode(pdpb.ServiceMode_PD_SVC_MODE)
		close(reset)
	}()
	require.Eventually(t, oldClient.IsClosed, 5*time.Second, time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	completed := make(chan error, 1)
	go func() {
		_, _, err := c.GetTS(ctx)
		completed <- err
	}()
	select {
	case err := <-completed:
		require.NoError(t, err, "the new provider must serve while the old connection update stops")
	case <-ctx.Done():
		t.Fatal("foreground timestamp acquisition waited for old provider cleanup")
	}
	release()
	select {
	case <-reset:
	case <-time.After(5 * time.Second):
		t.Fatal("provider cleanup did not finish")
	}
	conn, ok := discovery.clientConns.Load("http://127.0.0.1:1")
	require.True(t, ok)
	require.Equal(t, connectivity.Shutdown, conn.(*grpc.ClientConn).GetState())
	require.Nil(t, c.inner.getResourceManagerDiscovery())
}

type delayedDialServiceDiscovery struct {
	sd.ServiceDiscovery
	dialStarted  chan struct{}
	resumeDial   chan struct{}
	dialFinished chan struct{}
	dialOnce     sync.Once
	dialErr      error
	clientConns  sync.Map
}

func (*delayedDialServiceDiscovery) ExecAndAddLeaderSwitchedCallback(callback sd.LeaderSwitchedCallbackFunc) {
	_ = callback("http://127.0.0.1:1")
}

func (s *delayedDialServiceDiscovery) GetOrCreateGRPCConn(url string) (*grpc.ClientConn, error) {
	s.dialOnce.Do(func() {
		close(s.dialStarted)
		<-s.resumeDial
		_, s.dialErr = grpcutil.GetOrCreateGRPCConn(context.Background(), &s.clientConns, url, nil)
		close(s.dialFinished)
	})
	if s.dialErr != nil {
		return nil, s.dialErr
	}
	// The update was canceled while dialing, so no TSO stream is needed.
	return nil, context.Canceled
}

func (s *delayedDialServiceDiscovery) Close() {
	s.clientConns.Range(func(_, value any) bool {
		_ = value.(*grpc.ClientConn).Close()
		return true
	})
}

func TestCloseWaitsForTSOConnectionsBeforeClosingDiscovery(t *testing.T) {
	re := require.New(t)
	discovery := &delayedDialServiceDiscovery{
		ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
		dialStarted:      make(chan struct{}),
		resumeDial:       make(chan struct{}),
		dialFinished:     make(chan struct{}),
	}
	resumeDial := sync.OnceFunc(func() { close(discovery.resumeDial) })
	t.Cleanup(discovery.Close)
	t.Cleanup(resumeDial)
	keeper := &serviceModeKeeper{
		tsoSvcDiscovery: discovery,
		tsoClient: tso.NewClient(context.Background(), opt.NewOption(),
			discovery, &tso.MSStreamBuilderFactory{}),
	}
	t.Cleanup(func() {
		resumeDial()
		keeper.close()
	})
	keeper.tsoClient.Setup()
	select {
	case <-discovery.dialStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("TSO connection update did not start")
	}

	closed := make(chan struct{})
	go func() {
		keeper.close()
		close(closed)
	}()
	// Keep the dial in flight until shutdown either completes or waits for it.
	select {
	case <-closed:
	case <-time.After(100 * time.Millisecond):
	}
	resumeDial()
	select {
	case <-discovery.dialFinished:
	case <-time.After(5 * time.Second):
		t.Fatal("TSO connection update did not finish")
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("TSO client did not close")
	}

	re.NoError(discovery.dialErr)
	conn, ok := discovery.clientConns.Load("http://127.0.0.1:1")
	re.True(ok)
	re.Equal(connectivity.Shutdown, conn.(*grpc.ClientConn).GetState(),
		"a connection created during shutdown must be closed")
}

func TestClientMetricsRegistration(t *testing.T) {
	const env = "PD_TEST_CLIENT_METRICS_REGISTRATION"
	mode := os.Getenv(env)
	if mode == "" {
		// Each case needs a fresh default registry and a fresh sync.Once,
		// regardless of which other client tests have already run.
		executable, err := os.Executable()
		require.NoError(t, err)
		for _, mode := range []string{
			"default",
			"labeled",
			"reserved_le_label_client",
			"reserved_le_label_resource_group",
			"direction_const_label",
			"direction_and_exported_direction_const_label",
		} {
			t.Run(mode, func(t *testing.T) {
				t.Setenv(env, mode)
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, executable, "-test.run=^TestClientMetricsRegistration$")
				output, err := cmd.CombinedOutput()
				require.NoError(t, err, "%s", output)
			})
		}
		return
	}
	if strings.HasPrefix(mode, "reserved_le_label_") {
		const want = `"le" is not allowed as label name in histograms`
		register := metrics.InitAndRegisterMetrics
		if mode == "reserved_le_label_resource_group" {
			register = resourcegroupmetrics.InitAndRegisterMetrics
		}
		require.PanicsWithValue(t, want, func() {
			register(prometheus.Labels{"le": "1"})
		})
		return
	}
	if mode == "direction_const_label" || mode == "direction_and_exported_direction_const_label" {
		constLabels := prometheus.Labels{"direction": "inbound"}
		wantAliasedLabels := prometheus.Labels{"exported_direction": "inbound"}
		if mode == "direction_and_exported_direction_const_label" {
			constLabels["exported_direction"] = "x"
			wantAliasedLabels = prometheus.Labels{
				"exported_direction":          "x",
				"exported_exported_direction": "inbound",
			}
		}
		orig := maps.Clone(constLabels)
		require.NotPanics(t, func() {
			metrics.InitAndRegisterMetrics(constLabels)
		})
		require.Equal(t, orig, constLabels, "InitAndRegisterMetrics must not mutate caller constLabels")

		resourcegroupmetrics.TokenConsumedByTypeCounter.WithLabelValues("rg", "rru", "charge").Add(3)
		resourcegroupmetrics.TokenConsumedByTypeCounter.WithLabelValues("rg", "wru", "refund").Add(2)
		resourcegroupmetrics.WriteByteCost.WithLabelValues("rg", "charge").Add(10)
		resourcegroupmetrics.WriteByteCost.WithLabelValues("rg", "refund").Add(4)
		resourcegroupmetrics.ReadByteCost.WithLabelValues("rg").Add(7)

		families, err := prometheus.DefaultGatherer.Gather()
		require.NoError(t, err)
		byName := make(map[string][]*dto.Metric, len(families))
		for _, family := range families {
			byName[family.GetName()] = family.GetMetric()
		}
		assertCounter := func(metricName string, wantLabels prometheus.Labels, wantVal float64) {
			t.Helper()
			for _, sample := range byName[metricName] {
				got := make(prometheus.Labels, len(sample.GetLabel()))
				for _, lp := range sample.GetLabel() {
					got[lp.GetName()] = lp.GetValue()
				}
				if maps.Equal(got, wantLabels) {
					require.InDelta(t, wantVal, sample.GetCounter().GetValue(), 0, metricName)
					return
				}
			}
			t.Fatalf("sample not found for %s with labels %v", metricName, wantLabels)
		}

		withLabels := func(base, extra prometheus.Labels) prometheus.Labels {
			merged := maps.Clone(base)
			maps.Copy(merged, extra)
			return merged
		}
		assertCounter("resource_manager_client_resource_group_consume_by_type",
			withLabels(wantAliasedLabels, prometheus.Labels{"resource_group": "rg", "type": "rru", "direction": "charge"}), 3)
		assertCounter("resource_manager_client_resource_group_consume_by_type",
			withLabels(wantAliasedLabels, prometheus.Labels{"resource_group": "rg", "type": "wru", "direction": "refund"}), 2)
		assertCounter("resource_manager_client_resource_write_byte_sum",
			withLabels(wantAliasedLabels, prometheus.Labels{"resource_group": "rg", "direction": "charge"}), 10)
		assertCounter("resource_manager_client_resource_write_byte_sum",
			withLabels(wantAliasedLabels, prometheus.Labels{"resource_group": "rg", "direction": "refund"}), 4)
		assertCounter("resource_manager_client_resource_read_byte_sum",
			withLabels(orig, prometheus.Labels{"resource_group": "rg"}), 7)
		return
	}

	addr, _, cleanup := startTestRMServer(t, "pd")
	t.Cleanup(cleanup)
	newClient := func() *innerClient {
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		c := newInnerClientForRMRouteTest(t, ctx, addr)
		c.cancel = cancel
		t.Cleanup(c.close)
		c.option = opt.NewOption()
		return c
	}
	c := newClient()
	opt.WithInitMetricsOption(false)(c.option) //nolint:staticcheck // Exercise the legacy opt-out.
	require.NoError(t, c.setup())

	breaker := circuitbreaker.NewCircuitBreaker("registration_test", circuitbreaker.AlwaysClosedSettings)
	record := func() {
		metrics.TSOBatchSize.Observe(1)
		metrics.CmdDurationTSO.Observe(1)
		metrics.OngoingRequestCountGauge.WithLabelValues("s1").Inc()
		resourcegroupmetrics.FailedRequestCounter.WithLabelValues("rg", "rg", "err").Inc()
		resourcegroupmetrics.FailedTokenRequestDuration.Observe(1)
		if err := breaker.Execute(func() (circuitbreaker.Overloading, error) {
			return circuitbreaker.No, nil
		}); err != nil {
			t.Error(err)
		}
	}
	record()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		require.False(t, strings.HasPrefix(family.GetName(), "pd_client_"), family.GetName())
		require.False(t, strings.HasPrefix(family.GetName(), "resource_manager_client_"), family.GetName())
	}

	var wantLabels prometheus.Labels
	if mode == "labeled" {
		wantLabels = prometheus.Labels{"keyspace_name": "ks1"}
	}
	labels := maps.Clone(wantLabels)
	const workers, observations = 4, 100
	var wg sync.WaitGroup
	start := make(chan struct{})
	var setupErr error
	if mode == "labeled" {
		labeledClient := newClient()
		opt.WithMetricsLabels(labels)(labeledClient.option) //nolint:staticcheck // Exercise legacy client registration.
		wg.Go(func() {
			<-start
			setupErr = labeledClient.setup()
		})
	}
	for range workers {
		wg.Go(func() {
			<-start
			for range observations {
				record()
			}
		})
		if mode == "default" {
			wg.Go(func() {
				<-start
				metrics.InitAndRegisterMetrics(labels)
			})
		}
	}
	close(start)
	wg.Wait()
	require.NoError(t, setupErr)
	if mode == "labeled" {
		labels["keyspace_name"] = "mutated"
	}
	metrics.InitAndRegisterMetrics(prometheus.Labels{"keyspace_name": "ignored"})
	record()

	families, err = prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	byName := make(map[string][]*dto.Metric, len(families))
	for _, family := range families {
		byName[family.GetName()] = family.GetMetric()
	}
	findMetric := func(name string, matchName, matchValue string) *dto.Metric {
		t.Helper()
		for _, sample := range byName[name] {
			matches := matchName == ""
			var gotLabels prometheus.Labels
			for _, label := range sample.GetLabel() {
				if label.GetName() == matchName && label.GetValue() == matchValue {
					matches = true
				}
				if label.GetName() == "keyspace_name" {
					gotLabels = prometheus.Labels{"keyspace_name": label.GetValue()}
				}
			}
			if matches {
				require.Equal(t, wantLabels, gotLabels, name)
				return sample
			}
		}
		t.Fatalf("sample not found for %s (%s=%q)", name, matchName, matchValue)
		return nil
	}
	const want = workers*observations + 2
	batch := findMetric("pd_client_request_handle_tso_batch_size", "", "")
	require.EqualValues(t, want, batch.GetHistogram().GetSampleCount())
	command := findMetric("pd_client_cmd_handle_cmds_duration_seconds", "type", "tso")
	require.EqualValues(t, want, command.GetHistogram().GetSampleCount())
	ongoing := findMetric("pd_client_request_ongoing_requests_count", "stream", "s1")
	require.InDelta(t, want, ongoing.GetGauge().GetValue(), 0)
	circuit := findMetric("pd_client_request_circuit_breaker_count", "event", "success")
	require.InDelta(t, want, circuit.GetCounter().GetValue(), 0)
	failed := findMetric("resource_manager_client_request_fail", "resource_group", "rg")
	require.InDelta(t, want, failed.GetCounter().GetValue(), 0)
	token := findMetric("resource_manager_client_token_request_duration", "type", "fail")
	require.EqualValues(t, want, token.GetHistogram().GetSampleCount())
}
