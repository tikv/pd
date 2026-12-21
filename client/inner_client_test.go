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
}

func (s *serviceModeTestPD) GetMembers(context.Context, *pdpb.GetMembersRequest) (*pdpb.GetMembersResponse, error) {
	member := &pdpb.Member{MemberId: 1, ClientUrls: []string{s.url}}
	return &pdpb.GetMembersResponse{Header: &pdpb.ResponseHeader{ClusterId: 1}, Members: []*pdpb.Member{member}, Leader: member}, nil
}

func (s *serviceModeTestPD) GetClusterInfo(context.Context, *pdpb.GetClusterInfoRequest) (*pdpb.GetClusterInfoResponse, error) {
	if s.unimplemented {
		return nil, status.Error(codes.Unimplemented, "GetClusterInfo is unavailable")
	}
	return &pdpb.GetClusterInfoResponse{
		Header: &pdpb.ResponseHeader{ClusterId: 1}, ServiceModes: []pdpb.ServiceMode{pdpb.ServiceMode_PD_SVC_MODE}, TsoUrls: []string{s.url},
	}, nil
}

func (*serviceModeTestPD) Get(context.Context, *meta_storagepb.GetRequest) (*meta_storagepb.GetResponse, error) {
	return &meta_storagepb.GetResponse{Header: &meta_storagepb.ResponseHeader{Revision: 1}}, nil
}

type serviceModeTestTSO struct {
	tsopb.UnimplementedTSOServer
	pd          *serviceModeTestPD
	url         string
	failFind    atomic.Bool
	finds       atomic.Int32
	findStarted chan struct{}
	releaseFind <-chan struct{}
}

func (s *serviceModeTestTSO) FindGroupByKeyspaceID(ctx context.Context, _ *tsopb.FindGroupByKeyspaceIDRequest) (*tsopb.FindGroupByKeyspaceIDResponse, error) {
	s.finds.Add(1)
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
	if s.failFind.Load() {
		return nil, status.Error(codes.Unavailable, "tso is not ready")
	}
	return &tsopb.FindGroupByKeyspaceIDResponse{
		Header: &tsopb.ResponseHeader{ClusterId: 1}, ModRevision: 1,
		KeyspaceGroup: &tsopb.KeyspaceGroup{Members: []*tsopb.KeyspaceGroupMember{{Address: s.url, IsPrimary: true}}},
	}, nil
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
	go func() { _ = server.Serve(listener) }()
	options = append(options, opt.WithMaxErrorRetry(1))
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
		c.inner.setServiceMode(pdpb.ServiceMode_API_SVC_MODE)
		require.Equal(t, pdpb.ServiceMode_API_SVC_MODE, c.inner.serviceMode)
		require.Equal(t, tsoProviderPD, c.inner.getTSOProvider())
		require.NotNil(t, c.inner.getResourceManagerDiscovery())
		require.Zero(t, server.finds.Load())
		c.inner.setServiceMode(pdpb.ServiceMode_PD_SVC_MODE)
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
		for _, mode := range []string{"default", "labeled", "reserved_le_label_client", "reserved_le_label_resource_group"} {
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
