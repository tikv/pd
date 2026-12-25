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

package tso

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	sd "github.com/tikv/pd/client/servicediscovery"
)

type publicationStreamBuilder func(context.Context, context.CancelFunc, time.Duration) (*tsoStream, error)

func (f publicationStreamBuilder) build(ctx context.Context, cancel context.CancelFunc, timeout time.Duration) (*tsoStream, error) {
	return f(ctx, cancel, timeout)
}

type publicationStreamBuilderFactory func(*grpc.ClientConn) tsoStreamBuilder

func (f publicationStreamBuilderFactory) makeBuilder(cc *grpc.ClientConn) tsoStreamBuilder {
	return f(cc)
}

type publicationServiceDiscovery struct {
	sd.ServiceDiscovery
	connections map[string]*grpc.ClientConn
	leader      func() string
	onGetConn   func(string)
	backupURLs  []string
}

func (s *publicationServiceDiscovery) GetOrCreateGRPCConn(url string) (*grpc.ClientConn, error) {
	if s.onGetConn != nil {
		s.onGetConn(url)
	}
	return s.connections[url], nil
}

func (s *publicationServiceDiscovery) GetServiceURLs() []string { return []string{s.leader()} }
func (s *publicationServiceDiscovery) GetServingURL() string    { return s.leader() }
func (s *publicationServiceDiscovery) GetBackupURLs() []string {
	if s.backupURLs != nil {
		return s.backupURLs
	}
	return []string{"backup"}
}

type publicationContext struct {
	context.Context
	beforeErr func()
}

func (c *publicationContext) Err() error {
	c.beforeErr()
	return c.Context.Err()
}

func TestTSOStreamPublicationAfterLeaderChange(t *testing.T) {
	for _, path := range []string{"direct", "forwarding", "late-direct-failure", "mixed-generation-failure", "stale-direct-success", "stale-reuse", "backup-selection", "recovery", "proxy"} {
		transitions := []string{"new-leader", "same-url-new-generation"}
		switch path {
		case "direct":
			transitions = append(transitions, "unchanged-leader")
		case "recovery":
			transitions = append(transitions, "before-new-stream")
		case "late-direct-failure":
			transitions = append(transitions, "same-url-without-stream", "new-leader-with-old-stream", "concurrent-old-direct", "concurrent-old-forward", "multiple-current-routes", "unchanged-leader")
		case "mixed-generation-failure":
			transitions = []string{"new-leader", "new-leader-without-stream"}
		case "stale-direct-success", "stale-reuse":
			transitions = []string{"new-leader-without-stream"}
		case "backup-selection":
			transitions = []string{"during-backup-lookup", "before-backup-lookup", "healthy-backup-after-promotion"}
		}
		for _, transition := range transitions {
			t.Run(path+"/"+transition, func(t *testing.T) {
				re := require.New(t)
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()

				listener, err := net.Listen("tcp", "127.0.0.1:0")
				re.NoError(err)
				server := grpc.NewServer()
				healthServer := health.NewServer()
				healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
				healthpb.RegisterHealthServer(server, healthServer)
				serverDone := make(chan error, 1)
				go func() { serverDone <- server.Serve(listener) }()
				t.Cleanup(func() {
					server.Stop()
					if err := <-serverDone; err != nil {
						re.ErrorIs(err, grpc.ErrServerStopped)
					}
				})

				discovery := &publicationServiceDiscovery{
					ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
					connections:      make(map[string]*grpc.ClientConn),
				}
				endpoints := make(map[*grpc.ClientConn]string)
				for _, url := range []string{"old", "new", "backup"} {
					cc, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
					re.NoError(err)
					discovery.connections[url] = cc
					endpoints[cc] = url
					t.Cleanup(func() { re.NoError(cc.Close()) })
				}

				type builtStream struct {
					ctx    context.Context
					stream *tsoStream
				}
				var streamsMu sync.Mutex
				var streams []builtStream
				blocked := make(chan builtStream, 1)
				releaseBuild := make(chan struct{})
				release := sync.OnceFunc(func() { close(releaseBuild) })
				var buildBlocked, failDirect atomic.Bool
				backupSelection := path == "backup-selection"
				healthyBackup := backupSelection && transition == "healthy-backup-after-promotion"
				if healthyBackup {
					discovery.backupURLs = []string{"new", "backup"}
				}
				forwarding := backupSelection || path == "forwarding" || path == "late-direct-failure" || path == "mixed-generation-failure" || path == "stale-direct-success" || path == "stale-reuse"
				failDirect.Store(forwarding && path != "stale-direct-success")
				withoutStream := transition == "same-url-without-stream" || transition == "new-leader-with-old-stream" || transition == "new-leader-without-stream" ||
					transition == "concurrent-old-direct" || transition == "concurrent-old-forward" || transition == "multiple-current-routes" || backupSelection
				directAttempts := 0
				blockedURL := "old"
				if path == "forwarding" {
					blockedURL = "backup"
				}
				var cli *Cli
				factory := publicationStreamBuilderFactory(func(cc *grpc.ClientConn) tsoStreamBuilder {
					url := endpoints[cc]
					return publicationStreamBuilder(func(ctx context.Context, cancel context.CancelFunc, _ time.Duration) (*tsoStream, error) {
						if failDirect.Load() && (url == "old" || withoutStream && path != "mixed-generation-failure" && url == "new") {
							directAttempts++
							if backupSelection && transition != "during-backup-lookup" && directAttempts == constants.MaxRetryTimes {
								buildBlocked.Store(true)
								blocked <- builtStream{ctx: ctx}
								<-releaseBuild
							}
							if path == "mixed-generation-failure" && directAttempts == constants.MaxRetryTimes-1 {
								re.NoError(cli.updateTSOLeaderURL("new"))
							}
							if path == "late-direct-failure" && directAttempts == constants.MaxRetryTimes {
								// Publish the new route before the final old dial fails and starts fallback.
								buildBlocked.Store(true)
								blocked <- builtStream{ctx: ctx}
								<-releaseBuild
							}
							return nil, status.Error(codes.Unavailable, "direct connection unavailable")
						}
						if path == "mixed-generation-failure" && url == "new" && failDirect.Load() {
							buildBlocked.Store(true)
							blocked <- builtStream{ctx: ctx}
							<-releaseBuild
							return nil, status.Error(codes.Unavailable, "transient new leader failure")
						}
						stream := newTSOStream(ctx, cancel, url, url, newMockTSOStreamImpl(ctx, resultModeGenerated))
						built := builtStream{ctx: ctx, stream: stream}
						streamsMu.Lock()
						streams = append(streams, built)
						streamsMu.Unlock()
						if url == blockedURL && buildBlocked.CompareAndSwap(false, true) {
							// Return a successful old build only after the new route is usable.
							blocked <- built
							<-releaseBuild
						}
						return stream, nil
					})
				})
				option := opt.NewOption()
				option.EnableForwarding = forwarding
				cli = NewClient(ctx, option, discovery, factory)
				// Drive recovery explicitly so only the controlled attempts can publish.
				cli.dispatcher.Store(&tsoDispatcher{})
				discovery.leader = cli.getLeaderURL
				re.NoError(cli.updateTSOLeaderURL("old"))
				promotedLeaderLookups := 0
				if backupSelection && transition == "before-backup-lookup" {
					discovery.onGetConn = func(url string) {
						if url == "backup" {
							promotedLeaderLookups++
						}
					}
				} else if path == "stale-reuse" || backupSelection && !healthyBackup {
					discovery.onGetConn = func(url string) {
						if (path == "stale-reuse" && url == "old" || backupSelection && url == "backup") && buildBlocked.CompareAndSwap(false, true) {
							blocked <- builtStream{ctx: ctx}
							<-releaseBuild
						}
					}
				}
				if transition == "new-leader-with-old-stream" {
					staleCtx, staleCancel := context.WithCancel(ctx)
					stale := newTSOStream(staleCtx, staleCancel, "previous", "previous", newMockTSOStreamImpl(staleCtx, resultModeGenerated))
					re.True(cli.conCtxMgr.Store(staleCtx, staleCancel, "previous", stale))
					streams = append(streams, builtStream{ctx: staleCtx, stream: stale})
				}
				leaderSwitched := cli.leaderSwitched()
				var forwardStream *tsoStream
				var forwardCancel context.CancelFunc
				forwardResult := make(chan error, 1)
				if path == "recovery" {
					forwardCtx, cancelForward := context.WithCancel(ctx)
					forwardCancel = cancelForward
					forwardStream = newTSOStream(forwardCtx, forwardCancel, "backup", "backup", newMockTSOStreamImpl(forwardCtx, resultModeManual))
					streams = append(streams, builtStream{ctx: forwardCtx, stream: forwardStream})
					re.True(cli.conCtxMgr.CleanAllAndStore(forwardCtx, forwardCancel, "backup", forwardStream))
					re.NoError(forwardStream.processRequests(0, 0, 0, 1, time.Now(), func(_ tsoRequestResult, _ uint32, err error) {
						forwardResult <- err
					}))
				}

				done := make(chan struct{})
				var connectErr error
				t.Cleanup(func() {
					release()
					cancel()
					<-done
					cli.wg.Wait()
					cli.conCtxMgr.ReleaseAll()
					for _, built := range streams {
						built.stream.WaitForClosed()
					}
				})
				go func() {
					defer close(done)
					switch path {
					case "recovery":
						cli.wg.Add(1)
						cli.checkLeader(ctx, forwardStream, forwardCancel, leaderSwitched, "old", "backup", "old")
					case "proxy":
						connectErr = cli.tryConnectToTSOWithProxy(ctx)
					default:
						connectErr = cli.tryConnectToTSO(ctx)
					}
				}()
				var old builtStream
				select {
				case old = <-blocked:
				case <-ctx.Done():
					t.Fatal("old stream build did not reach the publication barrier")
				}
				var concurrentOldCtx context.Context
				if transition == "concurrent-old-direct" || transition == "concurrent-old-forward" {
					oldCtx, oldCancel := context.WithCancel(ctx)
					oldURL := "old"
					if transition == "concurrent-old-forward" {
						oldURL = "backup"
						oldCtx = grpcutil.BuildForwardContext(oldCtx, "old")
					}
					concurrentOld := newTSOStream(oldCtx, oldCancel, oldURL, oldURL, newMockTSOStreamImpl(oldCtx, resultModeGenerated))
					concurrentOldCtx = oldCtx
					re.True(cli.updateStreamsForLeader(leaderSwitched, func() {
						re.True(cli.conCtxMgr.CleanAllAndStore(oldCtx, oldCancel, oldURL, concurrentOld))
					}))
					streamsMu.Lock()
					streams = append(streams, builtStream{ctx: oldCtx, stream: concurrentOld})
					streamsMu.Unlock()
				}
				failDirect.Store(withoutStream)
				if backupSelection {
					leaderURL := "backup"
					if healthyBackup {
						leaderURL = "new"
					}
					re.NoError(cli.updateTSOLeaderURL(leaderURL))
				} else if transition != "unchanged-leader" {
					re.NoError(cli.updateTSOLeaderURL("new"))
				}
				if transition != "before-new-stream" && !withoutStream {
					re.NoError(cli.tryConnectToTSO(ctx))
				}
				freshURL := cli.getLeaderURL()
				fresh := cli.conCtxMgr.GetConnectionCtx(freshURL)
				if transition != "before-new-stream" && !withoutStream {
					re.NotNil(fresh)
					re.NoError(fresh.Ctx.Err())
				}
				staleFresh := path == "late-direct-failure" && transition == "same-url-new-generation"
				if transition == "same-url-new-generation" || transition == "same-url-without-stream" {
					re.NoError(cli.updateTSOLeaderURL("old"))
				}
				if staleFresh {
					failDirect.Store(true)
				}
				var proxyRoutes []builtStream
				if transition == "multiple-current-routes" {
					cli.option.SetEnableTSOFollowerProxy(true)
					generation := cli.leaderSwitched()
					var firstProbe sync.Once
					re.True(cli.updateStreamsForLeader(generation, func() {
						for _, url := range []string{"proxy-1", "proxy-2"} {
							routeCtx, routeCancel := context.WithCancel(ctx)
							routeCtx = grpcutil.BuildForwardContext(routeCtx, cli.getLeaderURL())
							route := newTSOStream(routeCtx, routeCancel, url, url, newMockTSOStreamImpl(routeCtx, resultModeGenerated))
							route.leaderGeneration = generation
							// Cancel whichever route is checked first, leaving another
							// usable route regardless of map iteration or random selection.
							registeredCtx := &publicationContext{Context: routeCtx, beforeErr: func() { firstProbe.Do(routeCancel) }}
							re.True(cli.conCtxMgr.Store(registeredCtx, routeCancel, url, route))
							built := builtStream{ctx: routeCtx, stream: route}
							proxyRoutes = append(proxyRoutes, built)
							streams = append(streams, built)
						}
					}))
					cli.option.SetEnableTSOFollowerProxy(false)
				}
				release()
				select {
				case <-done:
				case <-ctx.Done():
					t.Fatal("obsolete recovery attempt did not finish")
				}
				if backupSelection && transition == "before-backup-lookup" {
					re.Equal(codes.Unavailable, status.Code(connectErr), "a backup that is already leader must not be used for forwarding")
				} else {
					re.NoError(connectErr)
				}
				if path == "mixed-generation-failure" && !withoutStream {
					for _, built := range streams {
						if built.stream.serverURL == "backup" {
							re.ErrorIs(built.ctx.Err(), context.Canceled, "unused fallback must release its stream")
						}
					}
				}
				if path == "recovery" {
					select {
					case err := <-forwardResult:
						re.ErrorIs(err, errs.ErrClientTSOStreamClosed)
					case <-ctx.Done():
						t.Fatal("forwarded request did not finish after recovery")
					}
				}
				if path != "stale-reuse" && !backupSelection {
					re.ErrorIs(old.ctx.Err(), context.Canceled, "obsolete builds must release their streams")
				}
				if healthyBackup {
					fallback := cli.conCtxMgr.GetConnectionCtx("backup")
					re.NotNil(fallback, "a promoted leader in the backup list must not prevent using another follower")
					re.NoError(fallback.Ctx.Err())
					re.Equal("new", grpcutil.GetForwardedHost(fallback.Ctx, metadata.FromOutgoingContext))
					re.Equal([]string{"new", "backup"}, discovery.backupURLs, "selection must not modify the discovery list")
				} else if backupSelection {
					cli.wg.Wait()
					re.Zero(cli.conCtxMgr.Size(), "backup lookup crossing a leader change must not publish a stream")
					if transition == "before-backup-lookup" {
						re.Zero(promotedLeaderLookups, "exclude the promoted leader before dialing a backup")
						re.Empty(streams, "a backup that is already leader must not build a forwarding stream")
					} else {
						re.Len(streams, 1)
						re.Equal("old", grpcutil.GetForwardedHost(streams[0].ctx, metadata.FromOutgoingContext))
						re.ErrorIs(streams[0].ctx.Err(), context.Canceled)
					}
				} else if transition == "multiple-current-routes" {
					usableRoutes := 0
					for _, route := range proxyRoutes {
						if route.ctx.Err() != nil {
							continue
						}
						registered := cli.conCtxMgr.GetConnectionCtx(route.stream.serverURL)
						re.NotNil(registered)
						re.Same(route.stream, registered.Stream)
						usableRoutes++
					}
					re.Equal(1, usableRoutes, "fallback must preserve the other usable proxy route")
				} else if withoutStream || staleFresh {
					if staleFresh {
						re.ErrorIs(fresh.Ctx.Err(), context.Canceled, "the intermediate leader route cannot serve the current leader")
					}
					fallback := cli.conCtxMgr.GetConnectionCtx("backup")
					re.NotNil(fallback, "a leader transition without a replacement must retain forwarding availability")
					re.NoError(fallback.Ctx.Err())
					re.Equal(cli.getLeaderURL(), grpcutil.GetForwardedHost(fallback.Ctx, metadata.FromOutgoingContext))
					if concurrentOldCtx != nil {
						re.ErrorIs(concurrentOldCtx.Err(), context.Canceled)
					}
				} else if transition == "new-leader" || transition == "unchanged-leader" || path == "late-direct-failure" {
					re.Same(fresh, cli.conCtxMgr.GetConnectionCtx(freshURL))
					re.NoError(fresh.Ctx.Err(), "old recovery must preserve the usable route")
				}

				// Finish recovery for the latest generation and allocate a timestamp through it.
				failDirect.Store(false)
				re.NoError(cli.tryConnectToTSO(ctx))
				active := cli.conCtxMgr.GetConnectionCtx(cli.getLeaderURL())
				re.NotNil(active)
				re.NotSame(old.stream, active.Stream)
				re.Equal(1, cli.conCtxMgr.Size())
				if backupSelection {
					re.Empty(grpcutil.GetForwardedHost(active.Ctx, metadata.FromOutgoingContext), "the promoted backup must serve requests directly")
				}
				result := make(chan tsoRequestResult, 1)
				errors := make(chan error, 1)
				re.NoError(active.Stream.processRequests(0, 0, 0, 1, time.Now(), func(ts tsoRequestResult, _ uint32, err error) {
					result <- ts
					errors <- err
				}))
				select {
				case ts := <-result:
					re.Positive(ts.physical)
					re.NoError(<-errors)
				case <-ctx.Done():
					t.Fatal("current leader stream did not allocate a timestamp")
				}
			})
		}
	}
}

func TestCheckLeaderCancellation(t *testing.T) {
	for _, transition := range []string{"new-leader", "same-url-new-generation", "same-url-callback", "caller-canceled", "replacement-forward"} {
		t.Run(transition, func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			discovery := &publicationServiceDiscovery{ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil)}
			cli := NewClient(ctx, opt.NewOption(), discovery, nil)
			cli.dispatcher.Store(&tsoDispatcher{})
			re.NoError(cli.updateTSOLeaderURL("old"))
			leaderSwitched := cli.leaderSwitched()
			const backupURL = "http://backup"
			forwardCtx, forwardCancel := context.WithCancel(ctx)
			transport := newMockTSOStreamImpl(forwardCtx, resultModeManual)
			stream := newTSOStream(forwardCtx, forwardCancel, backupURL, backupURL, transport)
			var replacement *tsoStream
			t.Cleanup(func() {
				cancel()
				cli.wg.Wait()
				cli.conCtxMgr.ReleaseAll()
				stream.WaitForClosed()
				if replacement != nil {
					replacement.WaitForClosed()
				}
			})
			re.True(cli.conCtxMgr.CleanAllAndStore(forwardCtx, forwardCancel, backupURL, stream))
			result := make(chan error, 1)
			re.NoError(stream.processRequests(0, 0, 0, 1, time.Now(), func(_ tsoRequestResult, _ uint32, err error) {
				result <- err
			}))
			switch transition {
			case "same-url-callback":
				<-cli.updateConCtxsCh
				re.NoError(cli.updateTSOLeaderURL("old"))
				re.Equal(leaderSwitched, cli.leaderSwitched())
				re.Len(cli.updateConCtxsCh, 1, "same-leader discovery must still refresh connections")
			case "caller-canceled":
				cancel()
			default:
				re.NoError(cli.updateTSOLeaderURL("new"))
				if transition == "same-url-new-generation" {
					re.NoError(cli.updateTSOLeaderURL("old"))
				}
				if transition == "replacement-forward" {
					replacementCtx, replacementCancel := context.WithCancel(ctx)
					replacement = newTSOStream(replacementCtx, replacementCancel, backupURL, backupURL, newMockTSOStreamImpl(replacementCtx, resultModeManual))
					re.True(cli.conCtxMgr.Store(replacementCtx, replacementCancel, backupURL, replacement, true))
				}
			}
			// Start recovery after the transition, before any replacement stream is published.
			cli.wg.Add(1)
			go cli.checkLeader(ctx, stream, forwardCancel, leaderSwitched, "old", backupURL, "old")
			if transition == "same-url-callback" {
				transport.returnResult(1, 1, 1)
			}
			select {
			case err := <-result:
				switch transition {
				case "same-url-callback":
					re.NoError(err)
					re.NoError(forwardCtx.Err(), "same-leader discovery must preserve the forwarded stream")
					re.Same(stream, cli.conCtxMgr.GetConnectionCtx(backupURL).Stream)
				case "caller-canceled":
					re.ErrorIs(err, context.Canceled)
				default:
					re.ErrorIs(err, errs.ErrClientTSOStreamClosed)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("forwarded request did not finish")
			}
			if transition != "same-url-callback" {
				cli.wg.Wait()
				if replacement == nil {
					re.Nil(cli.conCtxMgr.GetConnectionCtx(backupURL), "recovery must release its canceled forwarding entry")
				} else {
					current := cli.conCtxMgr.GetConnectionCtx(backupURL)
					re.NotNil(current)
					re.Same(replacement, current.Stream)
					re.NoError(current.Ctx.Err(), "old recovery must preserve a replacement at the same URL")
				}
			}
		})
	}
}

func TestTSODispatcherDeadlineAfterLeaderChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		conn, err := grpc.NewClient("passthrough:///old", grpc.WithTransportCredentials(insecure.NewCredentials()))
		re.NoError(err)
		defer func() { re.NoError(conn.Close()) }()

		var cli *Cli
		var candidate *tsoStream
		builds := 0
		factory := publicationStreamBuilderFactory(func(*grpc.ClientConn) tsoStreamBuilder {
			return publicationStreamBuilder(func(ctx context.Context, cancel context.CancelFunc, _ time.Duration) (*tsoStream, error) {
				builds++
				if builds != constants.MaxRetryTimes {
					return nil, status.Error(codes.Unavailable, "direct connection unavailable")
				}
				time.Sleep(100 * time.Millisecond)
				if err := cli.updateTSOLeaderURL("new"); err != nil {
					return nil, err
				}
				candidate = newTSOStream(ctx, cancel, "old", "old", newMockTSOStreamImpl(ctx, resultModeManual))
				return candidate, nil
			})
		})
		discovery := &publicationServiceDiscovery{
			ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
			connections:      map[string]*grpc.ClientConn{"old": conn, "new": conn},
		}
		option := opt.NewOption()
		cli = NewClient(t.Context(), option, discovery, factory)
		re.NoError(cli.updateTSOLeaderURL("old"))
		defer func() {
			cli.Close()
			if candidate != nil {
				candidate.WaitForClosed()
			}
		}()

		request := cli.GetTSORequest(t.Context())
		start := time.Now()
		_, err = cli.DispatchRequest(request)
		re.NoError(err)
		_, _, err = request.Wait()
		elapsed := time.Since(start)
		t.Logf("request returned after %s with %d builds (stream-selection timeout %s)", elapsed, builds, option.Timeout)
		re.True(errs.ErrClientCreateTSOStream.Equal(err), "unexpected request error: %v", err)
		re.LessOrEqual(elapsed, option.Timeout)
		re.Equal(constants.MaxRetryTimes, builds, "an empty refresh must check the dispatcher timeout before another build round")
	})
}

func TestTSOFollowerProxyProviderPolicy(t *testing.T) {
	for _, tc := range []struct {
		name    string
		factory tsoStreamBuilderFactory
		pd      bool
	}{
		{"PD", &PDStreamBuilderFactory{}, true},
		{"standalone", &MSStreamBuilderFactory{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			option := opt.NewOption()
			option.SetTSOClientRPCConcurrency(2)
			cli := NewClient(t.Context(), option, sd.NewMockServiceDiscovery(nil, nil), tc.factory)
			t.Cleanup(cli.Close)
			dispatcher := newTSODispatcher(t.Context(), cli)
			t.Cleanup(dispatcher.close)
			now := time.Now()
			for _, enabled := range []bool{true, false} {
				option.SetEnableTSOFollowerProxy(enabled)
				now = now.Add(dispatcherCheckRPCConcurrencyInterval)
				require.NoError(t, dispatcher.checkTSORPCConcurrency(t.Context(), 0, now))
				concurrency := 2
				if tc.pd && enabled {
					concurrency = 1
				}
				require.Equal(t, concurrency, dispatcher.rpcConcurrency)
				require.Equal(t, enabled, option.GetEnableTSOFollowerProxy(), "provider policy must preserve the shared option")
			}
		})
	}
}

func TestUpdateConnectionCtxsEmptyProxy(t *testing.T) {
	re := require.New(t)
	option := opt.NewOption()
	option.SetEnableTSOFollowerProxy(true)
	discovery := sd.NewMockServiceDiscovery(nil, nil)
	cli := NewClient(t.Context(), option, discovery, &PDStreamBuilderFactory{})
	cli.dispatcher.Store(&tsoDispatcher{})
	defer cli.cancel(nil)
	re.NoError(cli.updateTSOLeaderURL("old"))
	re.False(cli.updateConnectionCtxs(t.Context()), "an empty proxy refresh must wait for publication or the retry interval")
}

type proxyRefreshDiscovery struct {
	sd.ServiceDiscovery
	refreshes atomic.Int32
	dials     atomic.Int32
}

func (s *proxyRefreshDiscovery) GetOrCreateGRPCConn(string) (*grpc.ClientConn, error) {
	s.dials.Add(1)
	return nil, nil
}

func (s *proxyRefreshDiscovery) GetServiceURLs() []string {
	s.refreshes.Add(1)
	return nil
}

func TestTSOFollowerProxyOverlappingUpdaters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		option := opt.NewOption()
		start := func() (*Cli, *proxyRefreshDiscovery) {
			discovery := &proxyRefreshDiscovery{ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil)}
			cli := NewClient(t.Context(), option, discovery, &PDStreamBuilderFactory{})
			cli.leaderURL.Store("leader")
			cli.wg.Add(1)
			go cli.connectionCtxsUpdater()
			t.Cleanup(cli.Close)
			// Let the initial direct connection attempts finish before subscribing
			// the next updater, so the old updater waits first.
			synctest.Sleep(sd.MemberUpdateInterval)
			synctest.Wait()
			return cli, discovery
		}
		old, _ := start()
		_, active := start()
		option.SetEnableTSOFollowerProxy(true)
		synctest.Wait()
		old.CancelForReplacement()
		old.Close()
		require.EqualValues(t, 1, active.refreshes.Load(), "the replacement must refresh immediately")
		synctest.Sleep(sd.MemberUpdateInterval)
		synctest.Wait()
		require.EqualValues(t, 2, active.refreshes.Load(), "the replacement must refresh without a membership change")
		option.SetEnableTSOFollowerProxy(false)
		synctest.Sleep(sd.MemberUpdateInterval)
		synctest.Wait()
		dials := active.dials.Load()
		synctest.Sleep(sd.MemberUpdateInterval)
		synctest.Wait()
		require.Equal(t, dials, active.dials.Load(), "disabling the proxy must stop periodic connection updates")
	})
}

type failingTSODialDiscovery struct {
	sd.ServiceDiscovery
	err      error
	attempts int
}

func (d *failingTSODialDiscovery) GetOrCreateGRPCConn(string) (*grpc.ClientConn, error) {
	d.attempts++
	return nil, d.err
}

func TestTryConnectToTSODialFailure(t *testing.T) {
	dialErr := errors.New("leader dial failed")
	for _, tc := range []struct {
		name         string
		cancelRetry  bool
		wantErr      error
		wantAttempts int
	}{
		{name: "exhausted without fallback", wantErr: dialErr, wantAttempts: constants.MaxRetryTimes},
		{name: "canceled between attempts", cancelRetry: true, wantErr: context.Canceled, wantAttempts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				discovery := &failingTSODialDiscovery{
					ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
					err:              dialErr,
				}
				option := opt.NewOption()
				option.EnableForwarding = true
				client := NewClient(ctx, option, discovery, nil)
				defer client.cancel(nil)
				client.leaderURL.Store(mockStreamURL)

				result := make(chan error, 1)
				go func() {
					result <- client.tryConnectToTSO(ctx)
				}()
				if tc.cancelRetry {
					// Wait for the first failed attempt to reach the retry wait.
					synctest.Wait()
					cancel()
				}
				require.ErrorIs(t, <-result, tc.wantErr)
				require.Equal(t, tc.wantAttempts, discovery.attempts)
			})
		})
	}
}
