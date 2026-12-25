// Copyright 2024 TiKV Project Authors.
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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/goleak"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/batch"
	cctx "github.com/tikv/pd/client/pkg/connectionctx"
	"github.com/tikv/pd/client/pkg/retry"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	sd "github.com/tikv/pd/client/servicediscovery"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type mockTSOServiceProvider struct {
	option       *opt.Option
	createStream func(ctx context.Context, cancel context.CancelFunc) *tsoStream
	refresh      func(ctx context.Context) bool
	conCtxMgr    *cctx.Manager[*tsoStream]
	svcDiscovery sd.ServiceDiscovery
}

func newMockTSOServiceProvider(option *opt.Option, createStream func(ctx context.Context, cancel context.CancelFunc) *tsoStream) *mockTSOServiceProvider {
	return &mockTSOServiceProvider{
		option:       option,
		createStream: createStream,
		conCtxMgr:    newConnectionCtxManager(),
	}
}

func (m *mockTSOServiceProvider) getOption() *opt.Option {
	return m.option
}

func (m *mockTSOServiceProvider) isTSOFollowerProxyEnabled() bool {
	return m.option.GetEnableTSOFollowerProxy()
}

func (m *mockTSOServiceProvider) getServiceDiscovery() sd.ServiceDiscovery {
	if m.svcDiscovery != nil {
		return m.svcDiscovery
	}
	return sd.NewMockServiceDiscovery([]string{mockStreamURL}, nil)
}

func (m *mockTSOServiceProvider) getConnectionCtxMgr() *cctx.Manager[*tsoStream] {
	return m.conCtxMgr
}

func (m *mockTSOServiceProvider) updateConnectionCtxs(ctx context.Context) bool {
	if m.refresh != nil {
		return m.refresh(ctx)
	}
	if m.conCtxMgr.Exist(mockStreamURL) {
		return true
	}
	cctx, cancel := context.WithCancel(ctx)
	var stream *tsoStream
	if m.createStream == nil {
		stream = newTSOStream(cctx, cancel, mockStreamURL, mockStreamURL, newMockTSOStreamImpl(cctx, resultModeGenerated))
	} else {
		stream = m.createStream(cctx, cancel)
	}
	if stream == nil {
		cancel()
		return false
	}
	return m.conCtxMgr.Store(cctx, cancel, mockStreamURL, stream)
}

type testTSODispatcherSuite struct {
	suite.Suite
	re *require.Assertions

	streamInner  *mockTSOStreamImpl
	stream       *tsoStream
	dispatcher   *tsoDispatcher
	dispatcherWg sync.WaitGroup
	option       *opt.Option

	reqPool *sync.Pool
}

func (s *testTSODispatcherSuite) SetupTest() {
	s.re = require.New(s.T())
	s.option = opt.NewOption()
	s.option.Timeout = time.Hour
	// As the internal logic of the tsoDispatcher allows it to create streams multiple times, but our tests needs
	// single stable access to the inner stream, we do not allow it to create it more than once in these tests.
	// To avoid data race on reading `stream` and `streamInner` fields.
	created := new(atomic.Bool)
	streamCreated := make(chan struct{})
	var streamCreatedOnce sync.Once
	createStream := func(ctx context.Context, cancel context.CancelFunc) *tsoStream {
		s.streamInner = newMockTSOStreamImpl(ctx, resultModeGenerateOnSignal)
		s.stream = newTSOStream(ctx, cancel, mockStreamURL, mockStreamURL, s.streamInner)
		created.Store(true)
		streamCreatedOnce.Do(func() { close(streamCreated) })
		return s.stream
	}
	s.dispatcher = newTSODispatcher(context.Background(), newMockTSOServiceProvider(s.option, createStream))
	s.reqPool = &sync.Pool{
		New: func() any {
			return &Request{
				done:     make(chan error, 1),
				physical: 0,
				logical:  0,
			}
		},
	}

	s.dispatcherWg.Add(1)
	go s.dispatcher.handleDispatcher(&s.dispatcherWg)

	// Perform a request to ensure the stream must be created.

	{
		ctx := context.Background()
		req := s.sendReq(ctx)
		s.reqMustNotReady(req)
		// Wait until created
		<-streamCreated
		s.streamInner.generateNext()
		s.reqMustReady(req)
	}
	s.re.True(created.Load())
	s.re.NotNil(s.stream)
}

func (s *testTSODispatcherSuite) TearDownTest() {
	s.dispatcher.close()
	s.streamInner.stop()
	s.dispatcherWg.Wait()
	s.stream.WaitForClosed()
	s.streamInner = nil
	s.stream = nil
	s.dispatcher = nil
	s.reqPool = nil
}

func (s *testTSODispatcherSuite) getReq(ctx context.Context) *Request {
	req := s.reqPool.Get().(*Request)
	req.clientCtx = context.Background()
	req.requestCtx = ctx
	req.physical = 0
	req.logical = 0
	req.start = time.Now()
	req.pool = s.reqPool
	return req
}

func (s *testTSODispatcherSuite) sendReq(ctx context.Context) *Request {
	req := s.getReq(ctx)
	s.dispatcher.push(req)
	return req
}

func (s *testTSODispatcherSuite) reqMustNotReady(req *Request) {
	_, _, err := req.waitTimeout(time.Millisecond * 50)
	s.re.Error(err)
	s.re.ErrorIs(err, context.DeadlineExceeded)
}

func (s *testTSODispatcherSuite) reqMustReady(req *Request) (physical int64, logical int64) {
	physical, logical, err := req.waitTimeout(time.Second)
	s.re.NoError(err)
	return physical, logical
}

func (s *testTSODispatcherSuite) TestEvictStreamWithBatchOnIt() {
	conCtxMgr := s.dispatcher.provider.getConnectionCtxMgr()
	// Serve the next batch with a stream bound to the context of its connection, so that
	// canceling the connection fails the batch on it.
	oldCtx, oldCancel := context.WithCancel(context.Background())
	defer oldCancel()
	oldInner := newMockTSOStreamImpl(oldCtx, resultModeGenerateOnSignal)
	defer oldInner.stop()
	s.re.True(conCtxMgr.Store(oldCtx, oldCancel, mockStreamURL, newTSOStream(oldCtx, oldCancel, mockStreamURL, mockStreamURL, oldInner), true))
	req := s.sendReq(context.Background())
	s.reqMustNotReady(req)

	// Overwriting the stream evicts it, which fails the batch on it with an error that GetTS retries.
	newCtx, newCancel := context.WithCancel(context.Background())
	defer newCancel()
	newInner := newMockTSOStreamImpl(newCtx, resultModeGenerateOnSignal)
	// Keep the timestamps above those already returned by the stream created in SetupTest.
	newInner.resGenPhysical += 10000
	defer newInner.stop()
	s.re.True(conCtxMgr.CleanAllAndStore(newCtx, newCancel, "new-url", newTSOStream(newCtx, newCancel, "new-url", "new-url", newInner)))
	s.re.Error(oldCtx.Err())
	_, _, err := req.waitTimeout(time.Second)
	s.re.True(errs.ErrClientTSOStreamClosed.Equal(err), "%v", err)

	// A retried request is served by the new stream.
	req = s.sendReq(context.Background())
	s.reqMustNotReady(req)
	newInner.generateNext()
	s.reqMustReady(req)
}

func TestTSODispatcherTestSuite(t *testing.T) {
	suite.Run(t, new(testTSODispatcherSuite))
}

func closeClientForReplacement(cli *Cli) {
	cli.CancelForReplacement()
	cli.Close()
}

func TestTSOClientCloseReason(t *testing.T) {
	for _, tc := range []struct {
		name        string
		closeClient func(*Cli)
		wantErr     error
		retryable   bool
	}{
		{"replacement", closeClientForReplacement, errs.ErrClientTSOStreamClosed, true},
		{"shutdown", (*Cli).Close, context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			option := opt.NewOption()
			cli := NewClient(t.Context(), option, sd.NewMockServiceDiscovery(nil, nil), nil)
			dispatcher := newTSODispatcher(cli.ctx, newMockTSOServiceProvider(option, nil))
			cli.dispatcher.Store(dispatcher)
			t.Cleanup(cli.Close)

			queued := cli.GetTSORequest(t.Context())
			retryable, err := cli.DispatchRequest(queued)
			require.NoError(t, err)
			require.False(t, retryable)
			require.Len(t, dispatcher.tsoRequestCh, 1)

			waiting := cli.GetTSORequest(t.Context())
			collected := cli.GetTSORequest(t.Context())
			tc.closeClient(cli)
			require.False(t, filterCanceledTSORequest(collected))
			require.ErrorIs(t, <-collected.done, tc.wantErr)
			require.Empty(t, dispatcher.tsoRequestCh)
			select {
			case err := <-queued.done:
				require.ErrorIs(t, err, tc.wantErr)
			default:
				t.Fatal("the dispatcher did not complete the queued request")
			}
			_, _, err = waiting.Wait()
			require.ErrorIs(t, err, tc.wantErr, "Wait must see the close reason without a completion")

			late := cli.GetTSORequest(t.Context())
			retryable, err = cli.DispatchRequest(late)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.retryable, retryable)

			requestCtx, cancel := context.WithCancel(t.Context())
			cancel()
			canceled := cli.GetTSORequest(requestCtx)
			retryable, err = cli.DispatchRequest(canceled)
			require.ErrorIs(t, err, context.Canceled)
			require.False(t, retryable)
			_, _, err = canceled.Wait()
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestTSOBatchSkipsCanceledRequests(t *testing.T) {
	re := require.New(t)
	td := newTSODispatcher(context.Background(), nil)
	defer td.close()
	bc := td.batchBufferPool.Get().(*batch.Controller[*Request])

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	expiredCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	requestCh := make(chan *Request, defaultMaxTSOBatchSize*2+1)
	requests := make([]*Request, 0, cap(requestCh)-1)
	for i := range cap(requestCh) - 1 {
		req := &Request{
			requestCtx: context.Background(),
			clientCtx:  context.Background(),
			done:       make(chan error, 1),
		}
		switch i % 3 {
		case 0:
			req.requestCtx = canceledCtx
		case 1:
			req.clientCtx = canceledCtx
		case 2:
			req.requestCtx = expiredCtx
		}
		requests = append(requests, req)
		requestCh <- req
	}
	active := &Request{requestCtx: context.Background(), clientCtx: context.Background(), done: make(chan error, 1)}
	requestCh <- active

	re.NoError(bc.FetchPendingRequests(context.Background(), requestCh, nil, 0))
	re.Equal(1, bc.GetCollectedRequestCount())
	re.Equal([]*Request{active}, bc.GetCollectedRequests())
	re.Empty(requestCh)
	for i, req := range requests {
		re.Len(req.done, 1)
		expected := context.Canceled
		if i%3 == 2 {
			expected = context.DeadlineExceeded
		}
		re.ErrorIs(<-req.done, expected)
	}
}

func TestTSOBatchFiltersRequestsBeforeSend(t *testing.T) {
	for _, allCanceled := range []bool{false, true} {
		t.Run(fmt.Sprintf("allCanceled=%t", allCanceled), func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			requestCtx, cancelRequest := context.WithCancel(ctx)
			defer cancelRequest()
			var stream *tsoStream
			provider := newMockTSOServiceProvider(opt.NewOption(), func(ctx context.Context, cancel context.CancelFunc) *tsoStream {
				// Cancel after collection, while the dispatcher is selecting its stream.
				cancelRequest()
				stream = newTSOStream(ctx, cancel, mockStreamURL, mockStreamURL, newMockTSOStreamImpl(ctx, resultModeGenerated))
				return stream
			})
			td := newTSODispatcher(ctx, provider)
			active := &Request{requestCtx: ctx, clientCtx: ctx, done: make(chan error, 1)}
			collected, release := make(chan struct{}, 1), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			newController := td.batchBufferPool.New
			td.batchBufferPool.New = func() any {
				bc := newController().(*batch.Controller[*Request])
				bc.SetRequestFilter(func(req *Request) bool {
					if req == active {
						select {
						case collected <- struct{}{}:
						default:
						}
						<-release
					}
					return filterCanceledTSORequest(req)
				})
				return bc
			}
			var wg sync.WaitGroup
			defer func() {
				unblock()
				td.close()
				wg.Wait()
				if stream != nil {
					stream.WaitForClosed()
				}
				re.Len(td.tokenCh, 1)
			}()

			// Hold the watcher so any batch deadline stays observable in its queue.
			watcherDone := td.deadlineWatcher.Start(ctx, time.Hour, func() {})
			defer close(watcherDone)
			re.Eventually(func() bool { return len(td.deadlineWatcher.Ch) == 0 }, time.Second, time.Millisecond)
			requests := make([]*Request, 3)
			for i := range requests {
				requests[i] = &Request{requestCtx: ctx, clientCtx: ctx, done: make(chan error, 1)}
				if allCanceled || i == 1 {
					requests[i].requestCtx = requestCtx
				}
				td.push(requests[i])
			}
			wg.Add(1)
			go td.handleDispatcher(&wg)
			var logical int64
			for i, req := range requests {
				select {
				case err := <-req.done:
					if allCanceled || i == 1 {
						re.ErrorIs(err, context.Canceled)
					} else {
						re.NoError(err)
						logical++
						re.Equal(logical, req.logical)
					}
				case <-time.After(time.Second):
					t.Fatal("request was not finished")
				}
			}
			// Stop the next batch after collection to observe the previous batch's deadline registration.
			td.push(active)
			select {
			case <-collected:
			case <-time.After(time.Second):
				t.Fatal("next request was not collected")
			}
			if allCanceled {
				re.Empty(td.deadlineWatcher.Ch)
				re.Nil(td.latestTSOInfo.Load())
			} else {
				re.Len(td.deadlineWatcher.Ch, 1)
				re.Equal(int64(2), td.latestTSOInfo.Load().logical)
			}
			unblock()
			select {
			case err := <-active.done:
				re.NoError(err)
			case <-time.After(time.Second):
				t.Fatal("next request was not finished")
			}
			re.Equal(logical+1, active.logical)
			re.NoError(stream.GetRecvError())
		})
	}
}

func TestTSOClientCloseWithInFlightRequest(t *testing.T) {
	t.Run("replacement", func(t *testing.T) {
		checkInFlightRequestOnClose(t, closeClientForReplacement, errs.ErrClientTSOStreamClosed)
	})
	t.Run("shutdown", func(t *testing.T) {
		checkInFlightRequestOnClose(t, (*Cli).Close, context.Canceled)
	})
}

func checkInFlightRequestOnClose(t *testing.T, closeClient func(*Cli), wantErr error) {
	t.Helper()
	option := opt.NewOption()
	cli := NewClient(t.Context(), option, sd.NewMockServiceDiscovery(nil, nil), nil)
	provider := newMockTSOServiceProvider(option, nil)
	dispatcher := newTSODispatcher(cli.ctx, provider)
	cli.dispatcher.Store(dispatcher)

	streamCtx, cancel := context.WithCancel(cli.ctx)
	defer cancel()
	transport := newMockTSOStreamImpl(streamCtx, resultModeManual)
	stream := newTSOStream(streamCtx, cancel, mockStreamURL, mockStreamURL, transport)
	t.Cleanup(stream.WaitForClosed)
	require.True(t, provider.conCtxMgr.Store(streamCtx, cancel, mockStreamURL, stream))

	attached := make(chan struct{})
	resume := make(chan struct{})
	resumeRequest := sync.OnceFunc(func() { close(resume) })
	const hook = "github.com/tikv/pd/client/clients/tso/pauseAfterTSORequestAttachedToStream"
	require.NoError(t, failpoint.EnableCall(hook, func() {
		close(attached)
		<-resume
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })

	cli.wg.Add(1)
	go dispatcher.handleDispatcher(&cli.wg)
	t.Cleanup(func() {
		resumeRequest()
		cli.Close()
	})
	req := cli.GetTSORequest(t.Context())
	_, err := cli.DispatchRequest(req)
	require.NoError(t, err)
	select {
	case <-attached:
	case <-time.After(time.Second):
		t.Fatal("request was not attached to the old stream")
	}

	closed := make(chan struct{})
	go func() {
		closeClient(cli)
		close(closed)
	}()
	select {
	case <-cli.ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("old client context was not canceled")
	}
	resumeRequest()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("old client did not close")
	}
	stream.WaitForClosed()
	select {
	case err = <-req.done:
		require.ErrorIs(t, err, wantErr)
	default:
		t.Fatal("old stream did not complete the in-flight request")
	}
}

type countingServiceDiscovery struct {
	removeCount   atomic.Int32
	scheduleCount atomic.Int32
	checkCount    atomic.Int32
	serving       atomic.Value
}

func (*countingServiceDiscovery) Init() error                                    { return nil }
func (*countingServiceDiscovery) Close()                                         {}
func (*countingServiceDiscovery) GetClusterID() uint64                           { return 0 }
func (*countingServiceDiscovery) GetKeyspaceID() uint32                          { return 0 }
func (*countingServiceDiscovery) SetKeyspaceID(uint32)                           {}
func (*countingServiceDiscovery) GetKeyspaceGroupID() uint32                     { return 0 }
func (*countingServiceDiscovery) GetServiceURLs() []string                       { return nil }
func (*countingServiceDiscovery) GetServingEndpointClientConn() *grpc.ClientConn { return nil }
func (*countingServiceDiscovery) GetClientConns() *sync.Map                      { return &sync.Map{} }
func (s *countingServiceDiscovery) GetServingURL() string {
	value, _ := s.serving.Load().(string)
	return value
}
func (*countingServiceDiscovery) GetBackupURLs() []string                            { return nil }
func (*countingServiceDiscovery) GetServiceClient() sd.ServiceClient                 { return nil }
func (*countingServiceDiscovery) GetServiceClientByKind(sd.APIKind) sd.ServiceClient { return nil }
func (*countingServiceDiscovery) GetAllServiceClients() []sd.ServiceClient           { return nil }
func (*countingServiceDiscovery) GetOrCreateGRPCConn(string) (*grpc.ClientConn, error) {
	return nil, nil
}
func (s *countingServiceDiscovery) RemoveClientConn(string) { s.removeCount.Add(1) }
func (s *countingServiceDiscovery) ScheduleCheckMemberChanged() {
	s.scheduleCount.Add(1)
}
func (s *countingServiceDiscovery) CheckMemberChanged() error {
	s.checkCount.Add(1)
	return nil
}
func (*countingServiceDiscovery) ExecAndAddLeaderSwitchedCallback(sd.LeaderSwitchedCallbackFunc) {}
func (*countingServiceDiscovery) AddLeaderSwitchedCallback(sd.LeaderSwitchedCallbackFunc)        {}
func (*countingServiceDiscovery) AddMembersChangedCallback(func())                               {}

func (s *testTSODispatcherSuite) TestBasic() {
	ctx := context.Background()
	req := s.sendReq(ctx)
	s.reqMustNotReady(req)
	s.streamInner.generateNext()
	s.reqMustReady(req)
	// close one context and check if the dispatcher can still work
	s.dispatcher.closeContext(mockStreamURL)
	s.streamInner.generateNext()
	req = s.sendReq(ctx)
	s.reqMustNotReady(req)
}

func (s *testTSODispatcherSuite) TestPublishedStreamWakesEmptyRecovery() {
	provider := s.dispatcher.provider.(*mockTSOServiceProvider)
	provider.conCtxMgr.ReleaseAll()
	attempted := make(chan struct{})
	notifyAttempted := sync.OnceFunc(func() { close(attempted) })
	provider.createStream = func(context.Context, context.CancelFunc) *tsoStream {
		notifyAttempted()
		return nil
	}
	req := s.sendReq(context.Background())
	select {
	case <-attempted:
	case <-time.After(time.Second):
		s.T().Fatal("stream recovery did not start")
	}
	ctx, cancel := context.WithCancel(s.dispatcher.ctx)
	stream := newTSOStream(ctx, cancel, mockStreamURL, mockStreamURL, newMockTSOStreamImpl(ctx, resultModeGenerated))
	stream.stream.(*mockTSOStreamImpl).resGenPhysical += 10000
	defer func() {
		cancel()
		stream.WaitForClosed()
	}()
	s.re.True(provider.conCtxMgr.Store(ctx, cancel, mockStreamURL, stream))
	physical, _, err := req.waitTimeout(constants.RetryInterval / 2)
	s.re.NoError(err, "a published stream must wake recovery before the polling interval")
	s.re.Positive(physical)
}

func TestPublishedStreamDuringFailedRecovery(t *testing.T) {
	for _, remove := range []bool{false, true} {
		t.Run(fmt.Sprintf("removed=%t", remove), func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			option := opt.NewOption()
			option.Timeout = 100 * time.Millisecond
			provider := newMockTSOServiceProvider(option, nil)
			var attempts atomic.Int32
			var published *tsoStream
			provider.createStream = func(context.Context, context.CancelFunc) *tsoStream {
				if attempts.Add(1) == 1 {
					streamCtx, streamCancel := context.WithCancel(ctx)
					published = newTSOStream(streamCtx, streamCancel, mockStreamURL, mockStreamURL, newMockTSOStreamImpl(streamCtx, resultModeGenerated))
					provider.conCtxMgr.Store(streamCtx, streamCancel, mockStreamURL, published)
					if remove {
						provider.conCtxMgr.Release(mockStreamURL)
					}
					// The dispatcher starts its timeout before calling recovery. Keep
					// recovery blocked until that timeout has expired.
					<-time.After(2 * option.Timeout)
				}
				return nil
			}
			dispatcher := newTSODispatcher(ctx, provider)
			var wg sync.WaitGroup
			wg.Add(1)
			go dispatcher.handleDispatcher(&wg)
			defer func() {
				dispatcher.close()
				wg.Wait()
				if published != nil {
					published.WaitForClosed()
				}
			}()
			req := &Request{
				requestCtx: ctx, clientCtx: ctx, done: make(chan error, 1),
				start: time.Now(), pool: new(sync.Pool),
			}
			dispatcher.push(req)
			physical, _, err := req.waitTimeout(5 * time.Second)
			if remove {
				re.True(errs.ErrClientCreateTSOStream.Equal(err), "%v", err)
			} else {
				re.NoError(err, "the stream published during recovery must take precedence over the expired retry-wait timeout")
				re.Positive(physical)
			}
			re.Equal(int32(1), attempts.Load(), "a removed publication must not trigger another recovery after timeout")
		})
	}
}

func TestUnusablePublicationPreservesRetryWait(t *testing.T) {
	for _, timeout := range []time.Duration{constants.RetryInterval / 5, 2 * constants.RetryInterval} {
		for _, remove := range []bool{false, true} {
			t.Run(fmt.Sprintf("timeout=%s/removed=%t", timeout, remove), func(t *testing.T) {
				re := require.New(t)
				option := opt.NewOption()
				option.Timeout = timeout
				provider := newMockTSOServiceProvider(option, nil)
				var attempts atomic.Int32
				retried := make(chan time.Time, 1)
				provider.createStream = func(ctx context.Context, cancel context.CancelFunc) *tsoStream {
					if attempts.Add(1) == 1 {
						return nil
					}
					retried <- time.Now()
					if timeout < constants.RetryInterval {
						<-ctx.Done()
						return nil
					}
					return newTSOStream(ctx, cancel, mockStreamURL, mockStreamURL, newMockTSOStreamImpl(ctx, resultModeGenerated))
				}
				dispatcher := newTSODispatcher(t.Context(), provider)
				var published *tsoStream
				publicationDone := make(chan struct{})
				publish := sync.OnceFunc(func() {
					ctx, cancel := context.WithCancel(dispatcher.ctx)
					published = newTSOStream(ctx, cancel, mockStreamURL, mockStreamURL, newMockTSOStreamImpl(ctx, resultModeGenerated))
					provider.conCtxMgr.Store(ctx, cancel, mockStreamURL, published)
					cancel()
					if remove {
						provider.conCtxMgr.Release(mockStreamURL)
					}
					close(publicationDone)
				})
				const waitFailpoint = "github.com/tikv/pd/client/clients/tso/beforeTSOStreamRetryWait"
				re.NoError(failpoint.EnableCall(waitFailpoint, publish))
				defer func() { re.NoError(failpoint.Disable(waitFailpoint)) }()
				var wg sync.WaitGroup
				wg.Add(1)
				go dispatcher.handleDispatcher(&wg)
				defer func() {
					dispatcher.close()
					wg.Wait()
					if published != nil {
						published.WaitForClosed()
					}
				}()
				req := &Request{
					requestCtx: t.Context(), clientCtx: t.Context(), done: make(chan error, 1),
					start: time.Now(), pool: new(sync.Pool),
				}
				started := time.Now()
				dispatcher.push(req)
				select {
				case <-publicationDone:
				case <-time.After(time.Second):
					t.Fatal("the publication did not occur after subscribing to the notification")
				}
				_, _, err := req.waitTimeout(2 * time.Second)
				if timeout < constants.RetryInterval {
					re.True(errs.ErrClientCreateTSOStream.Equal(err), "%v", err)
					re.Equal(int32(1), attempts.Load(), "an unusable publication must not start recovery before the batch deadline")
				} else {
					re.NoError(err)
					re.GreaterOrEqual((<-retried).Sub(started), constants.RetryInterval, "an unusable publication must preserve the original backoff")
				}
			})
		}
	}
}

func (s *testTSODispatcherSuite) TestDispatchRequestCancellationAfterEnqueue() {
	for _, target := range []string{"request", "client", "tso-client"} {
		s.Run(target, func() {
			re := require.New(s.T())
			// Hold the RPC token so cancellation happens before the next batch is sent.
			blockingReq := s.sendReq(context.Background())
			re.Eventually(func() bool { return len(s.stream.pendingRequests) == 1 }, time.Second, time.Millisecond)
			requestCtx, cancelRequest := context.WithCancel(context.Background())
			defer cancelRequest()
			clientCtx, cancelClient := context.WithCancel(context.Background())
			defer cancelClient()
			tsoCtx, cancelTSO := context.WithCancel(context.Background())
			defer cancelTSO()
			cancel := map[string]context.CancelFunc{
				"request": cancelRequest, "client": cancelClient, "tso-client": cancelTSO,
			}[target]
			canceledAfterEnqueue := false
			re.NoError(failpoint.EnableCall("github.com/tikv/pd/client/clients/tso/afterPushTSORequest", func() {
				cancel()
				canceledAfterEnqueue = true
			}))
			defer func() {
				re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/afterPushTSORequest"))
			}()

			cli := &Cli{ctx: tsoCtx}
			cli.dispatcher.Store(s.dispatcher)
			req := s.getReq(requestCtx)
			req.clientCtx = clientCtx
			retryable, err := cli.DispatchRequest(req)
			re.True(canceledAfterEnqueue, "cancellation must happen after the request is enqueued")
			re.False(retryable)
			// An enqueue must not report an error that makes innerClient finish it again.
			re.NoError(err)

			s.streamInner.generateNext()
			s.reqMustReady(blockingReq)
			if target == "tso-client" {
				// This test cancels the CLI context without closing its dispatcher.
				s.streamInner.generateNext()
			}
			select {
			case err = <-req.done:
				if target == "tso-client" {
					re.NoError(err)
					re.Positive(req.physical)
					re.Positive(req.logical)
				} else {
					re.ErrorIs(err, context.Canceled)
					re.Zero(req.physical)
					re.Zero(req.logical)
				}
			case <-time.After(time.Second):
				s.T().Fatal("dispatcher did not complete the enqueued request")
			}
		})
	}
}

func TestPushToClosedDispatcher(t *testing.T) {
	for _, target := range []string{"before-enqueue", "after-enqueue"} {
		t.Run(target, func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithCancel(context.Background())
			td := &tsoDispatcher{ctx: ctx, cancel: cancel, tsoRequestCh: make(chan *Request, 1)}
			t.Cleanup(td.close)
			if target == "before-enqueue" {
				td.close()
			} else {
				re.NoError(failpoint.EnableCall("github.com/tikv/pd/client/clients/tso/afterPushTSORequest", func() {
					// Cancel without draining so push must complete the enqueued request.
					td.cancel()
				}))
				t.Cleanup(func() {
					re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/afterPushTSORequest"))
				})
			}
			req := &Request{requestCtx: context.Background(), clientCtx: context.Background(), done: make(chan error, 1)}
			td.push(req)
			select {
			case err := <-req.done:
				re.ErrorIs(err, context.Canceled)
			default:
				t.Fatal("request sent to a closed dispatcher was not completed")
			}
			re.Empty(td.tsoRequestCh)
		})
	}
}

func TestPushCancellationWithFullQueue(t *testing.T) {
	for _, target := range []string{"request", "client", "dispatcher"} {
		t.Run(target, func(t *testing.T) {
			re := require.New(t)
			requestCtx, cancelRequest := context.WithCancel(context.Background())
			defer cancelRequest()
			clientCtx, cancelClient := context.WithCancel(context.Background())
			defer cancelClient()
			ctx, cancelDispatcher := context.WithCancel(context.Background())
			td := &tsoDispatcher{ctx: ctx, cancel: cancelDispatcher, tsoRequestCh: make(chan *Request, 1)}
			// No consumer can free this slot before cleanup.
			td.tsoRequestCh <- &Request{done: make(chan error, 1)}
			req := &Request{requestCtx: requestCtx, clientCtx: clientCtx, done: make(chan error, 1)}
			pushed := make(chan struct{})
			go func() {
				td.push(req)
				close(pushed)
			}()
			t.Cleanup(func() {
				td.close()
				<-pushed
			})
			cancel := map[string]context.CancelFunc{
				"request": cancelRequest, "client": cancelClient, "dispatcher": cancelDispatcher,
			}[target]
			cancel()
			select {
			case <-pushed:
			case <-time.After(time.Second):
				t.Fatal("enqueue did not stop after cancellation")
			}
			select {
			case err := <-req.done:
				re.ErrorIs(err, context.Canceled)
			default:
				t.Fatal("canceled request was not completed")
			}
		})
	}
}

func (s *testTSODispatcherSuite) TestHandleProcessRequestErrorDiscovery() {
	for _, tc := range []struct {
		name, message, streamURL, streamLeader, serving string
		removed, checked, scheduled                     int32
	}{
		{"callee-mismatch", errs.MismatchCalleeIDErr, "old:2379", "old:2379", "old:2379", 1, 0, 1},
		{"unavailable", "connection unavailable", "old:2379", "old:2379", "old:2379", 0, 0, 1},
		{"http-leader", errs.NotLeaderErr, "old:2379", "old:2379", "http://old:2379", 0, 1, 0},
		{"https-leader", errs.NotLeaderErr, "old:2379", "old:2379", "https://old:2379", 0, 1, 0},
		{"http-leader-trailing-slash", errs.NotLeaderErr, "old:2379", "old:2379", "http://old:2379/", 0, 1, 0},
		{"https-primary-trailing-slash", errs.NotPrimaryErr, "old:2379", "old:2379", "https://old:2379/", 0, 1, 0},
		{"case-only-primary", errs.NotPrimaryErr, "OLD:2379", "OLD:2379", "https://old:2379/", 0, 1, 0},
		{"forwarded-case-only-leader", errs.NotLeaderErr, "follower:2379", "http://OLD:2379/", "https://old:2379", 0, 1, 0},
		{"portless-leader", errs.NotLeaderErr, "old", "old", "https://old/", 0, 1, 0},
		{"portless-new-leader", errs.NotLeaderErr, "old", "old", "new", 0, 0, 0},
		{"new-leader", errs.NotLeaderErr, "old:2379", "old:2379", "http://new:2379", 0, 0, 0},
		{"new-primary", errs.NotPrimaryErr, "old:2379", "old:2379", "http://new:2379", 0, 0, 0},
		{"new-leader-trailing-slash", errs.NotLeaderErr, "old:2379", "old:2379", "http://new:2379/", 0, 0, 0},
		{"forwarded-same-leader", errs.NotLeaderErr, "http://follower:2379", "http://old:2379", "http://old:2379", 0, 1, 0},
		{"forwarded-leader-trailing-slash", errs.NotLeaderErr, "http://follower:2379", "http://old:2379/", "https://old:2379", 0, 1, 0},
		{"forwarded-new-leader", errs.NotLeaderErr, "http://follower:2379", "http://old:2379", "http://new:2379", 0, 0, 0},
		{"unknown-leader", errs.NotLeaderErr, "old:2379", "old:2379", "", 0, 1, 0},
	} {
		s.Run(tc.name, func() {
			re := require.New(s.T())
			discovery := &countingServiceDiscovery{}
			discovery.serving.Store(tc.serving)
			td := newTSODispatcher(context.Background(), &mockTSOServiceProvider{option: s.option, conCtxMgr: cctx.NewManager[*tsoStream](), svcDiscovery: discovery})
			defer td.close()
			bo := retry.InitialBackoffer(time.Millisecond, time.Millisecond, time.Millisecond)
			re.True(td.handleProcessRequestError(context.Background(), bo, cctx.NewManager[*tsoStream](), &cctx.ConnectionCtx[*tsoStream]{StreamURL: tc.streamURL, Stream: &tsoStream{leaderURL: tc.streamLeader}}, fmt.Errorf("%s", tc.message)))
			re.Equal(tc.removed, discovery.removeCount.Load())
			re.Equal(tc.checked, discovery.checkCount.Load())
			re.Equal(tc.scheduled, discovery.scheduleCount.Load())
		})
	}
}

func TestTSOStreamLeaderDiscovery(t *testing.T) {
	for _, factory := range []tsoStreamBuilderFactory{&PDStreamBuilderFactory{}, &MSStreamBuilderFactory{}} {
		for _, tc := range []struct {
			name, target, forwarded, serving string
			pdChecked, msChecked             int32
		}{
			{"receiver-is-primary", "b:3379", "http://a:3379", "http://b:3379", 0, 1},
			{"forwarded-primary", "b:3379", "http://a:3379", "http://a:3379", 1, 1},
			{"replacement-primary", "b:3379", "http://a:3379", "http://c:3379", 0, 0},
			{"direct-case-only", "TSO-1.Example:3379", "", "http://tso-1.example:3379", 1, 1},
			{"forwarded-case-only", "b:3379", "http://TSO-1.Example:3379", "http://tso-1.example:3379", 1, 1},
			{"forwarded-trailing-slash", "b:3379", "http://a:3379/", "https://a:3379", 1, 1},
			{"direct-portless", "TSO-1.Example", "", "https://tso-1.example/", 1, 1},
		} {
			t.Run(fmt.Sprintf("%T/%s", factory, tc.name), func(t *testing.T) {
				re := require.New(t)
				conn, err := grpc.NewClient(tc.target, grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithStreamInterceptor(func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ grpc.Streamer, _ ...grpc.CallOption) (grpc.ClientStream, error) {
						return &buildingTestStream{ctx: ctx}, nil
					}))
				re.NoError(err)
				defer func() { re.NoError(conn.Close()) }()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.forwarded != "" {
					ctx = grpcutil.BuildForwardContext(ctx, tc.forwarded)
				}
				stream, err := factory.makeBuilder(conn).build(ctx, cancel, time.Second)
				re.NoError(err)
				defer func() {
					cancel()
					stream.WaitForClosed()
				}()
				conCtxMgr := cctx.NewManager[*tsoStream]()
				re.True(conCtxMgr.Store(ctx, cancel, tc.target, stream))
				discovery := &countingServiceDiscovery{}
				discovery.serving.Store(tc.serving)
				td := newTSODispatcher(t.Context(), &mockTSOServiceProvider{
					option: opt.NewOption(), conCtxMgr: conCtxMgr, svcDiscovery: discovery,
				})
				defer td.close()
				bo := retry.InitialBackoffer(time.Millisecond, time.Millisecond, time.Millisecond)
				re.True(td.handleProcessRequestError(t.Context(), bo, conCtxMgr, conCtxMgr.GetConnectionCtx(tc.target), fmt.Errorf("%s", errs.NotLeaderErr)))
				checked := tc.msChecked
				if _, isPD := factory.(*PDStreamBuilderFactory); isPD {
					checked = tc.pdChecked
				}
				re.Equal(checked, discovery.checkCount.Load(), "refresh must cover both the receiving endpoint and the cached primary")
				re.Zero(discovery.scheduleCount.Load())
			})
		}
	}
}

type proxyServiceDiscovery struct {
	*countingServiceDiscovery
	connections map[string]*grpc.ClientConn
}

func (d *proxyServiceDiscovery) GetServiceURLs() []string {
	if d.GetServingURL() == "http://c:3379" {
		return []string{"http://c:3379"}
	}
	return []string{"http://a:3379", "http://b:3379"}
}

func (d *proxyServiceDiscovery) GetOrCreateGRPCConn(url string) (*grpc.ClientConn, error) {
	if conn := d.connections[url]; conn != nil {
		return conn, nil
	}
	return nil, errors.New("old primary is unavailable")
}

func (d *proxyServiceDiscovery) CheckMemberChanged() error {
	d.checkCount.Add(1)
	d.serving.Store("http://c:3379")
	return nil
}

type proxyTestStream struct {
	*buildingTestStream
	sent     chan struct{}
	primary  bool
	requests *atomic.Int32
}

func (s *proxyTestStream) SendMsg(any) error {
	s.requests.Add(1)
	select {
	case s.sent <- struct{}{}:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *proxyTestStream) RecvMsg(msg any) error {
	select {
	case <-s.sent:
		if !s.primary {
			return errors.New(errs.NotLeaderErr)
		}
		*msg.(*pdpb.TsoResponse) = pdpb.TsoResponse{
			Timestamp: &pdpb.Timestamp{Physical: 1, Logical: 1},
			Count:     1,
		}
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func TestProxyStreamMembershipRefresh(t *testing.T) {
	re := require.New(t)
	discovery := &proxyServiceDiscovery{
		countingServiceDiscovery: &countingServiceDiscovery{},
		connections:              make(map[string]*grpc.ClientConn),
	}
	discovery.serving.Store("http://a:3379")
	var secondaryRequests, primaryRequests atomic.Int32
	for _, endpoint := range []struct {
		target   string
		primary  bool
		requests *atomic.Int32
	}{
		{"b:3379", false, &secondaryRequests},
		{"c:3379", true, &primaryRequests},
	} {
		conn, err := grpc.NewClient(endpoint.target,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithUnaryInterceptor(func(_ context.Context, _ string, _ any, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
				reply.(*healthpb.HealthCheckResponse).Status = healthpb.HealthCheckResponse_SERVING
				return nil
			}),
			grpc.WithStreamInterceptor(func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ grpc.Streamer, _ ...grpc.CallOption) (grpc.ClientStream, error) {
				return &proxyTestStream{
					buildingTestStream: &buildingTestStream{ctx: ctx},
					sent:               make(chan struct{}, 1),
					primary:            endpoint.primary,
					requests:           endpoint.requests,
				}, nil
			}))
		re.NoError(err)
		t.Cleanup(func() { re.NoError(conn.Close()) })
		discovery.connections["http://"+endpoint.target] = conn
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	option := opt.NewOption()
	option.Timeout = time.Second
	option.SetEnableTSOFollowerProxy(true)
	cli := NewClient(ctx, option, discovery, &PDStreamBuilderFactory{})
	defer cli.cancel(nil)
	cli.leaderURL.Store(discovery.GetServingURL())
	// Only B can be connected from the old member list. C is discovered by the error handler.
	re.True(cli.updateConnectionCtxs(ctx))
	connection := cli.conCtxMgr.GetConnectionCtx("http://b:3379")
	re.NotNil(connection)
	defer cli.conCtxMgr.ReleaseAll()
	td := newTSODispatcher(ctx, cli)
	var wg sync.WaitGroup
	wg.Add(1)
	go td.handleDispatcher(&wg)
	defer func() {
		td.close()
		wg.Wait()
	}()
	request := func() error {
		req := &Request{requestCtx: ctx, clientCtx: ctx, done: make(chan error, 1)}
		td.push(req)
		select {
		case err := <-req.done:
			return err
		case <-time.After(2 * time.Second):
			t.Fatal("request did not complete")
			return nil
		}
	}
	re.True(errs.IsLeaderChange(request()), "the secondary must reject the first request")
	connection.Stream.WaitForClosed()
	re.NoError(request(), "the next request must discover and use the replacement primary")
	re.Equal(int32(1), discovery.checkCount.Load(), "an unchanged cached primary requires a membership refresh")
	re.Zero(discovery.scheduleCount.Load())
	re.Equal(int32(1), secondaryRequests.Load())
	re.Equal(int32(1), primaryRequests.Load())
}

func TestCanceledStreamDiscovery(t *testing.T) {
	for _, tc := range []struct {
		name, streamLeader, forwarded, serving string
		scheduled                              int32
	}{
		{"same-leader", "http://old", "", "https://old", 1},
		{"same-leader-trailing-slash", "http://old", "", "https://old/", 1},
		{"same-leader-case-only", "http://old", "", "https://OLD/", 1},
		{"new-leader", "http://old", "", "http://new", 0},
		{"secondary-same-primary", "http://secondary", "http://old", "http://old", 1},
		{"secondary-case-only-primary", "http://secondary", "http://old", "https://OLD/", 1},
		{"secondary-is-primary", "http://secondary", "http://old", "http://secondary", 1},
		{"secondary-new-primary", "http://secondary", "http://old", "http://new", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			streamCtx, cancelStream := context.WithCancel(ctx)
			if tc.forwarded != "" {
				streamCtx = grpcutil.BuildForwardContext(streamCtx, tc.forwarded)
			}
			cancelStream()
			stream := newTSOStream(streamCtx, cancelStream, "http://follower", tc.streamLeader, newMockTSOStreamImpl(streamCtx, resultModeGenerated))
			defer stream.WaitForClosed()
			conCtxMgr := cctx.NewManager[*tsoStream]()
			re.True(conCtxMgr.Store(streamCtx, cancelStream, "http://follower", stream))
			discovery := &countingServiceDiscovery{}
			discovery.serving.Store(tc.serving)
			// Mock reconnection does not schedule discovery, so only the canceled-stream branch can refresh it.
			provider := &mockTSOServiceProvider{option: opt.NewOption(), conCtxMgr: conCtxMgr, svcDiscovery: discovery}
			td := newTSODispatcher(ctx, provider)
			var wg sync.WaitGroup
			wg.Add(1)
			go td.handleDispatcher(&wg)
			defer func() {
				td.close()
				wg.Wait()
			}()
			req := &Request{requestCtx: ctx, clientCtx: ctx, done: make(chan error, 1)}
			td.push(req)
			select {
			case err := <-req.done:
				re.NoError(err)
			case <-time.After(time.Second):
				t.Fatal("request did not recover after removing the canceled stream")
			}
			re.False(conCtxMgr.Exist("http://follower"))
			re.Equal(tc.scheduled, discovery.scheduleCount.Load())
			re.Zero(discovery.checkCount.Load())
		})
	}
}

type cleanupContext struct {
	context.Context
	beforeDone func()
}

func (c *cleanupContext) Done() <-chan struct{} {
	c.beforeDone()
	return c.Context.Done()
}

func TestDispatcherCleanupPreservesReplacement(t *testing.T) {
	for _, path := range []string{"canceled", "error"} {
		t.Run(path, func(t *testing.T) {
			re := require.New(t)
			option := opt.NewOption()
			option.Timeout = time.Second
			provider := newMockTSOServiceProvider(option, nil)
			provider.refresh = func(context.Context) bool { return false }
			manager := provider.conCtxMgr
			oldCtx, oldCancel := context.WithCancel(t.Context())
			oldInner := newMockTSOStreamImpl(oldCtx, resultModeGenerated)
			oldStream := newTSOStream(oldCtx, oldCancel, mockStreamURL, mockStreamURL, oldInner)
			newCtx, newCancel := context.WithCancel(t.Context())
			newInner := newMockTSOStreamImpl(newCtx, resultModeGenerated)
			newStream := newTSOStream(newCtx, newCancel, mockStreamURL, mockStreamURL, newInner)
			var replacement *cctx.ConnectionCtx[*tsoStream]
			replace := sync.OnceFunc(func() {
				manager.Store(newCtx, newCancel, mockStreamURL, newStream, true)
				replacement = manager.GetConnectionCtx(mockStreamURL)
			})
			registeredCtx := oldCtx
			if path == "canceled" {
				// Replace the selected connection before the dispatcher checks cancellation.
				registeredCtx = &cleanupContext{Context: oldCtx, beforeDone: replace}
			}
			re.True(manager.Store(registeredCtx, oldCancel, mockStreamURL, oldStream))
			selected := manager.GetConnectionCtx(mockStreamURL)
			dispatcher := newTSODispatcher(t.Context(), provider)
			var wg sync.WaitGroup
			t.Cleanup(func() {
				dispatcher.close()
				wg.Wait()
				manager.ReleaseAll()
				oldCancel()
				newCancel()
				oldInner.stop()
				newInner.stop()
				oldStream.WaitForClosed()
				newStream.WaitForClosed()
			})
			if path == "error" {
				replace()
				bo := retry.InitialBackoffer(time.Millisecond, time.Millisecond, time.Millisecond)
				re.True(dispatcher.handleProcessRequestError(t.Context(), bo, manager, selected, context.DeadlineExceeded))
				re.Same(replacement, manager.GetConnectionCtx(mockStreamURL))
			}
			wg.Add(1)
			go dispatcher.handleDispatcher(&wg)
			request := &Request{requestCtx: t.Context(), clientCtx: t.Context(), done: make(chan error, 1)}
			dispatcher.push(request)
			select {
			case err := <-request.done:
				re.Same(replacement, manager.GetConnectionCtx(mockStreamURL))
				re.NoError(newCtx.Err())
				re.NoError(err)
			case <-time.After(5 * time.Second):
				t.Fatal("replacement stream did not serve the request")
			}
			re.ErrorIs(oldCtx.Err(), context.Canceled)
		})
	}
}

func (s *testTSODispatcherSuite) checkIdleTokenCount(expectedTotal int) {
	// When the tsoDispatcher is idle, the dispatcher loop will acquire a token and wait for requests. Therefore
	// there should be N-1 free tokens remaining.
	spinStart := time.Now()
	for time.Since(spinStart) < time.Second {
		if s.dispatcher.tokenCount != expectedTotal {
			continue
		}
		if len(s.dispatcher.tokenCh) == expectedTotal-1 {
			break
		}
	}
	s.re.Equal(expectedTotal, s.dispatcher.tokenCount)
	s.re.Len(s.dispatcher.tokenCh, expectedTotal-1)
}

func (s *testTSODispatcherSuite) testStaticConcurrencyImpl(concurrency int) {
	ctx := context.Background()
	s.option.SetTSOClientRPCConcurrency(concurrency)

	// Make sure the state of the mock stream is clear. Unexpected batching may make the requests sent to the stream
	// less than expected, causing there are more `generateNext` signals or generated results.
	s.re.Empty(s.streamInner.resultCh)

	// The dispatcher may block on fetching requests, which is after checking concurrency option. Perform a request
	// to make sure the concurrency setting takes effect.
	req := s.sendReq(ctx)
	s.reqMustNotReady(req)
	s.streamInner.generateNext()
	s.reqMustReady(req)

	// For concurrent mode, the actual token count is twice the concurrency.
	// Note that the concurrency is a hint, and it's allowed to have more than `concurrency` requests running.
	tokenCount := concurrency
	if concurrency > 1 {
		tokenCount = concurrency * 2
	}
	s.checkIdleTokenCount(tokenCount)

	// As the failpoint `tsoDispatcherConcurrentModeNoDelay` is set, tsoDispatcher won't collect requests in blocking
	// way. And as `reqMustNotReady` delays for a while, requests shouldn't be batched as long as there are free tokens.
	// The first N requests (N=tokenCount) will each be a single batch, occupying a token. The last 3 are blocked,
	// and will be batched together once there is a free token.
	reqs := make([]*Request, 0, tokenCount+3)

	for range tokenCount + 3 {
		req := s.sendReq(ctx)
		s.reqMustNotReady(req)
		reqs = append(reqs, req)
	}

	// The dispatcher won't process more request batches if tokens are used up.
	// Note that `reqMustNotReady` contains a delay, which makes it nearly impossible that dispatcher is processing the
	// second batch but not finished yet.
	// Also note that in current implementation, the tsoStream tries to receive the next result before checking
	// the `tsoStream.pendingRequests` queue. Changing this behavior may need to update this test.
	for i := range tokenCount + 3 {
		expectedPending := max(min(tokenCount+1-i, tokenCount), 0)

		// Spin for a while as the dispatcher loop may have not finished sending next batch to pendingRequests
		spinStart := time.Now()
		for time.Since(spinStart) < time.Second {
			if expectedPending == len(s.stream.pendingRequests) {
				break
			}
		}
		s.re.Len(s.stream.pendingRequests, expectedPending)

		req := reqs[i]
		// The last 3 requests should be in a single batch. Don't need to generate new results for the last 2.
		if i <= tokenCount {
			s.reqMustNotReady(req)
			s.streamInner.generateNext()
		}
		s.reqMustReady(req)
	}
}

func (s *testTSODispatcherSuite) TestConcurrentRPC() {
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeNoDelay", "return"))
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherAlwaysCheckConcurrency", "return"))
	defer func() {
		s.re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeNoDelay"))
		s.re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/tsoDispatcherAlwaysCheckConcurrency"))
	}()

	s.testStaticConcurrencyImpl(1)
	s.testStaticConcurrencyImpl(2)
	s.testStaticConcurrencyImpl(4)
	s.testStaticConcurrencyImpl(16)
}

func (s *testTSODispatcherSuite) TestBatchDelaying() {
	ctx := context.Background()
	s.option.SetTSOClientRPCConcurrency(2)

	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeNoDelay", "return"))
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoStreamSimulateEstimatedRPCLatency", `return("12ms")`))
	defer func() {
		s.re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeNoDelay"))
		s.re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/tsoStreamSimulateEstimatedRPCLatency"))
	}()

	// Make sure concurrency option takes effect.
	req := s.sendReq(ctx)
	s.streamInner.generateNext()
	s.reqMustReady(req)

	// Trigger the check.
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeAssertDelayDuration", `return("6ms")`))
	defer func() {
		s.re.NoError(failpoint.Disable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeAssertDelayDuration"))
	}()
	req = s.sendReq(ctx)
	s.streamInner.generateNext()
	s.reqMustReady(req)

	// Try other concurrency.
	s.option.SetTSOClientRPCConcurrency(3)
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeAssertDelayDuration", `return("4ms")`))
	req = s.sendReq(ctx)
	s.streamInner.generateNext()
	s.reqMustReady(req)

	s.option.SetTSOClientRPCConcurrency(4)
	s.re.NoError(failpoint.Enable("github.com/tikv/pd/client/clients/tso/tsoDispatcherConcurrentModeAssertDelayDuration", `return("3ms")`))
	req = s.sendReq(ctx)
	s.streamInner.generateNext()
	s.reqMustReady(req)
}

func BenchmarkTSODispatcherHandleRequests(b *testing.B) {
	log.SetLevel(zapcore.FatalLevel)

	ctx := context.Background()

	reqPool := &sync.Pool{
		New: func() any {
			return &Request{
				done:     make(chan error, 1),
				physical: 0,
				logical:  0,
			}
		},
	}
	getReq := func() *Request {
		req := reqPool.Get().(*Request)
		req.clientCtx = ctx
		req.requestCtx = ctx
		req.physical = 0
		req.logical = 0
		req.start = time.Now()
		req.pool = reqPool
		return req
	}

	dispatcher := newTSODispatcher(ctx, newMockTSOServiceProvider(opt.NewOption(), nil))
	var wg sync.WaitGroup
	wg.Add(1)

	go dispatcher.handleDispatcher(&wg)
	defer func() {
		dispatcher.close()
		wg.Wait()
	}()

	b.ResetTimer()
	for b.Loop() {
		req := getReq()
		dispatcher.push(req)
		_, _, err := req.Wait()
		if err != nil {
			panic(fmt.Sprintf("unexpected error from tsoReq: %+v", err))
		}
	}
	// Don't count the time cost in `defer`
	b.StopTimer()
}
