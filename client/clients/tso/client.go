// Copyright 2023 TiKV Project Authors.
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
	"math/rand/v2"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
	cctx "github.com/tikv/pd/client/pkg/connectionctx"
	"github.com/tikv/pd/client/pkg/utils/grpcutil"
	"github.com/tikv/pd/client/pkg/utils/tlsutil"
	sd "github.com/tikv/pd/client/servicediscovery"
)

const (
	// defaultMaxTSOBatchSize is the default max size of the TSO request batch.
	defaultMaxTSOBatchSize = 10000
	dispatchRetryDelay     = 50 * time.Millisecond
	dispatchRetryCount     = 2
)

// Client defines the interface of a TSO client.
type Client interface {
	// GetTS gets a timestamp from PD or TSO microservice.
	GetTS(ctx context.Context) (int64, int64, error)
	// GetTSAsync starts a timestamp request without waiting for the result.
	// Wait on the returned future can retry leader changes and closed TSO streams
	// while the request context is active, up to the retry limit.
	GetTSAsync(ctx context.Context) TSFuture
	// GetMinTS gets a timestamp from PD or the minimal timestamp across all keyspace groups from
	// the TSO microservice.
	GetMinTS(ctx context.Context) (int64, int64, error)

	// Deprecated: the Local TSO feature has been deprecated. Regardless of the
	// parameters passed, the behavior of this interface will be equivalent to
	// `GetTS`. If you want to use a separately deployed TSO service,
	// please refer to the deployment of the TSO microservice.
	GetLocalTS(ctx context.Context, _ string) (int64, int64, error)
	// Deprecated: the Local TSO feature has been deprecated. Regardless of the
	// parameters passed, the behavior of this interface will be equivalent to
	// `GetTSAsync`. If you want to use a separately deployed TSO service,
	// please refer to the deployment of the TSO microservice.
	GetLocalTSAsync(ctx context.Context, _ string) TSFuture
}

// Cli is the implementation of the TSO client.
type Cli struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup
	option *opt.Option

	svcDiscovery sd.ServiceDiscovery
	tsoStreamBuilderFactory
	// leaderURL is the URL of the TSO leader.
	leaderURL atomic.Value
	// leaderSwitchedMu serializes leader updates with changes to the stream registry.
	// leaderSwitchedCh identifies the current leader generation, including A-to-B-to-A changes.
	leaderSwitchedMu sync.Mutex
	leaderSwitchedCh chan struct{}
	conCtxMgr        *cctx.Manager[*tsoStream]
	updateConCtxsCh  chan struct{}

	// tsoReqPool is the pool to recycle `*tsoRequest`.
	tsoReqPool *sync.Pool
	// dispatcher is used to dispatch the TSO requests to the channel.
	dispatcher atomic.Pointer[tsoDispatcher]
}

// NewClient returns a new TSO client.
func NewClient(
	ctx context.Context, option *opt.Option,
	svcDiscovery sd.ServiceDiscovery, factory tsoStreamBuilderFactory,
) *Cli {
	ctx, cancel := context.WithCancelCause(ctx)
	c := &Cli{
		ctx:                     ctx,
		cancel:                  cancel,
		option:                  option,
		svcDiscovery:            svcDiscovery,
		tsoStreamBuilderFactory: factory,
		leaderSwitchedCh:        make(chan struct{}),
		conCtxMgr:               newConnectionCtxManager(),
		updateConCtxsCh:         make(chan struct{}, 1),
		tsoReqPool: &sync.Pool{
			New: func() any {
				return &Request{
					done:     make(chan error, 1),
					physical: 0,
					logical:  0,
				}
			},
		},
	}

	c.svcDiscovery.ExecAndAddLeaderSwitchedCallback(c.updateTSOLeaderURL)
	c.svcDiscovery.AddMembersChangedCallback(c.scheduleUpdateTSOConnectionCtxs)

	return c
}

func (c *Cli) getOption() *opt.Option { return c.option }

func (c *Cli) supportsTSOFollowerProxy() bool {
	_, isPD := c.tsoStreamBuilderFactory.(*PDStreamBuilderFactory)
	return isPD
}

func (c *Cli) isTSOFollowerProxyEnabled() bool {
	return c.supportsTSOFollowerProxy() && c.option.GetEnableTSOFollowerProxy()
}

func (c *Cli) getServiceDiscovery() sd.ServiceDiscovery { return c.svcDiscovery }

func (c *Cli) getConnectionCtxMgr() *cctx.Manager[*tsoStream] { return c.conCtxMgr }

func (c *Cli) getDispatcher() *tsoDispatcher {
	return c.dispatcher.Load()
}

// GetRequestPool gets the request pool of the TSO client.
func (c *Cli) GetRequestPool() *sync.Pool {
	return c.tsoReqPool
}

// Setup initializes the TSO client.
func (c *Cli) Setup() {
	c.start(false)
}

// SetupWithInitializedDiscovery starts the TSO client after discovery Init.
// The caller must ensure Init has completed successfully.
func (c *Cli) SetupWithInitializedDiscovery() {
	c.start(true)
}

func (c *Cli) start(discoveryInitialized bool) {
	// Daemon goroutine to update the connectionCtxs periodically and handle the `connectionCtxs` update event.
	c.wg.Add(1)
	go c.connectionCtxsUpdater()
	if !discoveryInitialized {
		if err := c.svcDiscovery.CheckMemberChanged(); err != nil {
			log.Warn("[tso] failed to check member changed", errs.ZapError(err))
		}
	}
	c.tryCreateTSODispatcher()
}

// Close closes the TSO client
func (c *Cli) Close() {
	c.shutdown(nil)
}

// Retire closes a replaced TSO provider and lets pending requests retry on its successor.
func (c *Cli) Retire() {
	c.shutdown(errs.ErrClientTSOStreamClosed)
}

func (c *Cli) shutdown(cause error) {
	if c == nil {
		return
	}
	log.Info("[tso] closing tso client")

	c.cancel(cause)
	c.wg.Wait()

	log.Info("[tso] close tso client")
	if dispatcher := c.getDispatcher(); dispatcher != nil {
		dispatcher.close()
	}
	log.Info("[tso] tso client is closed")
}

// IsClosed reports whether the TSO client has been canceled.
func (c *Cli) IsClosed() bool {
	return c.ctx.Err() != nil
}

// scheduleUpdateTSOConnectionCtxs schedules the update of the TSO connection contexts.
func (c *Cli) scheduleUpdateTSOConnectionCtxs() {
	select {
	case c.updateConCtxsCh <- struct{}{}:
	default:
	}
}

// GetTSORequest gets a TSO request from the pool.
func (c *Cli) GetTSORequest(ctx context.Context) *Request {
	req := c.tsoReqPool.Get().(*Request)
	// Set needed fields in the request before using it.
	req.start = time.Now()
	req.pool = c.tsoReqPool
	req.requestCtx = ctx
	req.clientCtx = c.ctx
	req.physical = 0
	req.logical = 0
	req.streamID = ""
	return req
}

func (c *Cli) getLeaderURL() string {
	url := c.leaderURL.Load()
	if url == nil {
		return ""
	}
	return url.(string)
}

// getTSOLeaderClientConn returns the TSO leader gRPC client connection.
func (c *Cli) getTSOLeaderClientConn() (*grpc.ClientConn, string, error) {
	url := c.getLeaderURL()
	if len(url) == 0 {
		log.Fatal("[tso] the tso leader should exist")
	}
	cc, err := c.svcDiscovery.GetOrCreateGRPCConn(url)
	if err != nil {
		log.Warn("[tso] failed to get tso leader client connection",
			zap.String("serving-url", url), errs.ZapError(err))
		return nil, url, err
	}
	return cc, url, nil
}

// newConnectionCtxManager creates the manager of TSO streams. An evicted stream fails its
// pending requests with a retryable error, so that callers like GetTS retry them on another
// stream at once.
func newConnectionCtxManager() *cctx.Manager[*tsoStream] {
	return cctx.NewManagerWithEvictHook((*tsoStream).markEvicted)
}

func (c *Cli) updateTSOLeaderURL(url string) error {
	c.leaderSwitchedMu.Lock()
	oldURL := c.getLeaderURL()
	if oldURL != url {
		c.leaderURL.Store(url)
		close(c.leaderSwitchedCh)
		c.leaderSwitchedCh = make(chan struct{})
	}
	c.leaderSwitchedMu.Unlock()
	log.Info("[tso] switch the tso leader serving url",
		zap.String("old-url", oldURL),
		zap.String("new-url", url))
	// Try to create the TSO dispatcher if it is not created yet.
	c.tryCreateTSODispatcher()
	// Update the TSO connection contexts after the dispatcher is ready.
	c.scheduleUpdateTSOConnectionCtxs()
	return nil
}

// leaderSwitched returns a channel that is closed when the leader URL changes.
// Get the channel before reading the leader URL so that an update in between is not missed.
func (c *Cli) leaderSwitched() <-chan struct{} {
	c.leaderSwitchedMu.Lock()
	defer c.leaderSwitchedMu.Unlock()
	return c.leaderSwitchedCh
}

// updateStreamsForLeader applies a registry change only while its captured leader
// generation is current. Connection lookup, health checks and stream construction
// must happen outside this critical section.
func (c *Cli) updateStreamsForLeader(leaderSwitched <-chan struct{}, update func()) bool {
	c.leaderSwitchedMu.Lock()
	defer c.leaderSwitchedMu.Unlock()
	if leaderSwitched != c.leaderSwitchedCh {
		return false
	}
	update()
	return true
}

// backupClientConn gets a grpc client connection of the current reachable and healthy
// backup service endpoints randomly. Backup service endpoints are followers in a
// quorum-based cluster or secondaries in a primary/secondary configured cluster.
// Exclude the captured leader while discovery is still updating its backup list.
func (c *Cli) backupClientConn(leaderURL string) (*grpc.ClientConn, string) {
	backupURLs := c.svcDiscovery.GetBackupURLs()
	urls := make([]string, 0, len(backupURLs))
	for _, url := range backupURLs {
		if url != leaderURL {
			urls = append(urls, url)
		}
	}
	if len(urls) < 1 {
		return nil, ""
	}
	var (
		cc  *grpc.ClientConn
		err error
	)
	for range urls {
		url := urls[rand.IntN(len(urls))]
		if cc, err = c.svcDiscovery.GetOrCreateGRPCConn(url); err != nil {
			continue
		}
		healthCtx, healthCancel := context.WithTimeout(c.ctx, c.option.Timeout)
		resp, err := healthpb.NewHealthClient(cc).Check(healthCtx, &healthpb.HealthCheckRequest{Service: ""})
		healthCancel()
		if err == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			return cc, url
		}
	}
	return nil, ""
}

// connectionCtxsUpdater updates the `connectionCtxs` regularly.
func (c *Cli) connectionCtxsUpdater() {
	defer c.wg.Done()
	log.Info("[tso] start tso connection contexts updater")

	var updateTicker = &time.Ticker{}
	setNewUpdateTicker := func(interval time.Duration) {
		if updateTicker.C != nil {
			updateTicker.Stop()
		}
		if interval == 0 {
			updateTicker = &time.Ticker{}
		} else {
			updateTicker = time.NewTicker(interval)
		}
	}
	// If the TSO Follower Proxy is enabled, set the update interval to the member update interval.
	if c.isTSOFollowerProxyEnabled() {
		setNewUpdateTicker(sd.MemberUpdateInterval)
	}
	// Set to nil before returning to ensure that the existing ticker can be GC.
	defer setNewUpdateTicker(0)

	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	// Replacement clients share the option channel. Leave its notifications
	// for the PD provider that supports follower proxy.
	var followerProxyUpdates <-chan struct{}
	if c.supportsTSOFollowerProxy() {
		followerProxyUpdates = c.option.EnableTSOFollowerProxyCh
	}
	for {
		c.updateConnectionCtxs(ctx)
		select {
		case <-ctx.Done():
			log.Info("[tso] exit tso connection contexts updater")
			return
		case <-followerProxyUpdates:
			enableTSOFollowerProxy := c.isTSOFollowerProxyEnabled()
			log.Info("[tso] tso follower proxy status changed",
				zap.Bool("enable", enableTSOFollowerProxy))
			if enableTSOFollowerProxy && updateTicker.C == nil {
				// Because the TSO Follower Proxy is enabled,
				// the periodic check needs to be performed.
				setNewUpdateTicker(sd.MemberUpdateInterval)
				failpoint.Inject("speedUpTsoDispatcherUpdateInterval", func() {
					setNewUpdateTicker(10 * time.Millisecond)
				})
			} else if !enableTSOFollowerProxy && updateTicker.C != nil {
				// Because the TSO Follower Proxy is disabled,
				// the periodic check needs to be turned off.
				setNewUpdateTicker(0)
			}
		case <-updateTicker.C:
			// Triggered periodically when the TSO Follower Proxy is enabled.
		case <-c.updateConCtxsCh:
			// Triggered by the leader/follower change.
		}
	}
}

// updateConnectionCtxs will choose the proper way to update the connections.
// It will return a bool to indicate whether the update is successful.
func (c *Cli) updateConnectionCtxs(ctx context.Context) bool {
	// Normal connection creating, it will be affected by the `enableForwarding`.
	createTSOConnection := c.tryConnectToTSO
	if c.isTSOFollowerProxyEnabled() {
		createTSOConnection = c.tryConnectToTSOWithProxy
	}
	return createTSOConnection(ctx) == nil && c.conCtxMgr.Size() > 0
}

// tryConnectToTSO will try to connect to the TSO leader. If the connection becomes unreachable
// and enableForwarding is true, it will create a new connection to a follower to do the forwarding,
// while a new daemon will be created also to switch back to a normal leader connection ASAP the
// connection comes back to normal.
func (c *Cli) tryConnectToTSO(ctx context.Context) error {
	var (
		retryableErrNum uint64
		lastErr         error
		url             string
		attempts        int
	)

	start := time.Now()
	timer := time.NewTimer(constants.RetryInterval)
	defer timer.Stop()
	_, standalone := c.svcDiscovery.(sd.TSOServiceDiscovery)
	// Retry several times before falling back to the follower when the network problem happens
	for range constants.MaxRetryTimes {
		attempts++
		// The next attempt starts one interval after this one starts, or earlier if the leader
		// switches, so a slow attempt does not add a full interval on top of itself.
		timer.Reset(constants.RetryInterval)
		// Standalone discovery already confirmed the primary. Refresh it
		// again only if connecting fails, not on every successful switch.
		if !standalone {
			c.svcDiscovery.ScheduleCheckMemberChanged()
		}
		leaderSwitched := c.leaderSwitched()
		cc, leaderURL, dialErr := c.getTSOLeaderClientConn()
		url = leaderURL
		if dialErr != nil {
			lastErr = dialErr
		}
		reused := false
		if !c.updateStreamsForLeader(leaderSwitched, func() {
			if c.conCtxMgr.Exist(url) {
				// Just trigger the clean up of the stale connection contexts.
				c.conCtxMgr.GC(func(curURL string) bool { return curURL != url })
				reused = true
			}
		}) {
			retryableErrNum++
			continue
		}
		if reused {
			return nil
		}
		if cc != nil {
			cctx, cancel := context.WithCancel(ctx)
			stream, err := c.tsoStreamBuilderFactory.makeBuilder(cc).build(cctx, cancel, c.option.Timeout)
			failpoint.Inject("unreachableNetwork", func() {
				stream = nil
				err = status.New(codes.Unavailable, "unavailable").Err()
			})
			if stream != nil && err == nil {
				failpoint.InjectCall("pauseBeforeBackgroundStoreTSOLeaderStream")
				stored := false
				stream.leaderGeneration = leaderSwitched
				current := c.updateStreamsForLeader(leaderSwitched, func() {
					stored = c.conCtxMgr.CleanAllAndStore(cctx, cancel, url, stream)
				})
				failpoint.InjectCall("notifyAfterBackgroundStoreTSOLeaderStream")
				if !stored {
					cancel()
				}
				if !current {
					retryableErrNum++
					continue
				}
				return nil
			}

			lastErr = err
			if err != nil && c.option.EnableForwarding {
				// The reason we need to judge if the error code is equal to "Canceled" here is that
				// when we create a stream we use a goroutine to manually control the timeout of the connection.
				// There is no need to wait for the transport layer timeout which can reduce the time of unavailability.
				// But it conflicts with the retry mechanism since we use the error code to decide if it is caused by network error.
				// And actually the `Canceled` error can be regarded as a kind of network error in some way.
				if rpcErr, ok := status.FromError(err); ok && (errs.IsNetworkError(rpcErr.Code()) || rpcErr.Code() == codes.Canceled) {
					retryableErrNum++
				}
			}
			cancel()
		} else {
			retryableErrNum++
		}
		if standalone {
			c.svcDiscovery.ScheduleCheckMemberChanged()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		case <-leaderSwitched:
			// Retry with the new leader without waiting for the interval.
		}
	}

	var followerURL, forwardedHost string
	if c.option.EnableForwarding && retryableErrNum == constants.MaxRetryTimes {
		// Capture the generation before backup lookup and health checks so a
		// leader change during either operation invalidates the fallback.
		leaderSwitched := c.leaderSwitched()
		forwardedHost = c.getLeaderURL()
		if len(forwardedHost) == 0 {
			return errors.Errorf("cannot find the tso leader")
		}
		backupClientConn, backupURL := c.backupClientConn(forwardedHost)
		if backupClientConn != nil {
			followerURL = backupURL
			// create the follower stream
			attempts++
			streamCtx, cancel := context.WithCancel(ctx)
			streamCtx = grpcutil.BuildForwardContext(streamCtx, forwardedHost)
			stream, err := c.tsoStreamBuilderFactory.makeBuilder(backupClientConn).build(streamCtx, cancel, c.option.Timeout)
			if err == nil {
				forwardedHostTrim := tlsutil.TrimHTTPPrefix(forwardedHost)
				addr := tlsutil.TrimHTTPPrefix(backupURL)
				stored := false
				stream.leaderGeneration = leaderSwitched
				c.updateStreamsForLeader(leaderSwitched, func() {
					// Preserve only a usable route published for the current generation.
					if c.conCtxMgr.ExistIf(func(current *cctx.ConnectionCtx[*tsoStream]) bool {
						return current.Stream.leaderGeneration == leaderSwitched &&
							current.Ctx.Err() == nil && current.Stream.GetRecvError() == nil
					}) {
						return
					}
					// An obsolete forwarded route can occupy the same backup URL.
					c.conCtxMgr.GC(func(curURL string) bool { return curURL == backupURL })
					stored = c.conCtxMgr.CleanAllAndStore(streamCtx, cancel, backupURL, stream)
				})
				if !stored {
					cancel()
					return nil
				}
				fields := []zap.Field{
					zap.String("follower-url", backupURL),
					zap.String("forwarded-to", forwardedHost),
					zap.Int("attempts", attempts),
					zap.Duration("elapsed", time.Since(start)),
				}
				if lastErr != nil {
					fields = append(fields, zap.NamedError("last-direct-error", lastErr))
				}
				log.Info("[tso] fall back to use follower to forward tso stream", fields...)
				// the goroutine is used to check the network and change back to the original stream
				c.wg.Add(1)
				go c.checkLeader(ctx, stream, cancel, leaderSwitched, forwardedHostTrim, backupURL, forwardedHost)
				metrics.RequestForwarded.WithLabelValues(forwardedHostTrim, addr).Set(1)
				return nil
			}
			lastErr = err
			cancel()
		}
	}
	if lastErr != nil {
		log.Warn("[tso] update connection contexts failed",
			zap.String("leader-url", url),
			zap.String("follower-url", followerURL),
			zap.String("forwarded-to", forwardedHost),
			zap.Int("attempts", attempts),
			zap.Duration("elapsed", time.Since(start)),
			zap.Error(lastErr))
	}
	return lastErr
}

func (c *Cli) checkLeader(
	ctx context.Context,
	forwardStream *tsoStream,
	forwardCancel context.CancelFunc,
	leaderSwitched <-chan struct{},
	forwardedHostTrim, backupURL, url string,
) {
	defer c.wg.Done()
	defer func() {
		c.leaderSwitchedMu.Lock()
		// Keep recovery-driven cancellation retryable while preserving caller cancellation.
		if ctx.Err() == nil {
			forwardStream.markEvicted()
		}
		forwardCancel()
		if current := c.conCtxMgr.GetConnectionCtx(backupURL); current != nil && current.Stream == forwardStream {
			c.conCtxMgr.Release(backupURL)
		}
		c.leaderSwitchedMu.Unlock()
		metrics.RequestForwarded.WithLabelValues(forwardedHostTrim, tlsutil.TrimHTTPPrefix(backupURL)).Set(0)
	}()
	// Dial failures are logged by getTSOLeaderClientConn and retried below.
	cc, u, _ := c.getTSOLeaderClientConn()
	var healthCli healthpb.HealthClient
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-leaderSwitched:
			return
		default:
		}
		// the tso leader change, we need to re-establish the stream
		if u != url {
			log.Info("[tso] the tso leader is changed", zap.String("origin", url), zap.String("new", u))
			return
		}
		if healthCli == nil && cc != nil {
			healthCli = healthpb.NewHealthClient(cc)
		}
		if healthCli != nil {
			healthCtx, healthCancel := context.WithTimeout(ctx, c.option.Timeout)
			resp, err := healthCli.Check(healthCtx, &healthpb.HealthCheckRequest{Service: ""})
			failpoint.Inject("unreachableNetwork", func() {
				resp.Status = healthpb.HealthCheckResponse_UNKNOWN
			})
			healthCancel()
			if err == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING {
				// create a stream of the original tso leader
				cctx, cancel := context.WithCancel(ctx)
				stream, err := c.tsoStreamBuilderFactory.makeBuilder(cc).build(cctx, cancel, c.option.Timeout)
				if err == nil && stream != nil {
					stored := false
					stream.leaderGeneration = leaderSwitched
					c.updateStreamsForLeader(leaderSwitched, func() {
						stored = c.conCtxMgr.CleanAllAndStore(cctx, cancel, url, stream)
					})
					if !stored {
						cancel()
					} else {
						log.Info("[tso] recover the original tso stream since the network has become normal", zap.String("url", url))
						failpoint.InjectCall("afterTSOLeaderStreamRecovery")
					}
					return
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-leaderSwitched:
			return
		case <-ticker.C:
			// To ensure we can get the latest tso leader and once it's changed, we can exit this function.
			cc, u, _ = c.getTSOLeaderClientConn()
		}
	}
}

// tryConnectToTSOWithProxy will create multiple streams to all the service endpoints to work as
// a TSO proxy to reduce the pressure of the main serving service endpoint.
func (c *Cli) tryConnectToTSOWithProxy(ctx context.Context) error {
	start := time.Now()
	leaderSwitched := c.leaderSwitched()
	tsoStreamBuilders := c.getAllTSOStreamBuilders()
	forwardedHost := c.getLeaderURL()
	leaderAddr := forwardedHost
	if len(forwardedHost) == 0 {
		err := errors.Errorf("cannot find the tso leader")
		log.Warn("[tso] update connection contexts failed", zap.Duration("elapsed", time.Since(start)), zap.Error(err))
		return err
	}
	// GC the stale one.
	if !c.updateStreamsForLeader(leaderSwitched, func() {
		c.conCtxMgr.GC(func(addr string) bool {
			_, ok := tsoStreamBuilders[addr]
			if !ok {
				log.Info("[tso] remove the stale tso stream",
					zap.String("addr", addr))
			}
			return !ok
		})
	}) {
		return nil
	}
	// Update the missing one.
	for addr, tsoStreamBuilder := range tsoStreamBuilders {
		if c.conCtxMgr.Exist(addr) {
			continue
		}
		cctx, cancel := context.WithCancel(ctx)
		forwardedTo := ""
		// Do not proxy the leader client.
		if addr != leaderAddr {
			forwardedTo = forwardedHost
			cctx = grpcutil.BuildForwardContext(cctx, forwardedTo)
		}
		// Create the TSO stream.
		stream, err := tsoStreamBuilder.build(cctx, cancel, c.option.Timeout)
		if err == nil {
			stored := false
			stream.leaderGeneration = leaderSwitched
			current := c.updateStreamsForLeader(leaderSwitched, func() {
				stored = c.conCtxMgr.Store(cctx, cancel, addr, stream)
			})
			if !stored {
				cancel()
				if !current {
					return nil
				}
				continue
			}
			if addr != leaderAddr {
				forwardedHostTrim := tlsutil.TrimHTTPPrefix(forwardedHost)
				addrTrim := tlsutil.TrimHTTPPrefix(addr)
				metrics.RequestForwarded.WithLabelValues(forwardedHostTrim, addrTrim).Set(1)
			}
			continue
		}
		cancel()
		log.Error("[tso] create the tso stream failed",
			zap.String("addr", addr),
			zap.String("leader-url", leaderAddr),
			zap.String("forwarded-to", forwardedTo),
			zap.Error(err))
	}
	return nil
}

// getAllTSOStreamBuilders returns a TSO stream builder for every service endpoint of TSO leader/followers
// or of keyspace group primary/secondaries.
func (c *Cli) getAllTSOStreamBuilders() map[string]tsoStreamBuilder {
	var (
		addrs          = c.svcDiscovery.GetServiceURLs()
		streamBuilders = make(map[string]tsoStreamBuilder, len(addrs))
		cc             *grpc.ClientConn
		err            error
	)
	for _, addr := range addrs {
		if len(addrs) == 0 {
			continue
		}
		if cc, err = c.svcDiscovery.GetOrCreateGRPCConn(addr); err != nil {
			continue
		}
		healthCtx, healthCancel := context.WithTimeout(c.ctx, c.option.Timeout)
		resp, err := healthpb.NewHealthClient(cc).Check(healthCtx, &healthpb.HealthCheckRequest{Service: ""})
		healthCancel()
		if err == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			streamBuilders[addr] = c.makeBuilder(cc)
		}
	}
	return streamBuilders
}

// tryCreateTSODispatcher will try to create the TSO dispatcher if it is not created yet.
func (c *Cli) tryCreateTSODispatcher() {
	if c.ctx.Err() != nil {
		return
	}
	// The dispatcher is already created.
	if c.getDispatcher() != nil {
		return
	}
	// The TSO leader is not ready.
	url := c.getLeaderURL()
	if len(url) == 0 {
		return
	}
	dispatcher := newTSODispatcher(c.ctx, c)
	c.wg.Add(1)
	go dispatcher.handleDispatcher(&c.wg)
	// Try to set the dispatcher atomically.
	if swapped := c.dispatcher.CompareAndSwap(nil, dispatcher); !swapped {
		dispatcher.close()
	}
}

// DispatchRequest will send the TSO request to the corresponding TSO dispatcher.
// A non-nil error means the caller must complete the request. A nil error means
// push or the dispatcher owns completion, including cancellation and shutdown.
func (c *Cli) DispatchRequest(request *Request) (bool, error) {
	if c.getDispatcher() == nil {
		err := errs.ErrClientGetTSO.FastGenByArgs("tso dispatcher is not ready")
		log.Warn("[tso] dispatch tso request error", errs.ZapError(err))
		c.svcDiscovery.ScheduleCheckMemberChanged()
		// New dispatcher could be created in the meantime, which is retryable.
		return true, err
	}

	defer trace.StartRegion(request.requestCtx, "pdclient.tsoReqEnqueue").End()
	select {
	case <-request.requestCtx.Done():
		// Caller cancelled the request, no need to retry.
		return false, request.requestCtx.Err()
	case <-request.clientCtx.Done():
		err := clientContextError(request.clientCtx)
		return errs.ErrClientTSOStreamClosed.Equal(err), err
	case <-c.ctx.Done():
		// tsoClient is closed due to the service mode switch, which is retryable.
		return true, clientContextError(c.ctx)
	default:
		// This failpoint will increase the possibility that the request is sent to a closed dispatcher.
		failpoint.Inject("delayDispatchTSORequest", func() {
			time.Sleep(time.Second)
		})
		c.getDispatcher().push(request)
	}
	return false, nil
}
