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

package pd

import (
	"context"
	"crypto/tls"
	goerrors "errors"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/clients/tso"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/metrics"
	"github.com/tikv/pd/client/opt"
	sd "github.com/tikv/pd/client/servicediscovery"
)

const (
	dispatchRetryDelay = 50 * time.Millisecond
	dispatchRetryCount = 2
)

type innerClient struct {
	keyspaceID       uint32
	keyspaceMeta     *keyspacepb.KeyspaceMeta // keyspace metadata
	svrUrls          []string
	serviceDiscovery sd.ServiceDiscovery
	tokenDispatcher  *tokenDispatcher

	// For service mode switching.
	serviceModeKeeper

	// For internal usage.
	updateTokenConnectionCh chan struct{}
	tokenConnectionMu       sync.Mutex
	tokenConnectionCancel   context.CancelFunc

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	tlsCfg *tls.Config
	option *opt.Option
}

func (c *innerClient) init(updateKeyspaceIDCb sd.UpdateKeyspaceIDFunc) error {
	c.serviceDiscovery = sd.NewServiceDiscovery(
		c.ctx, c.cancel, &c.wg, c.setServiceMode,
		updateKeyspaceIDCb, c.keyspaceID, c.svrUrls, c.tlsCfg, c.option)
	if err := c.setup(); err != nil {
		c.cancel()
		if c.serviceDiscovery != nil {
			c.serviceDiscovery.Close()
		}
		return err
	}
	c.msDiscovery = sd.NewRouterServiceDiscovery(c.ctx, c, c.serviceDiscovery,
		c.tlsCfg, c.option)
	c.serviceDiscovery.AddMembersChangedCallback(c.onRouterMembersChanged)
	c.msDiscovery.AddMembersChangedCallback(c.onRouterMembersChanged)

	// Check if the router client has been enabled.
	if c.option.GetEnableRouterClient() {
		c.enableRouterClient()
	}

	c.wg.Add(1)
	go c.routerClientInitializer()
	return nil
}

func (c *innerClient) routerClientInitializer() {
	log.Info("[pd] start router client initializer")
	defer c.wg.Done()
	for {
		select {
		case <-c.ctx.Done():
			log.Info("[pd] exit router client initializer")
			return
		case <-c.option.EnableRouterClientCh:
			if c.option.GetEnableRouterClient() {
				log.Info("[pd] notified to enable the router client")
				c.enableRouterClient()
			} else {
				log.Info("[pd] notified to disable the router client")
				c.disableRouterClient()
			}
		}
	}
}

func (c *innerClient) enableRouterClient() {
	// Check if the router client has been enabled.
	if c.routerClient.Load() != nil {
		return
	}
	// Create a new router client first before acquiring the lock.
	routerClient := router.NewClientWithoutCallbacks(c.ctx, c.serviceDiscovery, c.msDiscovery, c.option)
	c.Lock()
	// Double check if the router client has been enabled.
	if c.routerClient.Load() != nil {
		// Release the lock and close the router client.
		c.Unlock()
		routerClient.Close()
		return
	}
	c.routerClient.Store(routerClient)
	c.Unlock()
	// Trigger a refresh after publishing routerClient in case a leader switch
	// or member change raced with NewClientWithoutCallbacks before callbacks saw it.
	routerClient.ScheduleUpdateConnection()
}

func (c *innerClient) disableRouterClient() {
	c.Lock()
	routerClient := c.routerClient.Swap(nil)
	c.Unlock()
	if routerClient == nil {
		return
	}
	// Close the router client after the lock is released.
	routerClient.Close()
}

func (c *innerClient) setServiceMode(newMode pdpb.ServiceMode) {
	c.serviceModeMu.Lock()
	defer c.serviceModeMu.Unlock()
	if newMode != pdpb.ServiceMode_PD_SVC_MODE && newMode != pdpb.ServiceMode_API_SVC_MODE {
		log.Warn("[pd] intend to switch to unknown service mode, just return")
		return
	}
	oldMode := c.serviceMode
	if oldMode != newMode {
		// GetMinTS and option updates need the advertised mode while discovery
		// prepares the new provider outside the foreground lock.
		c.Lock()
		c.serviceMode = newMode
		c.Unlock()
	}
	if c.tsoProviderLocked() != c.tsoProviderForMode(newMode) {
		maxRetryTimes := c.option.MaxRetryTimes
		if oldMode != pdpb.ServiceMode_UNKNOWN_SVC_MODE {
			// The mode polling loop owns runtime retries. Return after one attempt
			// so it can observe a newer mode before trying the same provider again.
			maxRetryTimes = 1
		}
		c.resetTSOClient(newMode, maxRetryTimes)
	}
	if oldMode == newMode {
		return
	}
	if c.ctx.Err() != nil {
		c.Lock()
		c.serviceMode = oldMode
		c.Unlock()
		return
	}
	// Stop old callbacks before changing the RM route. RM discovery follows
	// the advertised mode independently of TSO initialization.
	if rmDiscovery := c.resourceManagerDiscovery.Load(); rmDiscovery != nil {
		rmDiscovery.Close()
	}
	c.Lock()
	c.resetResourceManagerDiscoveryLocked(newMode)
	c.Unlock()
	log.Info("[pd] service mode changed", zap.String("new-mode", newMode.String()))
}

// resetTSOClient requires serviceModeMu. Discovery, setup and teardown run
// outside the foreground lock; only publication holds the write lock.
func (c *innerClient) resetTSOClient(mode pdpb.ServiceMode, maxRetryTimes int) {
	if c.ctx.Err() != nil {
		return
	}
	newTSOCli, newTSOSvcDiscovery, err := c.prepareTSOClient(mode, maxRetryTimes)
	if err != nil {
		return
	}
	if c.tsoClient != nil && newTSOSvcDiscovery != nil {
		// Membership can be learned from a secondary while its primary is
		// unreachable. Keep the active provider until the replacement serves TSO.
		ctx, cancel := context.WithTimeout(c.ctx, c.option.Timeout)
		req, _, dispatchErr := dispatchTSOAttempt(ctx, newTSOCli, nil)
		if dispatchErr != nil {
			req.TryDone(dispatchErr)
		}
		_, _, err := req.Wait()
		cancel()
		if err != nil {
			// Stop discovery retries before waiting for the candidate dispatcher.
			newTSOSvcDiscovery.Cancel()
			newTSOCli.Close()
			newTSOSvcDiscovery.Close()
			return
		}
	}
	c.Lock()
	if c.ctx.Err() != nil {
		c.Unlock()
		newTSOCli.Close()
		if newTSOSvcDiscovery != nil {
			newTSOSvcDiscovery.Close()
		}
		return
	}
	oldTSOClient, oldTSOSvcDiscovery := c.tsoClient, c.tsoSvcDiscovery
	c.tsoClient, c.tsoSvcDiscovery = newTSOCli, newTSOSvcDiscovery
	oldTSOClient.CancelForReplacement()
	c.Unlock()
	if newTSOSvcDiscovery == nil {
		log.Info("[pd] tso provider changed to pd")
	} else {
		log.Info("[pd] tso provider changed to tso server")
	}
	// Stop connection updates before closing the old discovery's connections.
	oldTSOClient.Close()
	if oldTSOSvcDiscovery != nil {
		oldTSOSvcDiscovery.Close()
	}
}

func (c *innerClient) prepareTSOClient(mode pdpb.ServiceMode, maxRetryTimes int) (*tso.Cli, sd.TSOServiceDiscovery, error) {
	if mode != pdpb.ServiceMode_PD_SVC_MODE && mode != pdpb.ServiceMode_API_SVC_MODE {
		return nil, nil, errs.ErrClientGetTSO.FastGenByArgs("unknown service mode")
	}
	// Re-create a new TSO client.
	var (
		newTSOCli          *tso.Cli
		newTSOSvcDiscovery sd.TSOServiceDiscovery
	)
	switch c.tsoProviderForMode(mode) {
	case tsoProviderPD:
		newTSOCli = tso.NewClient(c.ctx, c.option,
			c.serviceDiscovery, &tso.PDStreamBuilderFactory{})
	case tsoProviderTSOServer:
		newTSOSvcDiscovery = sd.NewTSOServiceDiscoveryWithInitRetry(
			c.ctx, c, c.serviceDiscovery,
			c.keyspaceID, c.keyspaceMeta, c.tlsCfg, c.option, maxRetryTimes)
		// At this point, the keyspace group isn't known yet. Starts from the default keyspace group,
		// and will be updated later.
		newTSOCli = tso.NewClient(c.ctx, c.option,
			newTSOSvcDiscovery, &tso.MSStreamBuilderFactory{})
		if err := newTSOSvcDiscovery.Init(); err != nil {
			log.Error("[pd] failed to initialize tso service discovery",
				zap.Strings("svr-urls", c.svrUrls),
				zap.Error(err))
			newTSOCli.Close()
			newTSOSvcDiscovery.Close()
			return nil, nil, err
		}
	}
	if newTSOSvcDiscovery != nil {
		newTSOCli.SetupWithInitializedDiscovery()
	} else {
		newTSOCli.Setup()
	}
	return newTSOCli, newTSOSvcDiscovery, nil
}

func (c *innerClient) resetResourceManagerDiscoveryLocked(mode pdpb.ServiceMode) {
	switch mode {
	case pdpb.ServiceMode_PD_SVC_MODE:
		c.resourceManagerDiscovery.Store(nil)
	case pdpb.ServiceMode_API_SVC_MODE:
		rmDiscovery := sd.NewResourceManagerDiscovery(
			c.ctx, c.serviceDiscovery.GetClusterID(), c, c.tlsCfg, c.option, c.scheduleUpdateTokenConnection)
		c.resourceManagerDiscovery.Store(rmDiscovery)
		rmDiscovery.Init()
	}
}

func (c *innerClient) getResourceManagerDiscovery() *sd.ResourceManagerDiscovery {
	c.RLock()
	defer c.RUnlock()
	return c.resourceManagerDiscovery.Load()
}

// scheduleUpdateTokenConnection asks the token dispatcher to reconnect to
// the current endpoint. It is used by the RM discovery reset path, which
// has already repointed (or cleared) the RM connection, so the active
// stream must be interrupted; the dispatcher then re-resolves the endpoint.
func (c *innerClient) scheduleUpdateTokenConnection(string) error {
	c.cancelTokenConnection()
	select {
	case c.updateTokenConnectionCh <- struct{}{}:
	default:
	}
	return nil
}

// onPDLeaderChanged is the PD service-discovery leader callback. It notifies
// the active router client first (before any resource-manager early return) and
// decides whether a token-connection update is needed after a PD leader switch:
// while the client serves token streams from the PD-provided resource
// manager the target has moved, so the in-flight stream is canceled and a
// reconnect is scheduled. When a standalone resource-manager connection is
// in use the token target is unchanged, so neither is done. The atomic pointers
// also let synchronous discovery callbacks read the published router client and
// RM route without taking the keeper lock.
func (c *innerClient) onPDLeaderChanged(string) error {
	if rc := c.getRouterClient(); rc != nil {
		rc.ScheduleUpdateConnection()
	}
	rmDiscovery := c.resourceManagerDiscovery.Load()
	if rmDiscovery != nil && rmDiscovery.GetConn() != nil {
		return nil
	}
	c.cancelTokenConnection()
	select {
	case c.updateTokenConnectionCh <- struct{}{}:
	default:
	}
	return nil
}

func (c *innerClient) onRouterMembersChanged() {
	if rc := c.getRouterClient(); rc != nil {
		rc.ScheduleUpdateConnection()
	}
}

func (c *innerClient) getRouterClient() *router.Cli {
	return c.routerClient.Load()
}

func (c *innerClient) cancelTokenConnection() {
	// Interrupt an in-flight request so the dispatcher can reconnect to the
	// current endpoint instead of waiting on the stale stream.
	c.tokenConnectionMu.Lock()
	if c.tokenConnectionCancel != nil {
		c.tokenConnectionCancel()
	}
	c.tokenConnectionMu.Unlock()
}

type tsoProvider int

const (
	tsoProviderNone tsoProvider = iota
	tsoProviderPD
	tsoProviderTSOServer
)

// tsoProviderForMode selects the target provider. UseTSOServerProxy affects
// TSO routing only, not the advertised mode used by other services.
func (c *innerClient) tsoProviderForMode(mode pdpb.ServiceMode) tsoProvider {
	if mode == pdpb.ServiceMode_API_SVC_MODE && !c.option.UseTSOServerProxy {
		return tsoProviderTSOServer
	}
	return tsoProviderPD
}

// tsoProviderLocked returns the installed provider under the keeper lock or serviceModeMu.
func (c *innerClient) tsoProviderLocked() tsoProvider {
	if c.tsoClient == nil {
		return tsoProviderNone
	}
	if c.tsoSvcDiscovery != nil {
		return tsoProviderTSOServer
	}
	return tsoProviderPD
}

func (c *innerClient) getTSOProvider() tsoProvider {
	c.RLock()
	defer c.RUnlock()
	return c.tsoProviderLocked()
}

func (c *innerClient) getTSOClient() *tso.Cli {
	c.RLock()
	defer c.RUnlock()
	return c.tsoClient
}

func (c *innerClient) close() {
	c.cancel()
	c.wg.Wait()

	c.serviceModeKeeper.close()
	c.serviceDiscovery.Close()

	if c.tokenDispatcher != nil {
		tokenErr := errors.WithStack(errs.ErrClosing)
		c.tokenDispatcher.tokenBatchController.revokePendingTokenRequest(tokenErr)
		c.tokenDispatcher.dispatcherCancel()
	}
	log.Info("[pd] close client successfully")
}

func (c *innerClient) setup() error {
	// Init the metrics.
	if c.option.InitMetrics {
		metrics.InitAndRegisterMetrics(c.option.MetricsLabels)
	}

	// Init the client base.
	if err := c.serviceDiscovery.Init(); err != nil {
		return err
	}

	// Register callbacks
	c.serviceDiscovery.AddLeaderSwitchedCallback(c.onPDLeaderChanged)

	// Create dispatchers
	c.createTokenDispatcher()

	return nil
}

// getServiceClient returns the service client according to the options.
// It returns the service client, the context built for gRPC target, and a boolean indicating whether it's a router service client.
// when can't get the client from the router service or follower, it will rollback to the leader client.
func (c *innerClient) getServiceClient(ctx context.Context, regionOp *opt.GetRegionOp, storeOp ...*opt.GetStoreOp) (sd.ServiceClient, context.Context, bool) {
	var (
		serviceClient  sd.ServiceClient
		mustLeader     bool
		isRouterClient bool
	)
	allowRouterServiceHandle := regionOp.AllowRouterServiceHandle
	if len(storeOp) > 0 {
		allowRouterServiceHandle = allowRouterServiceHandle || storeOp[0].AllowRouterServiceHandle
	}

	switch {
	case allowRouterServiceHandle:
		isRouterClient = true
		serviceClient = c.msDiscovery.GetServiceClient()
		mustLeader = false
	case regionOp.AllowFollowerHandle && c.option.GetEnableFollowerHandle():
		mustLeader = false
		serviceClient = c.serviceDiscovery.GetServiceClientByKind(sd.UniversalAPIKind)
	default:
		mustLeader = true
		isRouterClient = false
	}
	if serviceClient != nil && serviceClient.GetClientConn() != nil && serviceClient.Available() {
		return serviceClient, serviceClient.BuildGRPCTargetContext(ctx, mustLeader), isRouterClient
	}
	// Fallback to the leader client.
	isRouterClient = false
	serviceClient = c.serviceDiscovery.GetServiceClient()
	if serviceClient == nil || serviceClient.GetClientConn() == nil {
		return nil, ctx, false
	}
	return serviceClient, serviceClient.BuildGRPCTargetContext(ctx, mustLeader), isRouterClient
}

// gRPCErrorHandler is used to handle the gRPC error returned by the resource manager service.
func (c *innerClient) gRPCErrorHandler(err error) {
	if errs.IsLeaderChange(err) {
		c.serviceDiscovery.ScheduleCheckMemberChanged()
	}
}

func shouldUpdateRMURL(err error) bool {
	if err == nil {
		return false
	}
	if errs.IsLeaderChange(err) {
		return true
	}
	if s, ok := status.FromError(err); ok {
		// If the rm instance stops, we can reset the connection and
		// use pd instance url instead of it.
		if errs.IsNetworkError(s.Code()) || s.Code() == codes.Canceled {
			return true
		}
	}
	return false
}

func (c *innerClient) resourceManagerErrorHandler(err error) {
	if !shouldUpdateRMURL(err) {
		return
	}

	c.RLock()
	defer c.RUnlock()
	log.Warn("[resource-manager] resource manager error", zap.Error(err))
	if rmDiscovery := c.resourceManagerDiscovery.Load(); rmDiscovery != nil {
		rmDiscovery.ScheduleUpdateServiceURL()
	}
}

func (c *innerClient) getOrCreateGRPCConn() (*grpc.ClientConn, error) {
	cc, err := c.serviceDiscovery.GetOrCreateGRPCConn(c.serviceDiscovery.GetServingURL())
	if err != nil {
		return nil, err
	}
	return cc, err
}

func (c *innerClient) dispatchTSORequestWithRetry(ctx context.Context) tso.TSFuture {
	var (
		retryable bool
		err       error
		req       *tso.Request
	)
	for i := range dispatchRetryCount {
		// Do not delay for the first time.
		if i > 0 {
			time.Sleep(dispatchRetryDelay)
		}
		// Get the tsoClient each time, as it may be initialized or switched during the process.
		tsoClient := c.getTSOClient()
		if tsoClient == nil {
			err = errs.ErrClientGetTSO.FastGenByArgs("tso client is nil")
			continue
		}
		req, retryable, err = dispatchTSOAttempt(ctx, tsoClient, req)
		if !retryable {
			break
		}
	}
	if err != nil {
		if req == nil {
			return tso.NewRequestFastFail(err)
		}
		req.TryDone(err)
	}
	return req
}

func dispatchTSOAttempt(ctx context.Context, cli *tso.Cli, req *tso.Request) (*tso.Request, bool, error) {
	if !req.IsFrom(cli.GetRequestPool()) {
		req = cli.GetTSORequest(ctx)
	}
	retryable, err := cli.DispatchRequest(req)
	failpoint.InjectCall("afterDispatchTSORequest", ctx)
	return req, retryable, err
}

// redispatchTSORequest dispatches and waits for one fresh request. It asks the
// future to try again if the current TSO client is unavailable or replaced.
// onDispatch is called only when a dispatch is about to be attempted.
func (c *innerClient) redispatchTSORequest(ctx context.Context, onDispatch func()) (physical, logical int64, tryAgain bool, err error) {
	if err := c.ctx.Err(); err != nil {
		return 0, 0, false, errors.WithStack(err)
	}
	// Do not wait for a provider publication or shutdown here.
	if !c.TryRLock() {
		return 0, 0, true, nil
	}
	cli := c.tsoClient
	c.RUnlock()
	if cli == nil {
		return 0, 0, true, nil
	}
	failpoint.InjectCall("beforeRedispatchTSORequest", ctx)
	onDispatch()
	req, dispatchRetryable, dispatchErr := dispatchTSOAttempt(ctx, cli, nil)
	if dispatchErr != nil {
		// Dispatch did not transfer completion ownership to the dispatcher.
		req.TryDone(dispatchErr)
	}
	physical, logical, err = req.Wait()
	if err == nil {
		return physical, logical, false, nil
	}
	// The attempt can be canceled by replacing this TSO client, before or after
	// enqueueing. A cancellation from a still-active client is a terminal error.
	replaced := cli.IsClosed() && (goerrors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled)
	if closeErr := c.ctx.Err(); closeErr != nil {
		return 0, 0, false, errors.WithStack(closeErr)
	}
	return 0, 0, dispatchRetryable || replaced, err
}
