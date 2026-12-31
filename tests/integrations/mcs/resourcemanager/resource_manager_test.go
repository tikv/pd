// Copyright 2022 TiKV Project Authors.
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

package resourcemanager_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/goleak"
	"go.uber.org/zap"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/log"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/metastorage"
	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/client/resource_group/controller"
	sd "github.com/tikv/pd/client/servicediscovery"
	bs "github.com/tikv/pd/pkg/basicserver"
	"github.com/tikv/pd/pkg/mcs/resourcemanager/server"
	mcsconstant "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	srvconfig "github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
	"github.com/tikv/pd/tests/integrations/mcs/utils"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type resourceManagerClientTestSuite struct {
	suite.Suite
	ctx        context.Context
	clean      context.CancelFunc
	cluster    *tests.TestCluster
	client     pd.Client
	initGroups []*rmpb.ResourceGroup

	mode resourceManagerDeployMode

	fastUpdateServiceModeEnabled bool

	rmCleanup  func()
	tsoCleanup func()
}

type watchCountingResourceGroupProvider struct {
	pd.Client
	mu            sync.Mutex
	watchTimes    int
	firstRevision int64
}

func (p *watchCountingResourceGroupProvider) Watch(ctx context.Context, key []byte, opts ...opt.MetaStorageOption) (chan *metastorage.WatchResponse, error) {
	p.mu.Lock()
	op := opt.MetaStorageOp{}
	for _, opt := range opts {
		opt(&op)
	}
	if op.Revision > 0 {
		if p.firstRevision == 0 {
			p.firstRevision = op.Revision
		} else if op.Revision == p.firstRevision {
			p.watchTimes++
		}
	}
	p.mu.Unlock()
	return p.Client.Watch(ctx, key, opts...)
}

func (p *watchCountingResourceGroupProvider) getWatchTimes() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.watchTimes
}

func (suite *resourceManagerClientTestSuite) setupPDClient(re *require.Assertions) pd.Client {
	cli, err := pd.NewClientWithContext(suite.ctx,
		caller.TestComponent,
		suite.cluster.GetConfig().GetClientURLs(),
		pd.SecurityOption{},
	)
	re.NoError(err)
	return cli
}

func (suite *resourceManagerClientTestSuite) setupKeyspaceClient(re *require.Assertions, keyspaceID uint32) pd.Client {
	cli := utils.SetupClientWithKeyspaceID(
		suite.ctx,
		re,
		keyspaceID,
		suite.cluster.GetConfig().GetClientURLs(),
	)
	// In standalone RM mode, ensure the newly created client has already discovered
	// and connected to the RM microservice; otherwise RM RPCs may temporarily fall
	// back to PD and split state across backends.
	if suite.mode == resourceManagerStandaloneWithClientDiscovery {
		waitResourceManagerServiceURL(re, cli, true)
	}
	return cli
}

type resourceManagerDeployMode int

const (
	resourceManagerProvidedByPD resourceManagerDeployMode = iota
	resourceManagerStandaloneWithClientDiscovery
)

func TestResourceManagerClientTestSuite(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode resourceManagerDeployMode
	}{
		{name: "pd-resource-manager", mode: resourceManagerProvidedByPD},
		{name: "standalone-resource-manager-with-client-discovery", mode: resourceManagerStandaloneWithClientDiscovery},
	} {
		t.Run(tc.name, func(t *testing.T) {
			suite.Run(t, &resourceManagerClientTestSuite{mode: tc.mode})
		})
	}
}

func (suite *resourceManagerClientTestSuite) startMicroservicesForDiscovery(re *require.Assertions) {
	leader := suite.cluster.GetServer(suite.cluster.WaitLeader())
	re.NotNil(leader)
	backendEndpoints := strings.Join(suite.cluster.GetConfig().GetClientURLs(), ",")

	// Start Resource Manager microservice and wait it is serving.
	rmServer, cleanup := tests.StartSingleResourceManagerTestServer(suite.ctx, re, backendEndpoints, tempurl.Alloc())
	_ = tests.WaitForPrimaryServing(re, map[string]bs.Server{rmServer.GetAddr(): rmServer})
	suite.rmCleanup = cleanup

	// Start TSO microservice and wait it is serving.
	tsoServer, tsoCleanup := tests.StartSingleTSOTestServer(suite.ctx, re, backendEndpoints, tempurl.Alloc())
	_ = tests.WaitForPrimaryServing(re, map[string]bs.Server{tsoServer.GetAddr(): tsoServer})
	suite.tsoCleanup = tsoCleanup
}

func (suite *resourceManagerClientTestSuite) stopMicroservicesForDiscovery() {
	if suite.rmCleanup != nil {
		suite.rmCleanup()
		suite.rmCleanup = nil
	}
	if suite.tsoCleanup != nil {
		suite.tsoCleanup()
		suite.tsoCleanup = nil
	}
}

func (suite *resourceManagerClientTestSuite) SetupSuite() {
	var err error
	re := suite.Require()
	// Enable before either deployment starts so failover checks can wait for persisted snapshots.
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/resourcemanager/server/fastPersist", `return(true)`))

	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/resourcemanager/server/enableDegradedModeAndTraceLog", `return(true)`))
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck", "return(true)"))
	if suite.mode == resourceManagerStandaloneWithClientDiscovery {
		re.NoError(failpoint.Enable("github.com/tikv/pd/client/servicediscovery/fastUpdateServiceMode", `return(true)`))
		suite.fastUpdateServiceModeEnabled = true
	}

	suite.ctx, suite.clean = context.WithCancel(context.Background())

	if suite.mode == resourceManagerStandaloneWithClientDiscovery {
		suite.cluster, err = tests.NewTestClusterWithKeyspaceGroup(suite.ctx, 2, func(conf *srvconfig.Config, _ string) {
			conf.Microservice.EnableResourceManagerFallback = false
		})
	} else {
		suite.cluster, err = tests.NewTestCluster(suite.ctx, 2)
	}
	re.NoError(err)

	err = suite.cluster.RunInitialServers()
	re.NoError(err)

	leader := suite.cluster.GetServer(suite.cluster.WaitLeader())
	re.NotNil(leader)

	if suite.mode == resourceManagerStandaloneWithClientDiscovery {
		// Bootstrap the cluster so that the microservices (now or later) can work normally.
		re.NoError(leader.BootstrapCluster())
	}

	if suite.mode == resourceManagerStandaloneWithClientDiscovery {
		suite.startMicroservicesForDiscovery(re)
		suite.client = suite.setupPDClient(re)
	} else {
		suite.client = suite.setupPDClient(re)
	}
	waitLeaderServingClient(re, suite.client, leader.GetAddr())
	if suite.mode == resourceManagerStandaloneWithClientDiscovery {
		// Ensure RM service discovery has picked up the standalone endpoint before running tests.
		waitResourceManagerServiceURL(re, suite.client, true)
	}

	suite.initGroups = []*rmpb.ResourceGroup{
		{
			Name: "test1",
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{
					Settings: &rmpb.TokenLimitSettings{
						FillRate: 10000,
					},
					Tokens: 100000,
				},
			},
		},
		{
			Name: "test2",
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{
					Settings: &rmpb.TokenLimitSettings{
						FillRate:   20000,
						BurstLimit: -1,
					},
					Tokens: 100000,
				},
			},
		},
		{
			Name: "test3",
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{
					Settings: &rmpb.TokenLimitSettings{
						FillRate:   100,
						BurstLimit: 5000000,
					},
					Tokens: 5000000,
				},
			},
		},
		{
			Name: "test4",
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{
					Settings: &rmpb.TokenLimitSettings{
						FillRate:   1000,
						BurstLimit: 5000000,
					},
					Tokens: 5000000,
				},
			},
		},
	}
}

func waitLeaderServingClient(re *require.Assertions, cli pd.Client, leaderAddr string) {
	innerCli, ok := cli.(interface{ GetServiceDiscovery() sd.ServiceDiscovery })
	re.True(ok)
	re.NotNil(innerCli)
	testutil.Eventually(re, func() bool {
		innerCli.GetServiceDiscovery().ScheduleCheckMemberChanged()
		return innerCli.GetServiceDiscovery().GetServingURL() == leaderAddr
	})
}

func waitResourceManagerServiceURL(re *require.Assertions, cli pd.Client, wantNonEmpty bool) {
	innerCli, ok := cli.(interface{ GetResourceManagerServiceURL() string })
	re.True(ok)
	testutil.Eventually(re, func() bool {
		url := innerCli.GetResourceManagerServiceURL()
		if wantNonEmpty {
			return url != ""
		}
		return url == ""
	})
}

func TestSwitchModeDuringWorkload(t *testing.T) {
	for _, tc := range []struct {
		name      string
		startMode resourceManagerDeployMode
	}{
		{name: "pd-to-standalone", startMode: resourceManagerProvidedByPD},
		{name: "standalone-to-pd", startMode: resourceManagerStandaloneWithClientDiscovery},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/resourcemanager/server/enableDegradedModeAndTraceLog", `return(true)`))
			t.Cleanup(func() {
				re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/mcs/resourcemanager/server/enableDegradedModeAndTraceLog"))
			})
			re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck", "return(true)"))
			t.Cleanup(func() {
				re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck"))
			})
			// This test switches in/out of standalone mode, so always enable faster SD updates.
			re.NoError(failpoint.Enable("github.com/tikv/pd/client/servicediscovery/fastUpdateServiceMode", `return(true)`))
			t.Cleanup(func() {
				re.NoError(failpoint.Disable("github.com/tikv/pd/client/servicediscovery/fastUpdateServiceMode"))
			})

			ctx := t.Context()

			cluster, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 2)
			re.NoError(err)
			defer cluster.Destroy()

			re.NoError(cluster.RunInitialServers())
			leader := cluster.GetServer(cluster.WaitLeader())
			re.NotNil(leader)
			re.NoError(leader.BootstrapCluster())

			restartPDWithFallback := func(enableFallback bool) {
				// Restart all PD servers so that handler builders respect the updated config.
				servers := cluster.GetServers()
				for _, s := range servers {
					if s.State() == tests.Running {
						re.NoError(s.Stop())
					}
				}
				newServers := make([]*tests.TestServer, 0, len(servers))
				for name, s := range servers {
					cfg := s.GetConfig()
					cfg.Microservice.EnableResourceManagerFallback = enableFallback
					newServer, err := tests.NewTestServer(ctx, cfg, []string{mcsconstant.PDServiceName})
					re.NoError(err)
					servers[name] = newServer
					newServers = append(newServers, newServer)
				}
				re.NoError(tests.RunServersWithRetry(newServers, 3))
				leader = cluster.GetServer(cluster.WaitLeader())
				re.NotNil(leader)
			}

			startMicroservices := func() (rmCleanup func(), tsoCleanup func()) {
				backendEndpoints := leader.GetAddr()
				rmServer, cleanup := tests.StartSingleResourceManagerTestServer(ctx, re, backendEndpoints, tempurl.Alloc())
				_ = tests.WaitForPrimaryServing(re, map[string]bs.Server{rmServer.GetAddr(): rmServer})
				rmCleanup = cleanup

				tsoServer, cleanupTSO := tests.StartSingleTSOTestServer(ctx, re, backendEndpoints, tempurl.Alloc())
				_ = tests.WaitForPrimaryServing(re, map[string]bs.Server{tsoServer.GetAddr(): tsoServer})
				tsoCleanup = cleanupTSO
				return rmCleanup, tsoCleanup
			}

			var rmCleanup func()
			var tsoCleanup func()
			stopMicroservices := func() {
				if rmCleanup != nil {
					rmCleanup()
					rmCleanup = nil
				}
				if tsoCleanup != nil {
					tsoCleanup()
					tsoCleanup = nil
				}
			}
			defer stopMicroservices()

			if tc.startMode == resourceManagerStandaloneWithClientDiscovery {
				// In standalone mode, PD should redirect RM requests to the standalone service.
				restartPDWithFallback(false)
				rmCleanup, tsoCleanup = startMicroservices()
			}

			cli, err := pd.NewClientWithContext(ctx,
				caller.TestComponent,
				cluster.GetConfig().GetClientURLs(),
				pd.SecurityOption{},
			)
			re.NoError(err)
			defer cli.Close()

			waitLeaderServingClient(re, cli, leader.GetAddr())
			if tc.startMode == resourceManagerStandaloneWithClientDiscovery {
				waitResourceManagerServiceURL(re, cli, true)
			} else {
				waitResourceManagerServiceURL(re, cli, false)
			}

			group := &rmpb.ResourceGroup{
				Name: "switch_workload",
				Mode: rmpb.GroupMode_RUMode,
				RUSettings: &rmpb.GroupRequestUnitSettings{
					RU: &rmpb.TokenBucket{
						Settings: &rmpb.TokenLimitSettings{FillRate: 10000},
						Tokens:   100000,
					},
				},
			}
			resp, err := cli.AddResourceGroup(ctx, group)
			re.NoError(err)
			re.Contains(resp, "Success!")

			cfg := &controller.RequestUnitConfig{
				ReadBaseCost:     1,
				ReadCostPerByte:  1,
				WriteBaseCost:    1,
				WriteCostPerByte: 1,
				CPUMsCost:        1,
			}
			rgController, err := controller.NewResourceGroupController(
				ctx,
				1,
				cli,
				cfg,
				constants.NullKeyspaceID,
				controller.EnableSingleGroupByKeyspace(),
			)
			re.NoError(err)
			rgController.Start(ctx)
			defer func() {
				re.NoError(rgController.Stop())
			}()

			workCtx, workCancel := context.WithCancel(ctx)
			var workload sync.WaitGroup
			defer func() {
				workCancel()
				workload.Wait()
			}()

			var (
				switched            atomic.Bool
				okBefore, okAfter   int64
				errBefore, errAfter int64
			)

			workload.Go(func() {
				ticker := time.NewTicker(10 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-workCtx.Done():
						return
					case <-ticker.C:
					}
					req := controller.NewTestRequestInfo(false, 0, 0, controller.AccessUnknown)
					res := controller.NewTestResponseInfo(0, 0, true)
					_, _, _, _, err := rgController.OnRequestWait(workCtx, group.Name, req)
					if err != nil {
						if switched.Load() {
							atomic.AddInt64(&errAfter, 1)
						} else {
							atomic.AddInt64(&errBefore, 1)
						}
						continue
					}
					if switched.Load() {
						if !rgController.IsDegraded() {
							atomic.AddInt64(&okAfter, 1)
						}
					} else {
						atomic.AddInt64(&okBefore, 1)
					}
					_, _ = rgController.OnResponse(group.Name, req, res)
				}
			})

			testutil.Eventually(re, func() bool {
				return atomic.LoadInt64(&okBefore) >= 10
			}, testutil.WithTickInterval(20*time.Millisecond))

			log.Info("switching mode during workload",
				zap.Int("fromMode", int(tc.startMode)),
				zap.Int64("okBefore", atomic.LoadInt64(&okBefore)),
				zap.Int64("errBefore", atomic.LoadInt64(&errBefore)),
			)

			if tc.startMode == resourceManagerProvidedByPD {
				// Switch to standalone RM: disable fallback on PD and restart it,
				// then start microservices and wait for client discovery.
				restartPDWithFallback(false)
				rmCleanup, tsoCleanup = startMicroservices()
				waitResourceManagerServiceURL(re, cli, true)
				testutil.Eventually(re, func() bool {
					ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
					defer cancel()
					_, err := cli.ListResourceGroups(ctx)
					return err == nil
				})
			} else {
				// Switch back to PD-provided RM: stop microservices, enable fallback on PD and restart it,
				// then ensure client falls back to PD.
				stopMicroservices()
				restartPDWithFallback(true)
				testutil.Eventually(re, func() bool {
					ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
					defer cancel()
					_, err := cli.ListResourceGroups(ctx)
					return err == nil
				})
				waitResourceManagerServiceURL(re, cli, false)
			}
			waitLeaderServingClient(re, cli, leader.GetAddr())

			switched.Store(true)
			testutil.Eventually(re, func() bool {
				return atomic.LoadInt64(&okAfter) >= 10
			}, testutil.WithWaitFor(time.Minute), testutil.WithTickInterval(20*time.Millisecond))

			log.Info("switch during workload finished",
				zap.Int("startMode", int(tc.startMode)),
				zap.Int64("okBefore", atomic.LoadInt64(&okBefore)),
				zap.Int64("errBefore", atomic.LoadInt64(&errBefore)),
				zap.Int64("okAfter", atomic.LoadInt64(&okAfter)),
				zap.Int64("errAfter", atomic.LoadInt64(&errAfter)),
			)
		})
	}
}

func (suite *resourceManagerClientTestSuite) TearDownSuite() {
	re := suite.Require()
	suite.stopMicroservicesForDiscovery()
	suite.client.Close()
	suite.cluster.Destroy()
	suite.clean()
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/mcs/resourcemanager/server/fastPersist"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/mcs/resourcemanager/server/enableDegradedModeAndTraceLog"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/member/skipCampaignLeaderCheck"))
	if suite.fastUpdateServiceModeEnabled {
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/servicediscovery/fastUpdateServiceMode"))
	}
}

func (suite *resourceManagerClientTestSuite) TearDownTest() {
	re := suite.Require()
	suite.cleanupResourceGroups(re)
}

func (suite *resourceManagerClientTestSuite) TestKeyspaceResourceGroupControllerWatchCount() {
	re := suite.Require()
	ctx, cancel := context.WithCancel(suite.ctx)
	etcdClient := suite.cluster.GetLeaderServer().GetEtcdClient()
	configKey := keypath.ControllerConfigPath()

	// This test overwrites the shared controller config key, so save the
	// original value and restore it afterwards to avoid polluting other tests.
	originalConfig, err := suite.client.Get(ctx, pd.ControllerConfigPathPrefixBytes)
	re.NoError(err)
	defer func() {
		if len(originalConfig.GetKvs()) == 0 {
			_, err := etcdClient.Put(suite.ctx, configKey, "{}")
			re.NoError(err)
			return
		}
		// Use suite.ctx because the test-scoped ctx is canceled by earlier defers.
		_, err := etcdClient.Put(suite.ctx, configKey, string(originalConfig.GetKvs()[0].GetValue()))
		re.NoError(err)
	}()

	minRevision := int64(0)
	maxRevision := int64(0)
	for i := range 3 {
		res, err := etcdClient.Put(ctx, fmt.Sprintf("%s/%d", configKey, i), "{}")
		re.NoError(err)
		if i == 0 {
			minRevision = res.Header.Revision
		}
		maxRevision = res.Header.Revision
	}
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/metastorage/server/watchChannelError", fmt.Sprintf("return(%d)", maxRevision)))
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/resource_group/controller/watchStreamError", "return(true)"))
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/resource_group/controller/staleRevision", fmt.Sprintf("return(%d)", minRevision)))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/mcs/metastorage/server/watchChannelError"))
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/resource_group/controller/watchStreamError"))
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/resource_group/controller/staleRevision"))
		cancel()
	}()

	provider := &watchCountingResourceGroupProvider{Client: suite.client}
	rgController, err := controller.NewResourceGroupController(
		ctx, 1, provider, nil, 1, controller.EnableSingleGroupByKeyspace())
	re.NoError(err)
	rgController.Start(ctx)
	defer func() {
		re.NoError(rgController.Stop())
		cancel()
	}()
	re.NotEqual(controller.RUVersionV2, rgController.GetRUVersion())
	config := controller.DefaultConfig()
	config.RUVersionPolicy = &controller.RUVersionPolicy{
		Default: controller.RUVersionV1,
		Overrides: map[uint32]controller.RUVersion{
			1: controller.RUVersionV2,
		},
	}
	configBytes, err := json.Marshal(config)
	re.NoError(err)
	// trigger resource group controller to watch config changes.
	_, err = etcdClient.Put(ctx, configKey, string(configBytes))
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		return rgController.GetRUVersion() == controller.RUVersionV2
	})
	watchTimes := provider.getWatchTimes()
	re.Zero(watchTimes)
}

func (suite *resourceManagerClientTestSuite) cleanupResourceGroups(re *require.Assertions) {
	cli := suite.client
	groups, err := cli.ListResourceGroups(suite.ctx)
	re.NoError(err)
	for _, group := range groups {
		deleteResp, err := cli.DeleteResourceGroup(suite.ctx, group.GetName())
		if group.Name == server.DefaultResourceGroupName {
			re.Contains(err.Error(), "cannot delete reserved group")
			continue
		}
		if err != nil && strings.Contains(err.Error(), "resource group does not exist") {
			continue
		}
		re.NoError(err)
		re.Contains(deleteResp, "Success!")
	}
}

func (suite *resourceManagerClientTestSuite) resignAndWaitLeader(re *require.Assertions) {
	re.NoError(suite.cluster.ResignLeader())
	newLeader := suite.cluster.GetServer(suite.cluster.WaitLeader())
	re.NotNil(newLeader)
	waitLeaderServingClient(re, suite.client, newLeader.GetAddr())
}

func newResourceGroup(name string, fillRate uint64) *rmpb.ResourceGroup {
	return &rmpb.ResourceGroup{
		Name: name,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: fillRate}},
		},
	}
}

func (suite *resourceManagerClientTestSuite) createResourceGroupKeyspace(re *require.Assertions, id uint32) pd.Client {
	storage := suite.cluster.GetLeaderServer().GetServer().GetStorage()
	re.NoError(storage.RunInTxn(suite.ctx, func(txn kv.Txn) error {
		return storage.SaveKeyspaceMeta(txn, &keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id},
			Name:     fmt.Sprintf("resource_group_%d", id),
		})
	}))
	client := suite.setupKeyspaceClient(re, id)
	suite.T().Cleanup(client.Close)
	return client
}

func (suite *resourceManagerClientTestSuite) TestWatchResourceGroup() {
	re := suite.Require()
	ctx := suite.ctx
	const watchHook = "github.com/tikv/pd/client/resource_group/controller/disableWatch"
	re.NoError(failpoint.Enable(watchHook, "return(true)"))
	defer func() { re.NoError(failpoint.Disable(watchHook)) }()

	keyspaces := []struct {
		id     uint32
		client pd.Client
		group  *rmpb.ResourceGroup
		watch  *controller.ResourceGroupsController
		single *controller.ResourceGroupsController
	}{
		{id: constants.NullKeyspaceID, client: suite.client, group: newResourceGroup("watch_legacy", 10000)},
		{id: 1, client: suite.createResourceGroupKeyspace(re, 1), group: newResourceGroup("watch_keyspace_1", 11000)},
		{id: 2, client: suite.createResourceGroupKeyspace(re, 2), group: newResourceGroup("watch_keyspace_2", 12000)},
	}
	for i := range keyspaces {
		ks := &keyspaces[i]
		ks.group.RUSettings.RU.Tokens = 100000
		resp, err := ks.client.AddResourceGroup(ctx, ks.group)
		re.NoError(err)
		re.Contains(resp, "Success!")
		testutil.Eventually(re, func() bool {
			group, err := ks.client.GetResourceGroup(ctx, ks.group.Name)
			return err == nil && group.GetName() == ks.group.Name
		})

		ks.watch, err = controller.NewResourceGroupController(ctx, uint64(i+1), ks.client, nil, ks.id)
		re.NoError(err)
		ks.watch.Start(ctx)
		suite.T().Cleanup(func() { re.NoError(ks.watch.Stop()) })
		ks.single, err = controller.NewResourceGroupController(
			ctx, uint64(len(keyspaces)+i+1), ks.client, nil, ks.id, controller.EnableSingleGroupByKeyspace())
		re.NoError(err)
		ks.single.Start(ctx)
		suite.T().Cleanup(func() { re.NoError(ks.single.Stop()) })
	}

	request := tokenConsumptionPerSecond{}.makeReadRequest()
	for _, ks := range keyspaces {
		for _, other := range keyspaces {
			_, _, _, _, err := ks.watch.OnRequestWait(ctx, other.group.Name, request)
			if other.id != ks.id {
				re.Error(err)
				re.Nil(ks.watch.GetActiveResourceGroup(other.group.Name))
				continue
			}
			re.NoError(err)
			_, _, _, _, err = ks.single.OnRequestWait(ctx, ks.group.Name, request)
			re.NoError(err)
			for _, c := range []*controller.ResourceGroupsController{ks.watch, ks.single} {
				meta := c.GetActiveResourceGroup(ks.group.Name)
				re.NotNil(meta)
				re.Equal(ks.group.RUSettings.RU, meta.GetRUSettings().GetRU())
			}
		}
	}

	for _, ks := range keyspaces {
		oldRate := ks.group.RUSettings.RU.Settings.FillRate
		ks.group.RUSettings.RU.Settings.FillRate += 10000
		ks.group.RUSettings.RU.Tokens = 0
		// Start establishes the watch asynchronously. Repeat the metadata write until the active controller sees it.
		testutil.Eventually(re, func() bool {
			resp, err := ks.client.ModifyResourceGroup(ctx, ks.group)
			if err != nil || !strings.Contains(resp, "Success!") {
				return false
			}
			meta := ks.watch.GetActiveResourceGroup(ks.group.Name)
			return meta.GetRUSettings().GetRU().GetSettings().GetFillRate() == ks.group.RUSettings.RU.Settings.FillRate
		}, testutil.WithTickInterval(50*time.Millisecond))
		re.Equal(oldRate, ks.single.GetActiveResourceGroup(ks.group.Name).GetRUSettings().GetRU().GetSettings().GetFillRate())

		resp, err := ks.client.DeleteResourceGroup(ctx, ks.group.Name)
		re.NoError(err)
		re.Contains(resp, "Success!")
		testutil.Eventually(re, func() bool {
			return ks.watch.GetActiveResourceGroup(ks.group.Name) == nil
		})
		for _, other := range keyspaces {
			if other.id != ks.id {
				re.Nil(other.watch.GetActiveResourceGroup(ks.group.Name))
			}
		}
	}
}

const buffDuration = time.Millisecond * 300

type tokenConsumptionPerSecond struct {
	rruTokensAtATime float64
	wruTokensAtATime float64
	times            int
	waitDuration     time.Duration
}

func (tokenConsumptionPerSecond) makeReadRequest() *controller.TestRequestInfo {
	return controller.NewTestRequestInfo(false, 0, 0, controller.AccessUnknown)
}

func (t tokenConsumptionPerSecond) makeWriteRequest() *controller.TestRequestInfo {
	return controller.NewTestRequestInfo(true, uint64(t.wruTokensAtATime-1), 0, controller.AccessUnknown)
}

func (t tokenConsumptionPerSecond) makeReadResponse() *controller.TestResponseInfo {
	return controller.NewTestResponseInfo(
		uint64((t.rruTokensAtATime-1)/2),
		time.Duration(t.rruTokensAtATime/2)*time.Millisecond,
		false,
	)
}

func (tokenConsumptionPerSecond) makeWriteResponse() *controller.TestResponseInfo {
	return controller.NewTestResponseInfo(
		0,
		time.Duration(0),
		true,
	)
}

func (suite *resourceManagerClientTestSuite) TestResourceGroupController() {
	re := suite.Require()
	cli := suite.client

	rg := &rmpb.ResourceGroup{
		Name: "controller_test",
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate: 10000,
				},
				Tokens: 100000,
			},
		},
	}
	resp, err := cli.AddResourceGroup(suite.ctx, rg)
	re.NoError(err)
	re.Contains(resp, "Success!")
	// The standalone RM reads metadata asynchronously from the PD write path.
	testutil.Eventually(re, func() bool {
		group, err := cli.GetResourceGroup(suite.ctx, rg.Name)
		return err == nil && group != nil
	}, testutil.WithTickInterval(50*time.Millisecond))

	cfg := &controller.RequestUnitConfig{
		ReadBaseCost:     1,
		ReadCostPerByte:  1,
		WriteBaseCost:    1,
		WriteCostPerByte: 1,
		CPUMsCost:        1,
	}

	rgsController, err := controller.NewResourceGroupController(suite.ctx, 1, cli, cfg, constants.NullKeyspaceID)
	re.NoError(err)
	rgsController.Start(suite.ctx)
	defer func() {
		err = rgsController.Stop()
		re.NoError(err)
	}()

	// Exceed the local bootstrap budget to wait for a token refill before
	// measuring steady-state waits. The first background sample may otherwise
	// observe no demand and leave refilling until the timed batches exhaust it.
	warmup := controller.NewTestRequestInfo(true, rg.RUSettings.RU.Settings.FillRate, 0, controller.AccessUnknown)
	_, _, _, _, err = rgsController.OnRequestWait(suite.ctx, rg.Name, warmup)
	re.NoError(err)
	_, err = rgsController.OnResponse(rg.Name, warmup, controller.NewTestResponseInfo(0, 0, true))
	re.NoError(err)

	testCases := []struct {
		resourceGroupName string
		tcs               []tokenConsumptionPerSecond
	}{
		{
			resourceGroupName: rg.Name,
			tcs: []tokenConsumptionPerSecond{
				{rruTokensAtATime: 50, wruTokensAtATime: 20, times: 100, waitDuration: 0},
				{rruTokensAtATime: 50, wruTokensAtATime: 100, times: 100, waitDuration: 0},
				{rruTokensAtATime: 50, wruTokensAtATime: 100, times: 100, waitDuration: 0},
				{rruTokensAtATime: 20, wruTokensAtATime: 40, times: 250, waitDuration: 0},
				{rruTokensAtATime: 25, wruTokensAtATime: 50, times: 200, waitDuration: 0},
				{rruTokensAtATime: 30, wruTokensAtATime: 60, times: 165, waitDuration: 0},
				{rruTokensAtATime: 40, wruTokensAtATime: 80, times: 125, waitDuration: 0},
				{rruTokensAtATime: 50, wruTokensAtATime: 100, times: 100, waitDuration: 0},
			},
		},
	}
	tricker := time.NewTicker(time.Second)
	defer tricker.Stop()
	i := 0
	for {
		v := false
		<-tricker.C
		for _, cas := range testCases {
			if i >= len(cas.tcs) {
				continue
			}
			v = true
			sum := time.Duration(0)
			for range cas.tcs[i].times {
				rreq := cas.tcs[i].makeReadRequest()
				wreq := cas.tcs[i].makeWriteRequest()
				rres := cas.tcs[i].makeReadResponse()
				wres := cas.tcs[i].makeWriteResponse()
				_, _, waitDuration, _, err := rgsController.OnRequestWait(suite.ctx, cas.resourceGroupName, rreq)
				re.NoError(err)
				sum += waitDuration
				_, _, waitDuration, _, err = rgsController.OnRequestWait(suite.ctx, cas.resourceGroupName, wreq)
				re.NoError(err)
				sum += waitDuration
				_, err = rgsController.OnResponse(cas.resourceGroupName, rreq, rres)
				re.NoError(err)
				_, err = rgsController.OnResponse(cas.resourceGroupName, wreq, wres)
				re.NoError(err)
				time.Sleep(time.Millisecond)
			}
			log.Info("finished test case", zap.Int("index", i), zap.Duration("sum", sum), zap.Duration("waitDuration", cas.tcs[i].waitDuration))
			re.LessOrEqual(sum, buffDuration+cas.tcs[i].waitDuration)
		}
		i++
		if !v {
			break
		}
	}
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/resource_group/controller/triggerUpdate", "return(true)"))
	tcs := tokenConsumptionPerSecond{rruTokensAtATime: 1, wruTokensAtATime: 900000000, times: 1, waitDuration: 0}
	wreq := tcs.makeWriteRequest()
	_, _, _, _, err = rgsController.OnRequestWait(suite.ctx, rg.Name, wreq)
	re.Error(err)
	re.NoError(failpoint.Disable("github.com/tikv/pd/client/resource_group/controller/triggerUpdate"))

	group, err := rgsController.GetResourceGroup(rg.Name)
	re.NoError(err)
	re.Equal(rg, group)
	expectedErr := controller.NewResourceGroupNotExistErr(rg.Name)
	isDeleted := func() bool {
		gc, err := rgsController.GetResourceGroup(rg.Name)
		return err != nil && err.Error() == expectedErr.Error() && gc == nil
	}
	re.False(isDeleted())
	// Delete the resource group and make sure it is tombstone.
	resp, err = cli.DeleteResourceGroup(suite.ctx, rg.Name)
	re.NoError(err)
	re.Contains(resp, "Success!")
	// Make sure the resource group is watched by the controller and marked as tombstone.
	testutil.Eventually(re, isDeleted, testutil.WithTickInterval(50*time.Millisecond))
	// Add the resource group again.
	resp, err = cli.AddResourceGroup(suite.ctx, rg)
	re.NoError(err)
	re.Contains(resp, "Success!")
	// Make sure the resource group can be get by the controller again.
	testutil.Eventually(re, func() bool {
		gc, err := rgsController.GetResourceGroup(rg.Name)
		if err != nil {
			re.EqualError(err, expectedErr.Error())
		}
		return gc.GetName() == rg.Name
	}, testutil.WithTickInterval(50*time.Millisecond))
}

// TestSwitchBurst is used to test https://github.com/tikv/pd/issues/6209
func (suite *resourceManagerClientTestSuite) TestSwitchBurst() {
	suite.T().Skip("skip this test because it is not stable")
	re := suite.Require()
	cli := suite.client
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/resource_group/controller/acceleratedReportingPeriod", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/resource_group/controller/acceleratedReportingPeriod"))
	}()

	for _, group := range suite.initGroups {
		resp, err := cli.AddResourceGroup(suite.ctx, group)
		re.NoError(err)
		re.Contains(resp, "Success!")
	}

	cfg := &controller.RequestUnitConfig{
		ReadBaseCost:     1,
		ReadCostPerByte:  1,
		WriteBaseCost:    1,
		WriteCostPerByte: 1,
		CPUMsCost:        1,
	}
	testCases := []struct {
		resourceGroupName string
		tcs               []tokenConsumptionPerSecond
		len               int
	}{
		{
			resourceGroupName: suite.initGroups[0].Name,
			len:               8,
			tcs: []tokenConsumptionPerSecond{
				{rruTokensAtATime: 50, wruTokensAtATime: 20, times: 100, waitDuration: 0},
				{rruTokensAtATime: 50, wruTokensAtATime: 100, times: 100, waitDuration: 0},
				{rruTokensAtATime: 50, wruTokensAtATime: 100, times: 100, waitDuration: 0},
				{rruTokensAtATime: 20, wruTokensAtATime: 40, times: 250, waitDuration: 0},
				{rruTokensAtATime: 25, wruTokensAtATime: 50, times: 200, waitDuration: 0},
				{rruTokensAtATime: 30, wruTokensAtATime: 60, times: 165, waitDuration: 0},
				{rruTokensAtATime: 40, wruTokensAtATime: 80, times: 125, waitDuration: 0},
				{rruTokensAtATime: 50, wruTokensAtATime: 100, times: 100, waitDuration: 0},
			},
		},
	}
	controller, err := controller.NewResourceGroupController(suite.ctx, 1, cli, cfg, constants.NullKeyspaceID, controller.EnableSingleGroupByKeyspace())
	re.NoError(err)
	controller.Start(suite.ctx)
	resourceGroupName := suite.initGroups[1].Name
	tcs := tokenConsumptionPerSecond{rruTokensAtATime: 1, wruTokensAtATime: 2, times: 100, waitDuration: 0}
	for range tcs.times {
		rreq := tcs.makeReadRequest()
		wreq := tcs.makeWriteRequest()
		rres := tcs.makeReadResponse()
		wres := tcs.makeWriteResponse()
		_, _, _, _, err := controller.OnRequestWait(suite.ctx, resourceGroupName, rreq)
		re.NoError(err)
		_, _, _, _, err = controller.OnRequestWait(suite.ctx, resourceGroupName, wreq)
		re.NoError(err)
		_, err = controller.OnResponse(resourceGroupName, rreq, rres)
		re.NoError(err)
		_, err = controller.OnResponse(resourceGroupName, wreq, wres)
		re.NoError(err)
	}
	time.Sleep(2 * time.Second)
	_, err = cli.ModifyResourceGroup(suite.ctx, &rmpb.ResourceGroup{
		Name: "test2",
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   20000,
					BurstLimit: 20000,
				},
			},
		},
	})
	re.NoError(err)
	time.Sleep(100 * time.Millisecond)
	tricker := time.NewTicker(time.Second)
	defer tricker.Stop()
	i := 0
	for {
		v := false
		<-tricker.C
		for _, cas := range testCases {
			if i >= cas.len {
				continue
			}
			v = true
			sum := time.Duration(0)
			for range cas.tcs[i].times {
				rreq := cas.tcs[i].makeReadRequest()
				wreq := cas.tcs[i].makeWriteRequest()
				rres := cas.tcs[i].makeReadResponse()
				wres := cas.tcs[i].makeWriteResponse()
				startTime := time.Now()
				_, _, _, _, err := controller.OnRequestWait(suite.ctx, resourceGroupName, rreq)
				re.NoError(err)
				_, _, _, _, err = controller.OnRequestWait(suite.ctx, resourceGroupName, wreq)
				re.NoError(err)
				sum += time.Since(startTime)
				_, err = controller.OnResponse(resourceGroupName, rreq, rres)
				re.NoError(err)
				_, err = controller.OnResponse(resourceGroupName, wreq, wres)
				re.NoError(err)
				time.Sleep(1000 * time.Microsecond)
			}
			re.LessOrEqual(sum, buffDuration+cas.tcs[i].waitDuration)
		}
		i++
		if !v {
			break
		}
	}

	resourceGroupName2 := suite.initGroups[2].Name
	tcs = tokenConsumptionPerSecond{rruTokensAtATime: 1, wruTokensAtATime: 100000, times: 1, waitDuration: 0}
	wreq := tcs.makeWriteRequest()
	_, _, _, _, err = controller.OnRequestWait(suite.ctx, resourceGroupName2, wreq)
	re.NoError(err)

	re.NoError(failpoint.Enable("github.com/tikv/pd/client/resource_group/controller/acceleratedSpeedTrend", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/resource_group/controller/acceleratedSpeedTrend"))
	}()
	resourceGroupName3 := suite.initGroups[3].Name
	tcs = tokenConsumptionPerSecond{rruTokensAtATime: 1, wruTokensAtATime: 1000, times: 1, waitDuration: 0}
	wreq = tcs.makeWriteRequest()
	_, _, _, _, err = controller.OnRequestWait(suite.ctx, resourceGroupName3, wreq)
	re.NoError(err)
	time.Sleep(110 * time.Millisecond)
	tcs = tokenConsumptionPerSecond{rruTokensAtATime: 1, wruTokensAtATime: 10, times: 1010, waitDuration: 0}
	duration := time.Duration(0)
	for range tcs.times {
		wreq = tcs.makeWriteRequest()
		startTime := time.Now()
		_, _, _, _, err = controller.OnRequestWait(suite.ctx, resourceGroupName3, wreq)
		duration += time.Since(startTime)
		re.NoError(err)
	}
	re.Less(duration, 100*time.Millisecond)
	err = controller.Stop()
	re.NoError(err)
}

func (suite *resourceManagerClientTestSuite) TestResourcePenalty() {
	re := suite.Require()
	cli := suite.client

	groupNames := []string{"penalty_test1", "penalty_test2"}
	// Mock add 2 resource groups.
	group := &rmpb.ResourceGroup{
		Name: groupNames[0],
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate: 10000,
				},
				Tokens: 100000,
			},
		},
	}
	for _, name := range groupNames {
		group.Name = name
		resp, err := cli.AddResourceGroup(suite.ctx, group)
		re.NoError(err)
		re.Contains(resp, "Success!")
		testutil.Eventually(re, func() bool {
			actual, err := cli.GetResourceGroup(suite.ctx, name)
			return err == nil && actual != nil
		})
	}

	cfg := &controller.RequestUnitConfig{
		ReadBaseCost:     1,
		ReadCostPerByte:  1,
		WriteBaseCost:    1,
		WriteCostPerByte: 1,
		CPUMsCost:        1,
	}
	c, err := controller.NewResourceGroupController(suite.ctx, 1, cli, cfg, constants.NullKeyspaceID, controller.EnableSingleGroupByKeyspace())
	re.NoError(err)
	c.Start(suite.ctx)

	resourceGroupName := groupNames[0]
	// init
	req := controller.NewTestRequestInfo(false, 0, 2 /* store2 */, controller.AccessLocalZone)
	resp := controller.NewTestResponseInfo(0, time.Duration(30), true)
	_, penalty, _, _, err := c.OnRequestWait(suite.ctx, resourceGroupName, req)
	re.NoError(err)
	re.Zero(penalty.WriteBytes)
	re.Zero(penalty.TotalCpuTimeMs)
	_, err = c.OnResponse(resourceGroupName, req, resp)
	re.NoError(err)

	req = controller.NewTestRequestInfo(true, 60, 1 /* store1 */, controller.AccessLocalZone)
	resp = controller.NewTestResponseInfo(0, time.Duration(10), true)
	_, penalty, _, _, err = c.OnRequestWait(suite.ctx, resourceGroupName, req)
	re.NoError(err)
	re.Zero(penalty.WriteBytes)
	re.Zero(penalty.TotalCpuTimeMs)
	_, err = c.OnResponse(resourceGroupName, req, resp)
	re.NoError(err)

	// failed request, shouldn't be counted in penalty
	req = controller.NewTestRequestInfo(true, 20, 1 /* store1 */, controller.AccessLocalZone)
	resp = controller.NewTestResponseInfo(0, time.Duration(0), false)
	_, penalty, _, _, err = c.OnRequestWait(suite.ctx, resourceGroupName, req)
	re.NoError(err)
	re.Zero(penalty.WriteBytes)
	re.Zero(penalty.TotalCpuTimeMs)
	_, err = c.OnResponse(resourceGroupName, req, resp)
	re.NoError(err)

	// from same store, should be zero
	req1 := controller.NewTestRequestInfo(false, 0, 1 /* store1 */, controller.AccessLocalZone)
	resp1 := controller.NewTestResponseInfo(0, time.Duration(10), true)
	_, penalty, _, _, err = c.OnRequestWait(suite.ctx, resourceGroupName, req1)
	re.NoError(err)
	re.Zero(penalty.WriteBytes)
	_, err = c.OnResponse(resourceGroupName, req1, resp1)
	re.NoError(err)

	// from different store, should be non-zero
	req2 := controller.NewTestRequestInfo(true, 50, 2 /* store2 */, controller.AccessLocalZone)
	resp2 := controller.NewTestResponseInfo(0, time.Duration(10), true)
	_, penalty, _, _, err = c.OnRequestWait(suite.ctx, resourceGroupName, req2)
	re.NoError(err)
	re.Equal(60.0, penalty.WriteBytes)
	re.InEpsilon(10.0/1000.0/1000.0, penalty.TotalCpuTimeMs, 1e-6)
	_, err = c.OnResponse(resourceGroupName, req2, resp2)
	re.NoError(err)

	// from new store, should be zero
	req3 := controller.NewTestRequestInfo(true, 0, 3 /* store3 */, controller.AccessLocalZone)
	resp3 := controller.NewTestResponseInfo(0, time.Duration(10), true)
	_, penalty, _, _, err = c.OnRequestWait(suite.ctx, resourceGroupName, req3)
	re.NoError(err)
	re.Zero(penalty.WriteBytes)
	_, err = c.OnResponse(resourceGroupName, req3, resp3)
	re.NoError(err)

	// from different group, should be zero
	resourceGroupName = groupNames[1]
	req4 := controller.NewTestRequestInfo(true, 50, 1 /* store2 */, controller.AccessLocalZone)
	resp4 := controller.NewTestResponseInfo(0, time.Duration(10), true)
	_, penalty, _, _, err = c.OnRequestWait(suite.ctx, resourceGroupName, req4)
	re.NoError(err)
	re.Zero(penalty.WriteBytes)
	_, err = c.OnResponse(resourceGroupName, req4, resp4)
	re.NoError(err)

	err = c.Stop()
	re.NoError(err)
}

func (suite *resourceManagerClientTestSuite) TestAcquireTokenBuckets() {
	re := suite.Require()
	ctx := suite.ctx
	keyspaces := []struct {
		id          uint32
		client      pd.Client
		group       *rmpb.ResourceGroup
		consumption *rmpb.Consumption
	}{
		{id: constants.NullKeyspaceID, client: suite.client, group: newResourceGroup("token_legacy", 10000)},
		{id: 1, client: suite.createResourceGroupKeyspace(re, 1), group: newResourceGroup("token_keyspace_1", 10000)},
		{id: 2, client: suite.createResourceGroupKeyspace(re, 2), group: newResourceGroup("token_keyspace_2", 20000)},
	}
	keyspaces[2].group.RUSettings.RU.Settings.BurstLimit = -1
	req := &rmpb.TokenBucketsRequest{TargetRequestPeriodMs: 10000, ClientUniqueId: 1}
	expected := make(map[uint32]*rmpb.ResourceGroup, len(keyspaces))
	for i := range keyspaces {
		ks := &keyspaces[i]
		ks.group.RUSettings.RU.Tokens = 100000
		resp, err := ks.client.AddResourceGroup(ctx, ks.group)
		re.NoError(err)
		re.Contains(resp, "Success!")
		testutil.Eventually(re, func() bool {
			actual, err := ks.client.GetResourceGroup(ctx, ks.group.Name)
			return err == nil && actual != nil
		})
		ks.consumption = &rmpb.Consumption{RRU: float64(100 * (i + 1)), WRU: float64(50 * (i + 1))}
		bucket := &rmpb.TokenBucketRequest{
			ResourceGroupName:           ks.group.Name,
			ConsumptionSinceLastRequest: ks.consumption,
			Request: &rmpb.TokenBucketRequest_RuItems{RuItems: &rmpb.TokenBucketRequest_RequestRU{
				RequestRU: []*rmpb.RequestUnitItem{{Type: rmpb.RequestUnitType_RU, Value: 30000}},
			}},
		}
		if ks.id != constants.NullKeyspaceID {
			bucket.KeyspaceId = ks.group.GetKeyspaceId()
		}
		req.Requests = append(req.Requests, bucket)
		expected[ks.id] = ks.group
	}

	// Sending through a keyed client must preserve the keyspace of each item. An omitted item keyspace is legacy.
	keyedClient := keyspaces[1].client
	req.Requests = append(req.Requests, &rmpb.TokenBucketRequest{
		ResourceGroupName:           keyspaces[1].group.Name,
		ConsumptionSinceLastRequest: &rmpb.Consumption{RRU: 999},
	})
	buckets, err := keyedClient.AcquireTokenBuckets(ctx, req)
	re.NoError(err)
	re.Len(buckets, len(keyspaces))
	for _, bucket := range buckets {
		re.NotNil(bucket.GetKeyspaceId())
		id := bucket.GetKeyspaceId().GetValue()
		group, ok := expected[id]
		re.True(ok, "unexpected or repeated keyspace ID %d", id)
		re.Equal(group.Name, bucket.GetResourceGroupName())
		re.Len(bucket.GetGrantedRUTokens(), 1)
		granted := bucket.GetGrantedRUTokens()[0].GetGrantedTokens()
		re.Equal(30000.0, granted.GetTokens())
		if group.GetRUSettings().GetRU().GetSettings().GetBurstLimit() < 0 {
			re.Equal(int64(-1), granted.GetSettings().GetBurstLimit())
		}
		delete(expected, id)
	}
	re.Empty(expected)
	for _, ks := range keyspaces {
		testutil.Eventually(re, func() bool {
			group, err := ks.client.GetResourceGroup(ctx, ks.group.Name, pd.WithRUStats)
			return err == nil && reflect.DeepEqual(ks.consumption, group.GetRUStats())
		})
	}

	legacy := keyspaces[0].group
	actual, err := suite.client.GetResourceGroup(ctx, legacy.Name)
	re.NoError(err)
	balance := actual.GetRUSettings().GetRU().GetTokens()
	re.Less(balance, legacy.GetRUSettings().GetRU().GetTokens())
	suite.waitResourceGroupState(legacy.Name, func(state *server.GroupStates) bool {
		return state.RU != nil && state.RU.Tokens == balance && reflect.DeepEqual(keyspaces[0].consumption, state.RUConsumption)
	})
	suite.resignAndWaitLeader(re)
	actual, err = suite.client.GetResourceGroup(ctx, legacy.Name)
	re.NoError(err)
	re.Equal(legacy.GetName(), actual.GetName())
	re.Equal(legacy.GetMode(), actual.GetMode())
	re.Equal(legacy.GetRUSettings().GetRU().GetSettings().GetFillRate(), actual.GetRUSettings().GetRU().GetSettings().GetFillRate())
	re.Less(actual.GetRUSettings().GetRU().GetTokens(), legacy.GetRUSettings().GetRU().GetTokens())

	// A background item reports consumption without granting tokens, including after a PD leader change.
	leader := suite.cluster.GetLeaderServer()
	waitLeaderServingClient(re, keyedClient, leader.GetAddr())
	background := *req.Requests[0]
	background.IsBackground = true
	foreground := *req.Requests[1]
	foreground.ConsumptionSinceLastRequest = nil
	consumptionOnly := &rmpb.TokenBucketRequest{
		ResourceGroupName:           keyspaces[2].group.Name,
		KeyspaceId:                  keyspaces[2].group.GetKeyspaceId(),
		ConsumptionSinceLastRequest: keyspaces[2].consumption,
	}
	testutil.Eventually(re, func() bool {
		buckets, err = keyedClient.AcquireTokenBuckets(ctx, &rmpb.TokenBucketsRequest{
			TargetRequestPeriodMs: req.TargetRequestPeriodMs,
			ClientUniqueId:        req.ClientUniqueId,
			Requests:              []*rmpb.TokenBucketRequest{&background, &foreground, consumptionOnly},
		})
		return err == nil
	})
	re.Len(buckets, 2)
	re.Equal(foreground.GetResourceGroupName(), buckets[0].GetResourceGroupName())
	re.Equal(30000.0, buckets[0].GetGrantedRUTokens()[0].GetGrantedTokens().GetTokens())
	re.Equal(keyspaces[2].id, buckets[1].GetKeyspaceId().GetValue())
	re.Equal(keyspaces[2].group.Name, buckets[1].GetResourceGroupName())
	re.Empty(buckets[1].GetGrantedRUTokens())
	testutil.Eventually(re, func() bool {
		group, err := suite.client.GetResourceGroup(ctx, legacy.Name, pd.WithRUStats)
		return err == nil && group.GetRUStats().GetRRU() == 2*keyspaces[0].consumption.RRU
	})
	testutil.Eventually(re, func() bool {
		group, err := keyspaces[2].client.GetResourceGroup(ctx, keyspaces[2].group.Name, pd.WithRUStats)
		return err == nil && group.GetRUStats().GetRRU() == 2*keyspaces[2].consumption.RRU
	})
	for _, ks := range keyspaces {
		waitLeaderServingClient(re, ks.client, suite.cluster.GetLeaderServer().GetAddr())
		resp, err := ks.client.DeleteResourceGroup(ctx, ks.group.Name)
		re.NoError(err)
		re.Contains(resp, "Success!")
	}
}

func (suite *resourceManagerClientTestSuite) TestResourceGroupCRUD() {
	const groupName = "grpc_crud"
	const missingGroupErr = "resource group does not exist"
	re := suite.Require()
	ctx := suite.ctx
	ids := []uint32{constants.NullKeyspaceID, 1}
	defaultGroups := make([]*rmpb.ResourceGroup, 0, len(ids))
	for _, id := range ids {
		cli := suite.client
		if id != constants.NullKeyspaceID {
			cli = suite.createResourceGroupKeyspace(re, id)
		}
		group := newResourceGroup(groupName, 10000)
		resp, err := cli.AddResourceGroup(ctx, group)
		re.NoError(err)
		re.Contains(resp, "Success!")
		resp, err = cli.AddResourceGroup(ctx, group)
		re.NoError(err)
		re.Contains(resp, "Success!")
		waitGroup := func() {
			expected := *group
			expected.RUStats = &rmpb.Consumption{}
			testutil.Eventually(re, func() bool {
				actual, err := cli.GetResourceGroup(ctx, group.Name, pd.WithRUStats)
				return err == nil && reflect.DeepEqual(&expected, actual)
			}, testutil.WithTickInterval(50*time.Millisecond))
		}
		waitGroup()
		if id != constants.NullKeyspaceID {
			actual, err := suite.client.GetResourceGroup(ctx, groupName)
			re.ErrorContains(err, missingGroupErr)
			re.Nil(actual)
			groups, err := suite.client.ListResourceGroups(ctx)
			re.NoError(err)
			re.Len(groups, 1)
			re.Equal(server.DefaultResourceGroupName, groups[0].Name)
			_, err = suite.client.DeleteResourceGroup(ctx, groupName)
			re.ErrorContains(err, missingGroupErr)
		}

		group.RUSettings.RU.Settings.FillRate = 20000
		resp, err = cli.ModifyResourceGroup(ctx, group)
		re.NoError(err)
		re.Contains(resp, "Success!")
		waitGroup()
		groups, err := cli.ListResourceGroups(ctx, pd.WithRUStats)
		re.NoError(err)
		re.Len(groups, 2)
		re.Equal(server.DefaultResourceGroupName, groups[0].Name)
		re.NotNil(groups[0].GetKeyspaceId())
		re.Equal(id, groups[0].GetKeyspaceId().GetValue())
		expected := *group
		expected.RUStats = &rmpb.Consumption{}
		re.Equal(&expected, groups[1])

		_, err = cli.DeleteResourceGroup(ctx, server.DefaultResourceGroupName)
		re.ErrorContains(err, "cannot delete reserved group")
		resp, err = cli.DeleteResourceGroup(ctx, groupName)
		re.NoError(err)
		re.Contains(resp, "Success!")
		testutil.Eventually(re, func() bool {
			actual, err := cli.GetResourceGroup(ctx, groupName)
			return actual == nil && err != nil && strings.Contains(err.Error(), missingGroupErr)
		}, testutil.WithTickInterval(50*time.Millisecond))
		defaultGroup, err := cli.GetResourceGroup(ctx, server.DefaultResourceGroupName)
		re.NoError(err)
		defaultGroups = append(defaultGroups, defaultGroup)
	}

	// The deleted groups must stay absent when PD and the resource manager reload metadata.
	if suite.mode == resourceManagerStandaloneWithClientDiscovery {
		suite.stopMicroservicesForDiscovery()
	}
	re.NoError(suite.cluster.StopAll())
	suite.client.Close()
	servers := suite.cluster.GetServers()
	serverList := make([]*tests.TestServer, 0, len(servers))
	for _, s := range servers {
		serverList = append(serverList, s)
	}
	re.NoError(tests.RunServers(serverList))
	leader := suite.cluster.GetServer(suite.cluster.WaitLeader())
	re.NotNil(leader)
	if suite.mode == resourceManagerStandaloneWithClientDiscovery {
		suite.startMicroservicesForDiscovery(re)
	}
	suite.client = suite.setupPDClient(re)
	waitLeaderServingClient(re, suite.client, leader.GetAddr())
	if suite.mode == resourceManagerStandaloneWithClientDiscovery {
		waitResourceManagerServiceURL(re, suite.client, true)
	}
	keyed := suite.setupKeyspaceClient(re, 1)
	defer keyed.Close()
	for i, client := range []pd.Client{suite.client, keyed} {
		groups, err := client.ListResourceGroups(suite.ctx)
		re.NoError(err)
		re.Len(groups, 1)
		re.Equal(defaultGroups[i], groups[0])
	}
}

func (suite *resourceManagerClientTestSuite) TestHTTPResourceGroupCRUDViaFollower() {
	re := suite.Require()
	follower := suite.cluster.GetServer(suite.cluster.GetFollower()).GetAddr()
	group := newResourceGroup("http_crud", 10000)
	body, code := sendRequest(re, follower, http.MethodPost, "/config/group", nil, group)
	re.Equal(http.StatusOK, code, string(body))
	re.Equal("Success!", string(body))
	body, code = sendRequest(re, follower, http.MethodPost, "/config/group", nil, group)
	re.Equal(http.StatusOK, code, string(body))
	re.Equal("Success!", string(body))

	group.RUSettings.RU.Settings.FillRate = 30000
	group.RUSettings.RU.Settings.BurstLimit = -1
	group.RunawaySettings = &rmpb.RunawaySettings{
		Rule:   &rmpb.RunawayRule{ExecElapsedTimeMs: 1000},
		Action: rmpb.RunawayAction_Kill,
		Watch:  &rmpb.RunawayWatch{Type: rmpb.RunawayWatchType_Similar, LastingDurationMs: 100000},
	}
	group.BackgroundSettings = &rmpb.BackgroundSettings{JobTypes: []string{"br", "lightning"}}
	body, code = sendRequest(re, follower, http.MethodPut, "/config/group", nil, group)
	re.Equal(http.StatusOK, code, string(body))
	re.Equal("Success!", string(body))

	path := "/config/group/" + group.Name
	body, code = sendRequest(re, follower, http.MethodGet, path, nil, nil)
	re.Equal(http.StatusOK, code, string(body))
	re.JSONEq(`{
		"name": "http_crud",
		"mode": 1,
		"r_u_settings": {"r_u": {"settings": {"fill_rate": 30000, "burst_limit": -1}, "state": {"initialized": false}}},
		"priority": 0,
		"runaway_settings": {"rule": {"exec_elapsed_time_ms": 1000}, "action": 3, "watch": {"lasting_duration_ms": 100000, "type": 2}},
		"background_settings": {"job_types": ["br", "lightning"]}
	}`, string(body))

	body, code = sendRequest(re, follower, http.MethodDelete, "/config/group/"+server.DefaultResourceGroupName, nil, nil)
	re.Equal(http.StatusInternalServerError, code, string(body))
	re.Contains(string(body), "cannot delete reserved group")
	body, code = sendRequest(re, follower, http.MethodDelete, path, nil, nil)
	re.Equal(http.StatusOK, code, string(body))
	re.Equal("Success!", string(body))
	body, code = sendRequest(re, follower, http.MethodGet, "/config/groups", nil, nil)
	re.Equal(http.StatusOK, code, string(body))
	var groups []*server.ResourceGroup
	re.NoError(json.Unmarshal(body, &groups))
	re.Len(groups, 1)
	re.Equal(server.DefaultResourceGroupName, groups[0].Name)
}

func (suite *resourceManagerClientTestSuite) TestResourceGroupRUConsumption() {
	re := suite.Require()
	cli := suite.client
	group := &rmpb.ResourceGroup{
		Name: "test_ru_consumption",
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{
				FillRate:   10000,
				BurstLimit: 10000,
				MaxTokens:  20000.0,
			}},
		},
	}
	waitForResourceGroup := func(
		cli pd.Client,
		check func(*rmpb.ResourceGroup) bool,
		opts ...pd.GetResourceGroupOption,
	) (*rmpb.ResourceGroup, error) {
		var (
			actual *rmpb.ResourceGroup
			getErr error
		)
		testutil.Eventually(re, func() bool {
			actual, getErr = cli.GetResourceGroup(suite.ctx, group.Name, opts...)
			return getErr == nil && actual != nil && check(actual)
		}, testutil.WithTickInterval(50*time.Millisecond))
		return actual, getErr
	}

	_, err := cli.AddResourceGroup(suite.ctx, group)
	re.NoError(err)

	g, err := waitForResourceGroup(cli, func(actual *rmpb.ResourceGroup) bool {
		return reflect.DeepEqual(group, actual)
	})
	re.NoError(err)
	re.Equal(group, g)

	// Test Resource Group Stats
	testConsumption := &rmpb.Consumption{
		RRU:               200.0,
		WRU:               100.0,
		ReadBytes:         1024,
		WriteBytes:        512,
		TotalCpuTimeMs:    50.0,
		SqlLayerCpuTimeMs: 40.0,
		KvReadRpcCount:    5,
		KvWriteRpcCount:   6,
		TikvRUV2:          1.5,
		TidbRUV2:          2.5,
		TiflashRUV2:       3.5,
	}
	_, err = cli.AcquireTokenBuckets(suite.ctx, &rmpb.TokenBucketsRequest{
		Requests: []*rmpb.TokenBucketRequest{
			{
				ResourceGroupName:           group.Name,
				ConsumptionSinceLastRequest: testConsumption,
			},
		},
		TargetRequestPeriodMs: 1000,
		ClientUniqueId:        1,
	})
	re.NoError(err)
	g, err = waitForResourceGroup(cli, func(actual *rmpb.ResourceGroup) bool {
		return reflect.DeepEqual(actual.RUStats, testConsumption)
	}, pd.WithRUStats)
	re.NoError(err)
	re.Equal(g.RUStats, testConsumption)

	// update resource group, ru stats not change
	g.RUSettings.RU.Settings.FillRate = 12345
	_, err = cli.ModifyResourceGroup(suite.ctx, g)
	re.NoError(err)
	g1, err := waitForResourceGroup(cli, func(actual *rmpb.ResourceGroup) bool {
		return reflect.DeepEqual(g, actual)
	}, pd.WithRUStats)
	re.NoError(err)
	re.Equal(g1, g)

	// test leader change
	suite.waitResourceGroupState(group.Name, func(state *server.GroupStates) bool {
		return reflect.DeepEqual(state.RUConsumption, testConsumption)
	})
	re.NoError(suite.cluster.GetLeaderServer().ResignLeader())
	suite.cluster.WaitLeader()
	// re-connect client as
	cli.Close()
	suite.client = suite.setupPDClient(re)
	cli = suite.client
	// check ru stats not loss after restart
	g, err = waitForResourceGroup(cli, func(actual *rmpb.ResourceGroup) bool {
		return reflect.DeepEqual(actual.RUStats, testConsumption)
	}, pd.WithRUStats)
	re.NoError(err)
	re.Equal(g.RUStats, testConsumption)
}

func (suite *resourceManagerClientTestSuite) TestResourceManagerClientFailover() {
	re := suite.Require()
	cli := suite.client

	group := &rmpb.ResourceGroup{
		Name: "failover_test",
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{}},
		},
	}
	addResp, err := cli.AddResourceGroup(suite.ctx, group)
	re.NoError(err)
	re.Contains(addResp, "Success!")
	var getResp *rmpb.ResourceGroup
	testutil.Eventually(re, func() bool {
		getResp, err = cli.GetResourceGroup(suite.ctx, group.GetName())
		return err == nil && getResp != nil && reflect.DeepEqual(*group, *getResp)
	}, testutil.WithTickInterval(50*time.Millisecond))
	re.NoError(err)
	re.NotNil(getResp)
	re.Equal(*group, *getResp)

	// Change the leader after each time we modify the resource group.
	for i := range 4 {
		group.RUSettings.RU.Settings.FillRate += uint64(i)
		modifyResp, err := cli.ModifyResourceGroup(suite.ctx, group)
		re.NoError(err)
		re.Contains(modifyResp, "Success!")
		suite.resignAndWaitLeader(re)
		testutil.Eventually(re, func() bool {
			getResp, err = cli.GetResourceGroup(suite.ctx, group.GetName())
			return err == nil && getResp != nil &&
				group.GetRUSettings().GetRU().GetSettings().GetFillRate() ==
					getResp.GetRUSettings().GetRU().GetSettings().GetFillRate()
		}, testutil.WithTickInterval(50*time.Millisecond))
		re.NoError(err)
		re.NotNil(getResp)
		re.Equal(group.RUSettings.RU.Settings.FillRate, getResp.RUSettings.RU.Settings.FillRate)
	}
}

func (suite *resourceManagerClientTestSuite) TestResourceManagerClientDegradedMode() {
	re := suite.Require()
	cli := suite.client

	groupName := "mode_test"
	group := &rmpb.ResourceGroup{
		Name: groupName,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   10,
					BurstLimit: 10,
				},
				Tokens: 10,
			},
		},
	}
	addResp, err := cli.AddResourceGroup(suite.ctx, group)
	re.NoError(err)
	re.Contains(addResp, "Success!")

	cfg := &controller.RequestUnitConfig{
		ReadBaseCost:     1,
		ReadCostPerByte:  1,
		WriteBaseCost:    1,
		WriteCostPerByte: 1,
		CPUMsCost:        1,
	}
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/resourcemanager/server/acquireFailed", `return(true)`))
	re.NoError(failpoint.Enable("github.com/tikv/pd/client/resource_group/controller/degradedModeRU", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/mcs/resourcemanager/server/acquireFailed"))
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/resource_group/controller/degradedModeRU"))
	}()
	degraded := make(chan struct{})
	notifyDegraded := sync.OnceFunc(func() { close(degraded) })
	const degradedHook = "github.com/tikv/pd/client/resource_group/controller/degradedModeApplied"
	re.NoError(failpoint.EnableCall(degradedHook, func(name string) {
		if name == groupName {
			notifyDegraded()
		}
	}))
	defer func() { re.NoError(failpoint.Disable(degradedHook)) }()
	controller, err := controller.NewResourceGroupController(suite.ctx, 1, cli, cfg, constants.NullKeyspaceID)
	re.NoError(err)
	controller.Start(suite.ctx)
	defer func() { re.NoError(controller.Stop()) }()
	tc := tokenConsumptionPerSecond{
		rruTokensAtATime: 0,
		wruTokensAtATime: 10000,
	}
	tc2 := tokenConsumptionPerSecond{
		rruTokensAtATime: 0,
		wruTokensAtATime: 2,
	}
	_, _, _, _, err = controller.OnRequestWait(suite.ctx, groupName, tc.makeWriteRequest())
	re.NoError(err)
	select {
	case <-degraded:
	case <-time.After(2 * time.Second):
		suite.T().Fatal("resource group did not apply degraded mode")
	}
	beginTime := time.Now()
	// This is used to make sure resource group in lowRU.
	for range 100 {
		_, _, _, _, err = controller.OnRequestWait(suite.ctx, groupName, tc2.makeWriteRequest())
		re.NoError(err)
	}
	for range 100 {
		_, _, _, _, err = controller.OnRequestWait(suite.ctx, groupName, tc.makeWriteRequest())
		re.NoError(err)
	}
	endTime := time.Now()
	re.True(endTime.Before(beginTime.Add(time.Second)))
}

func (suite *resourceManagerClientTestSuite) TestLoadRequestUnitConfig() {
	re := suite.Require()
	cli := suite.client
	// Test load from resource manager.
	ctr, err := controller.NewResourceGroupController(suite.ctx, 1, cli, nil, constants.NullKeyspaceID)
	re.NoError(err)
	config := ctr.GetConfig()
	re.NotNil(config)
	expectedConfig := controller.DefaultRUConfig()
	re.Equal(expectedConfig.ReadBaseCost, config.ReadBaseCost)
	re.Equal(expectedConfig.ReadBytesCost, config.ReadBytesCost)
	re.Equal(expectedConfig.WriteBaseCost, config.WriteBaseCost)
	re.Equal(expectedConfig.WriteBytesCost, config.WriteBytesCost)
	re.Equal(expectedConfig.CPUMsCost, config.CPUMsCost)
	// Test init from given config.
	ruConfig := &controller.RequestUnitConfig{
		ReadBaseCost:     1,
		ReadCostPerByte:  2,
		WriteBaseCost:    3,
		WriteCostPerByte: 4,
		CPUMsCost:        5,
	}
	ctr, err = controller.NewResourceGroupController(suite.ctx, 1, cli, ruConfig, constants.NullKeyspaceID)
	re.NoError(err)
	config = ctr.GetConfig()
	re.NotNil(config)
	controllerConfig := controller.DefaultConfig()
	controllerConfig.RequestUnit = *ruConfig
	expectedConfig = controller.GenerateRUConfig(controllerConfig)
	re.Equal(expectedConfig.ReadBaseCost, config.ReadBaseCost)
	re.Equal(expectedConfig.ReadBytesCost, config.ReadBytesCost)
	re.Equal(expectedConfig.WriteBaseCost, config.WriteBaseCost)
	re.Equal(expectedConfig.WriteBytesCost, config.WriteBytesCost)
	re.Equal(expectedConfig.CPUMsCost, config.CPUMsCost)
	// refer github.com/tikv/pd/pkg/mcs/resourcemanager/server/enableDegradedMode, check with 1s.
	re.Equal(time.Second, config.DegradedModeWaitDuration)
}

func (suite *resourceManagerClientTestSuite) TestRemoveStaleResourceGroup() {
	re := suite.Require()
	cli := suite.client

	// Mock add resource group.
	group := &rmpb.ResourceGroup{
		Name: "stale_test",
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{}},
		},
	}
	resp, err := cli.AddResourceGroup(suite.ctx, group)
	re.NoError(err)
	re.Contains(resp, "Success!")
	group2 := *group
	group2.Name = "tombstone_test"
	resp, err = cli.AddResourceGroup(suite.ctx, &group2)
	re.NoError(err)
	re.Contains(resp, "Success!")

	re.NoError(failpoint.Enable("github.com/tikv/pd/client/resource_group/controller/fastCleanup", `return(true)`))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/client/resource_group/controller/fastCleanup"))
	}()
	controller, err := controller.NewResourceGroupController(suite.ctx, 1, cli, nil, constants.NullKeyspaceID)
	re.NoError(err)
	controller.Start(suite.ctx)

	testConfig := struct {
		tcs   tokenConsumptionPerSecond
		times int
	}{
		tcs: tokenConsumptionPerSecond{
			rruTokensAtATime: 100,
		},
		times: 100,
	}
	// Mock client binds one resource group and then closed
	rreq := testConfig.tcs.makeReadRequest()
	rres := testConfig.tcs.makeReadResponse()
	for range testConfig.times {
		_, _, _, _, err = controller.OnRequestWait(suite.ctx, group.Name, rreq)
		re.NoError(err)
		_, err = controller.OnResponse(group.Name, rreq, rres)
		re.NoError(err)
		time.Sleep(100 * time.Microsecond)
	}
	testutil.Eventually(re, func() bool {
		meta := controller.GetActiveResourceGroup(group.Name)
		return meta == nil
	}, testutil.WithTickInterval(50*time.Millisecond))

	// Mock server deleted the resource group
	resp, err = cli.DeleteResourceGroup(suite.ctx, group2.Name)
	re.NoError(err)
	re.Contains(resp, "Success!")
	testutil.Eventually(re, func() bool {
		meta := controller.GetActiveResourceGroup(group2.Name)
		return meta == nil
	}, testutil.WithTickInterval(50*time.Millisecond))

	err = controller.Stop()
	re.NoError(err)
}

func (suite *resourceManagerClientTestSuite) TestCheckBackgroundJobs() {
	re := suite.Require()
	cli := suite.client

	enableBackgroundGroup := func(enable bool) string {
		if enable {
			return "background_enable"
		}
		return "background_unable"
	}
	// Mock add resource group.
	group := &rmpb.ResourceGroup{
		Name: enableBackgroundGroup(false),
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{}},
		},
	}
	resp, err := cli.AddResourceGroup(suite.ctx, group)
	re.NoError(err)
	re.Contains(resp, "Success!")
	group.Name = enableBackgroundGroup(true)
	group.BackgroundSettings = &rmpb.BackgroundSettings{JobTypes: []string{"br", "lightning"}}
	resp, err = cli.AddResourceGroup(suite.ctx, group)
	re.NoError(err)
	re.Contains(resp, "Success!")

	c, err := controller.NewResourceGroupController(suite.ctx, 1, cli, nil, constants.NullKeyspaceID)
	re.NoError(err)
	c.Start(suite.ctx)
	defer func() {
		re.NoError(c.Stop())
	}()

	resourceGroupName := enableBackgroundGroup(false)
	re.False(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_default"))
	// test fallback for nil.
	re.False(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_lightning"))
	re.False(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_ddl"))
	re.False(c.IsBackgroundRequest(suite.ctx, resourceGroupName, ""))
	re.False(c.IsBackgroundRequest(suite.ctx, "none", "none"))

	resourceGroupName = enableBackgroundGroup(true)
	re.True(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_br"))
	re.True(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_lightning"))
	// test fallback for nil.
	re.False(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_ddl"))

	// modify `Default` to check fallback.
	defaultGroup := &rmpb.ResourceGroup{
		Name: server.DefaultResourceGroupName,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{}},
		},
		BackgroundSettings: &rmpb.BackgroundSettings{JobTypes: []string{"lightning", "ddl"}},
	}
	// Start establishes the watch asynchronously, so retry the update until it is observed.
	testutil.Eventually(re, func() bool {
		resp, err := cli.ModifyResourceGroup(suite.ctx, defaultGroup)
		if err != nil || !strings.Contains(resp, "Success!") {
			return false
		}
		meta := c.GetActiveResourceGroup(server.DefaultResourceGroupName)
		if meta != nil && meta.BackgroundSettings != nil {
			return len(meta.BackgroundSettings.JobTypes) == 2
		}
		return false
	}, testutil.WithTickInterval(50*time.Millisecond))

	resourceGroupName = enableBackgroundGroup(false)
	re.False(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_default"))
	// test fallback for `"lightning", "ddl"`.
	re.True(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_lightning"))
	re.True(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_ddl"))
	re.False(c.IsBackgroundRequest(suite.ctx, resourceGroupName, ""))

	resourceGroupName = enableBackgroundGroup(true)
	re.True(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_br"))
	re.True(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_lightning"))
	// test fallback for `"lightning", "ddl"`.
	re.False(c.IsBackgroundRequest(suite.ctx, resourceGroupName, "internal_ddl"))
}

func (suite *resourceManagerClientTestSuite) TestResourceGroupControllerConfigChanged() {
	re := suite.Require()
	cli := suite.client
	// Mock add resource group.
	group := &rmpb.ResourceGroup{
		Name: "config_change_test",
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{}},
		},
	}
	resp, err := cli.AddResourceGroup(suite.ctx, group)
	re.NoError(err)
	re.Contains(resp, "Success!")

	c1, err := controller.NewResourceGroupController(suite.ctx, 1, cli, nil, constants.NullKeyspaceID)
	re.NoError(err)
	c1.Start(suite.ctx)
	// with client option
	c2, err := controller.NewResourceGroupController(suite.ctx, 2, cli, nil, constants.NullKeyspaceID, controller.WithMaxWaitDuration(time.Hour))
	re.NoError(err)
	c2.Start(suite.ctx)
	defer func() {
		err := c2.Stop()
		re.NoError(err)
	}()
	// helper function for sending HTTP requests and checking responses
	sendRequest := func(method, url string, body io.Reader) []byte {
		req, err := http.NewRequest(method, url, body)
		re.NoError(err)
		resp, err := http.DefaultClient.Do(req)
		re.NoError(err)
		defer resp.Body.Close()
		bytes, err := io.ReadAll(resp.Body)
		re.NoError(err)
		if resp.StatusCode != http.StatusOK {
			re.Fail(string(bytes))
		}
		return bytes
	}

	getAddr := func() string {
		server := suite.cluster.GetLeaderServer()
		if rand.IntN(100)%2 == 1 {
			server = suite.cluster.GetServer(suite.cluster.GetFollower())
		}
		return server.GetAddr()
	}

	configURL := "/resource-manager/api/v1/config/controller"
	waitDuration := 10 * time.Second
	tokenRPCMaxDelay := 2 * time.Second
	readBaseCost := 1.5
	defaultCfg := controller.DefaultConfig()
	expectCfg := server.ControllerConfig{
		// failpoint enableDegradedModeAndTraceLog will set it be 1s and enable trace log.
		DegradedModeWaitDuration: typeutil.NewDuration(time.Second),
		EnableControllerTraceLog: true,
		LTBMaxWaitDuration:       typeutil.Duration(defaultCfg.LTBMaxWaitDuration),
		LTBTokenRPCMaxDelay:      typeutil.Duration(defaultCfg.LTBTokenRPCMaxDelay),
		RequestUnit:              server.RequestUnitConfig(defaultCfg.RequestUnit),
	}
	defer func() {
		sendRequest("POST", getAddr()+configURL, strings.NewReader(fmt.Sprintf(`{"degraded-mode-wait-duration": "%v"}`, time.Second)))
	}()
	// Ensure both controllers have established their background config watches before mutating testCases.
	probeWait := 998 * time.Millisecond
	testutil.Eventually(re, func() bool {
		if c1.GetConfig().DegradedModeWaitDuration == probeWait && c2.GetConfig().DegradedModeWaitDuration == probeWait {
			return true
		}
		if probeWait == 999*time.Millisecond {
			probeWait = 998 * time.Millisecond
		} else {
			probeWait = 999 * time.Millisecond
		}
		sendRequest("POST", getAddr()+configURL, strings.NewReader(fmt.Sprintf(`{"degraded-mode-wait-duration": "%v"}`, probeWait)))
		return c1.GetConfig().DegradedModeWaitDuration == probeWait && c2.GetConfig().DegradedModeWaitDuration == probeWait
	})
	sendRequest("POST", getAddr()+configURL, strings.NewReader(fmt.Sprintf(`{"degraded-mode-wait-duration": "%v"}`, time.Second)))
	testutil.Eventually(re, func() bool {
		return c1.GetConfig().DegradedModeWaitDuration == time.Second && c2.GetConfig().DegradedModeWaitDuration == time.Second
	})
	expectRUCfg := controller.GenerateRUConfig(defaultCfg)
	expectRUCfg.DegradedModeWaitDuration = time.Second
	// initial config verification
	respString := sendRequest("GET", getAddr()+configURL, nil)
	expectStr, err := json.Marshal(expectCfg)
	re.NoError(err)
	re.JSONEq(string(respString), string(expectStr))
	re.Equal(expectRUCfg, c1.GetConfig())

	testCases := []struct {
		configJSON string
		value      any
		expected   func(ruConfig *controller.RUConfig)
	}{
		{
			configJSON: fmt.Sprintf(`{"degraded-mode-wait-duration": "%v"}`, waitDuration),
			value:      waitDuration,
			expected:   func(ruConfig *controller.RUConfig) { ruConfig.DegradedModeWaitDuration = waitDuration },
		},
		{
			configJSON: fmt.Sprintf(`{"ltb-token-rpc-max-delay": "%v"}`, tokenRPCMaxDelay),
			value:      waitDuration,
			expected: func(ruConfig *controller.RUConfig) {
				ruConfig.WaitRetryTimes = int(tokenRPCMaxDelay / ruConfig.WaitRetryInterval)
			},
		},
		{
			configJSON: fmt.Sprintf(`{"ltb-max-wait-duration": "%v"}`, waitDuration),
			value:      waitDuration,
			expected:   func(ruConfig *controller.RUConfig) { ruConfig.LTBMaxWaitDuration = waitDuration },
		},
		{
			configJSON: fmt.Sprintf(`{"read-base-cost": %v}`, readBaseCost),
			value:      readBaseCost,
			expected:   func(ruConfig *controller.RUConfig) { ruConfig.ReadBaseCost = controller.RequestUnit(readBaseCost) },
		},
		{
			configJSON: fmt.Sprintf(`{"write-base-cost": %v}`, readBaseCost*2),
			value:      readBaseCost * 2,
			expected:   func(ruConfig *controller.RUConfig) { ruConfig.WriteBaseCost = controller.RequestUnit(readBaseCost * 2) },
		},
		{
			// reset the degraded-mode-wait-duration to default in test.
			configJSON: fmt.Sprintf(`{"degraded-mode-wait-duration": "%v"}`, time.Second),
			value:      time.Second,
			expected:   func(ruConfig *controller.RUConfig) { ruConfig.DegradedModeWaitDuration = time.Second },
		},
	}
	// change properties one by one and verify each time
	for _, t := range testCases {
		sendRequest("POST", getAddr()+configURL, strings.NewReader(t.configJSON))
		t.expected(expectRUCfg)
		testutil.Eventually(re, func() bool {
			expectRUCfg2 := *expectRUCfg
			expectRUCfg2.LTBMaxWaitDuration = time.Hour
			return reflect.DeepEqual(expectRUCfg, c1.GetConfig()) && reflect.DeepEqual(&expectRUCfg2, c2.GetConfig())
		})
		re.Equal(expectRUCfg, c1.GetConfig())

		expectRUCfg2 := *expectRUCfg
		// always apply the client option
		expectRUCfg2.LTBMaxWaitDuration = time.Hour
		re.Equal(&expectRUCfg2, c2.GetConfig())
	}
	// restart c1
	err = c1.Stop()
	re.NoError(err)
	c1, err = controller.NewResourceGroupController(suite.ctx, 1, cli, nil, constants.NullKeyspaceID)
	re.NoError(err)
	re.Equal(expectRUCfg, c1.GetConfig())
}

func (suite *resourceManagerClientTestSuite) TestCSEGroupGetAndAcquireTokenBuckets() {
	re := suite.Require()
	client := suite.setupKeyspaceClient(re, 100)
	defer client.Close()

	storage := suite.cluster.GetLeaderServer().GetServer().GetStorage()
	re.NoError(storage.RunInTxn(suite.ctx, func(txn kv.Txn) error {
		return storage.SaveKeyspaceMeta(txn, &keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 100},
			Name:     "cse-keyspace",
		})
	}))
	legacy := &rmpb.ResourceGroup{
		Name: "100",
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 300}},
		},
	}
	_, err := suite.client.AddResourceGroup(suite.ctx, legacy)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		_, err := suite.client.GetResourceGroup(suite.ctx, legacy.GetName())
		return err == nil
	}, testutil.WithTickInterval(50*time.Millisecond))

	group, err := client.GetResourceGroup(suite.ctx, "100")
	re.NoError(err)
	re.Equal("100", group.GetName())
	re.Equal(uint32(100), group.GetKeyspaceId().GetValue())
	re.Equal(uint64(300), group.GetRUSettings().GetRU().GetSettings().GetFillRate())

	// The same request name must work immediately, without waiting for the watcher.
	buckets, err := client.AcquireTokenBuckets(suite.ctx, &rmpb.TokenBucketsRequest{
		ClientUniqueId:        1,
		TargetRequestPeriodMs: 1000,
		Requests: []*rmpb.TokenBucketRequest{{
			KeyspaceId:                  group.GetKeyspaceId(),
			ResourceGroupName:           group.GetName(),
			ConsumptionSinceLastRequest: &rmpb.Consumption{RRU: 5},
			Request: &rmpb.TokenBucketRequest_RuItems{RuItems: &rmpb.TokenBucketRequest_RequestRU{
				RequestRU: []*rmpb.RequestUnitItem{{Type: rmpb.RequestUnitType_RU, Value: 10}},
			}},
		}},
	})
	re.NoError(err)
	re.Len(buckets, 1)
	re.Equal("100", buckets[0].GetResourceGroupName())
	re.Len(buckets[0].GetGrantedRUTokens(), 1)
	re.Positive(buckets[0].GetGrantedRUTokens()[0].GetGrantedTokens().GetTokens())

	testutil.Eventually(re, func() bool {
		group, err := client.GetResourceGroup(suite.ctx, server.DefaultResourceGroupName, pd.WithRUStats)
		return err == nil && group.GetRUStats().GetRRU() == 5
	}, testutil.WithTickInterval(50*time.Millisecond))
}

func (suite *resourceManagerClientTestSuite) TestCannotModifyKeyspaceOfResourceGroup() {
	re := suite.Require()
	ctx := suite.ctx
	storage := suite.cluster.GetLeaderServer().GetServer().GetStorage()

	// Create two keyspaces
	keyspaceA := uint32(10)
	keyspaceB := uint32(11)
	err := storage.RunInTxn(ctx, func(txn kv.Txn) error {
		return storage.SaveKeyspaceMeta(txn, &keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: keyspaceA},
			Name:     "ks_A",
		})
	})
	re.NoError(err)
	err = storage.RunInTxn(ctx, func(txn kv.Txn) error {
		return storage.SaveKeyspaceMeta(txn, &keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: keyspaceB},
			Name:     "ks_B",
		})
	})
	re.NoError(err)

	// Create clients for keyspaceA
	clientA := suite.setupKeyspaceClient(re, keyspaceA)
	defer clientA.Close()

	// Add a resource group in Keyspace A and check
	groupName := "keyspace_test"
	originalGroup := &rmpb.ResourceGroup{
		Name: groupName,
		Mode: rmpb.GroupMode_RUMode,
	}
	resp, err := clientA.AddResourceGroup(ctx, originalGroup)
	re.NoError(err)
	re.Contains(resp, "Success!")
	g, err := clientA.GetResourceGroup(ctx, groupName)
	re.NoError(err)
	re.Equal(groupName, g.Name)
	re.NotNil(g.KeyspaceId)
	re.Equal(keyspaceA, g.KeyspaceId.GetValue())

	// Try to modify the group with a different keyspace ID using Client A
	modifiedGroup := &rmpb.ResourceGroup{
		Name:       groupName,
		Mode:       rmpb.GroupMode_RUMode,
		Priority:   5,
		KeyspaceId: &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: keyspaceB}},
	}

	// It should be failed because the keyspace ID does not match
	_, err = clientA.ModifyResourceGroup(ctx, modifiedGroup)
	re.Error(err)
	expectedErr := errs.ErrClientPutResourceGroupMismatchKeyspaceID.FastGenByArgs(keyspaceB, keyspaceA)
	re.EqualError(err, expectedErr.Error(), "The error should explicitly state the keyspace ID mismatch")

	// Check again and ensure the group in Keyspace A is unchanged
	g, err = clientA.GetResourceGroup(ctx, groupName)
	re.NoError(err)
	re.Equal(uint32(0), g.Priority, "Group in keyspace A should not be modified")
}

func (suite *resourceManagerClientTestSuite) waitResourceGroupState(name string, ready func(*server.GroupStates) bool) {
	re := suite.Require()
	path := keypath.KeyspaceResourceGroupStatePath(constants.NullKeyspaceID, name)
	testutil.Eventually(re, func() bool {
		resp, err := suite.cluster.GetLeaderServer().GetEtcdClient().Get(suite.ctx, path)
		if err != nil || len(resp.Kvs) != 1 {
			return false
		}
		var state server.GroupStates
		return json.Unmarshal(resp.Kvs[0].Value, &state) == nil && ready(&state)
	})
}
