// Copyright 2025 TiKV Project Authors.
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
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gogo/protobuf/proto"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sasha-s/go-deadlock"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/log"

	bs "github.com/tikv/pd/pkg/basicserver"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	mcsserver "github.com/tikv/pd/pkg/mcs/server"
	"github.com/tikv/pd/pkg/metering"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

func TestMain(m *testing.M) {
	// Pooled timers cannot cross synctest bubble boundaries.
	deadlock.Opts.TimerPool = deadlock.TimerPoolDisabled
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type mockConfigProvider struct{ bs.Server }

func (*mockConfigProvider) GetControllerConfig() *ControllerConfig { return &ControllerConfig{} }

func (*mockConfigProvider) GetMeteringWriter() *metering.Writer { return nil }

func (*mockConfigProvider) GetResourceGroupWriteRole() ResourceGroupWriteRole {
	return ResourceGroupWriteRoleLegacyAll
}

func (*mockConfigProvider) AddStartCallback(...func()) {}

func (*mockConfigProvider) AddServiceReadyCallback(...func(context.Context) error) {}

type mockRoleConfigProvider struct {
	bs.Server
	role ResourceGroupWriteRole
}

func (*mockRoleConfigProvider) GetControllerConfig() *ControllerConfig { return &ControllerConfig{} }

func (*mockRoleConfigProvider) GetMeteringWriter() *metering.Writer { return nil }

func (m *mockRoleConfigProvider) GetResourceGroupWriteRole() ResourceGroupWriteRole { return m.role }

func (*mockRoleConfigProvider) AddStartCallback(...func()) {}

func (*mockRoleConfigProvider) AddServiceReadyCallback(...func(context.Context) error) {}

type testBasicServer struct{}

func (*testBasicServer) Name() string { return "test-rm" }

func (*testBasicServer) GetAddr() string { return "" }

func (*testBasicServer) Context() context.Context { return context.Background() }

func (*testBasicServer) Run() error { return nil }

func (*testBasicServer) Close() {}

func (*testBasicServer) GetServingUrls() []string { return nil }

func (*testBasicServer) GetClient() *clientv3.Client { return nil }

func (*testBasicServer) GetHTTPClient() *http.Client { return nil }

func (*testBasicServer) AddStartCallback(...func()) {}

func (*testBasicServer) IsServing() bool { return true }

func (*testBasicServer) AddServiceReadyCallback(...func(context.Context) error) {}

type fakeMetadataLoopWatcher struct {
	startWatchLoopFn func()
	waitLoadFn       func() error
}

func (w *fakeMetadataLoopWatcher) StartWatchLoop() {
	if w.startWatchLoopFn != nil {
		w.startWatchLoopFn()
	}
}

func (w *fakeMetadataLoopWatcher) WaitLoad() error {
	if w.waitLoadFn != nil {
		return w.waitLoadFn()
	}
	return nil
}

type failingControllerConfigStorage struct {
	storage.Storage
	err error
}

func (s failingControllerConfigStorage) SaveControllerConfig(any) error {
	return s.err
}

type testMetadataLoopWatcherFactory func(
	ctx context.Context,
	wg *sync.WaitGroup,
	client *clientv3.Client,
	name, key string,
	preEventsFn func([]*clientv3.Event) error,
	putFn, deleteFn func(*mvccpb.KeyValue) error,
	postEventsFn func([]*clientv3.Event) error,
	isWithPrefix bool,
) metadataLoopWatcher

func prepareManager() *Manager {
	storage := storage.NewStorageWithMemoryBackend()
	m := NewManager[*mockConfigProvider](&mockConfigProvider{})
	m.storage = storage
	return m
}

func prepareMetadataWatcherManager() *Manager {
	m := prepareManager()
	m.enableMetadataWatcher = true
	m.srv = &testBasicServer{}
	return m
}

func withMetadataLoopWatcherFactory(t *testing.T, factory testMetadataLoopWatcherFactory) {
	t.Helper()
	originalFactory := newMetadataLoopWatcher
	newMetadataLoopWatcher = factory
	t.Cleanup(func() {
		newMetadataLoopWatcher = originalFactory
	})
}

func TestManagerMetadataWatcherLifecycle(t *testing.T) {
	t.Run("enables_metadata_watcher_for_rm_service_server", func(t *testing.T) {
		re := require.New(t)
		m := NewManager[*Server](&Server{
			BaseServer: &mcsserver.BaseServer{},
			cfg:        &Config{},
		})
		re.True(m.enableMetadataWatcher)
	})

	t.Run("cancels_metadata_watcher_context_on_init_error", func(t *testing.T) {
		re := require.New(t)
		m := prepareMetadataWatcherManager()

		parentCtx := t.Context()

		watcherErr := errors.New("watcher load failed")
		var capturedCtx context.Context
		withMetadataLoopWatcherFactory(t, func(
			ctx context.Context,
			_ *sync.WaitGroup,
			_ *clientv3.Client,
			_, _ string,
			_ func([]*clientv3.Event) error,
			_, _ func(*mvccpb.KeyValue) error,
			_ func([]*clientv3.Event) error,
			_ bool,
		) metadataLoopWatcher {
			capturedCtx = ctx
			return &fakeMetadataLoopWatcher{
				waitLoadFn: func() error { return watcherErr },
			}
		})

		err := m.Init(parentCtx)
		re.ErrorIs(err, watcherErr)
		re.NotNil(m.cancel)
		re.NotNil(capturedCtx)
		re.NotEqual(parentCtx.Done(), capturedCtx.Done())
		re.NoError(parentCtx.Err())
		re.ErrorIs(capturedCtx.Err(), context.Canceled)
	})

	t.Run("cancels_metadata_watcher_context_on_close", func(t *testing.T) {
		re := require.New(t)
		m := prepareMetadataWatcherManager()

		parentCtx := t.Context()

		var capturedCtx context.Context
		withMetadataLoopWatcherFactory(t, func(
			ctx context.Context,
			_ *sync.WaitGroup,
			_ *clientv3.Client,
			_, _ string,
			_ func([]*clientv3.Event) error,
			_, _ func(*mvccpb.KeyValue) error,
			_ func([]*clientv3.Event) error,
			_ bool,
		) metadataLoopWatcher {
			capturedCtx = ctx
			return &fakeMetadataLoopWatcher{}
		})

		re.NoError(m.Init(parentCtx))
		re.NotNil(capturedCtx)
		re.NotEqual(parentCtx.Done(), capturedCtx.Done())
		re.NoError(capturedCtx.Err())

		m.close()

		re.ErrorIs(capturedCtx.Err(), context.Canceled)
	})
}

func TestLoadKeyspaceResourceGroupsRejectsMismatchedPayloadName(t *testing.T) {
	re := require.New(t)

	memStorage := storage.NewStorageWithMemoryBackend()
	m := NewManager[*mockConfigProvider](&mockConfigProvider{})
	m.storage = memStorage

	group := &rmpb.ResourceGroup{
		Name:       "payload-group",
		Mode:       rmpb.GroupMode_RUMode,
		KeyspaceId: &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: 42}},
	}
	rawGroup, err := proto.Marshal(group)
	re.NoError(err)
	re.NoError(memStorage.Save(keypath.KeyspaceResourceGroupSettingPath(42, "key-group"), string(rawGroup)))

	re.NoError(m.loadKeyspaceResourceGroups())
	krgm := m.getKeyspaceResourceGroupManager(42)
	re.NotNil(krgm)
	re.Nil(krgm.getResourceGroup("payload-group", false))
	re.Nil(krgm.getResourceGroup("key-group", false))
	re.NotNil(krgm.getResourceGroup(DefaultResourceGroupName, false))
}

func TestManagerControllerConfigSnapshots(t *testing.T) {
	t.Run("returns_snapshot", func(t *testing.T) {
		re := require.New(t)

		m := prepareManager()
		m.controllerConfig = &ControllerConfig{
			RequestUnit: RequestUnitConfig{
				ReadBaseCost: 0.5,
			},
		}

		snapshot := m.GetControllerConfig()
		snapshot.RequestUnit.ReadBaseCost = 1.5

		re.InDelta(0.5, m.controllerConfig.RequestUnit.ReadBaseCost, 0.00001)
	})

	t.Run("publishes_new_snapshot_after_successful_update", func(t *testing.T) {
		re := require.New(t)

		m := prepareManager()
		m.controllerConfig = &ControllerConfig{
			RequestUnit: RequestUnitConfig{
				ReadBaseCost: 0.5,
			},
		}

		previous := m.controllerConfig
		re.NoError(m.UpdateControllerConfigItem("request-unit.read-base-cost", 1.5))
		re.NotSame(previous, m.controllerConfig)
		re.InDelta(0.5, previous.RequestUnit.ReadBaseCost, 0.00001)
		re.InDelta(1.5, m.controllerConfig.RequestUnit.ReadBaseCost, 0.00001)
	})

	t.Run("does_not_publish_unsaved_snapshot", func(t *testing.T) {
		re := require.New(t)

		expectedErr := errors.New("save controller config failed")
		m := prepareManager()
		m.storage = failingControllerConfigStorage{
			Storage: storage.NewStorageWithMemoryBackend(),
			err:     expectedErr,
		}
		m.controllerConfig = &ControllerConfig{
			RequestUnit: RequestUnitConfig{
				ReadBaseCost: 0.5,
			},
		}

		previous := m.controllerConfig
		err := m.UpdateControllerConfigItem("request-unit.read-base-cost", 1.5)
		re.ErrorIs(err, expectedErr)
		re.Same(previous, m.controllerConfig)
		re.InDelta(0.5, m.controllerConfig.RequestUnit.ReadBaseCost, 0.00001)
	})
}

func TestPushMetricsConfig(t *testing.T) {
	re := require.New(t)

	re.Equal(pushMetricsConfig{}, getPushMetricsConfig(nil))
	re.Equal(pushMetricsConfig{}, getPushMetricsConfig(&ControllerConfig{
		PushMetricsAddress: "127.0.0.1:9091",
	}))
	re.Equal(pushMetricsConfig{
		address:  "127.0.0.1:9091",
		interval: time.Second,
	}, getPushMetricsConfig(&ControllerConfig{
		PushMetricsAddress: "127.0.0.1:9091",
		PushMetricsInterval: typeutil.Duration{
			Duration: time.Second,
		},
	}))
}

func TestSyncPushMetricsTicker(t *testing.T) {
	re := require.New(t)

	current := pushMetricsConfig{}
	ticker := current.syncPushMetricsTicker(pushMetricsConfig{
		address:  "127.0.0.1:9091",
		interval: time.Second,
	}, nil)
	defer func() {
		if ticker != nil {
			ticker.Stop()
		}
	}()
	re.NotNil(ticker)
	re.NotNil(ticker.C)
	re.NotEqual(pushMetricsConfig{address: "127.0.0.1:9090", interval: time.Second}, current)

	sameTicker := current.syncPushMetricsTicker(current, ticker)
	re.Same(ticker, sameTicker)
	re.Equal(pushMetricsConfig{address: "127.0.0.1:9091", interval: time.Second}, current)

	ticker = current.syncPushMetricsTicker(pushMetricsConfig{}, ticker)
	re.Nil(ticker)
	re.Equal(pushMetricsConfig{}, current)
}

func TestInitManager(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	re.Empty(m.getKeyspaceResourceGroupManagers())
	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)
	// There should only be one null keyspace resource group manager.
	keyspaceID := uint32(1)
	krgm := m.getKeyspaceResourceGroupManager(constant.NullKeyspaceID)
	re.NotNil(krgm)
	re.Equal(constant.NullKeyspaceID, krgm.keyspaceID)
	re.Equal(DefaultResourceGroupName, krgm.getMutableResourceGroup(DefaultResourceGroupName).Name)
	// Add a new keyspace resource group manager.
	group := &rmpb.ResourceGroup{
		Name:       "test_group",
		Mode:       rmpb.GroupMode_RUMode,
		Priority:   5,
		KeyspaceId: &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: keyspaceID}},
	}
	err = m.AddResourceGroup(group)
	re.NoError(err)
	// Adding a new keyspace resource group should create a new keyspace resource group manager.
	krgm = m.getKeyspaceResourceGroupManager(1)
	re.NotNil(krgm)
	re.Equal(group.KeyspaceId.GetValue(), krgm.keyspaceID)
	re.Equal(group.Name, krgm.getMutableResourceGroup(group.Name).Name)
	// A default resource group should be created for the keyspace as well.
	defaultGroup := krgm.getMutableResourceGroup(DefaultResourceGroupName)
	re.Equal(DefaultResourceGroupName, defaultGroup.Name)
	// Modify the default resource group settings.
	defaultGroup.RUSettings.RU.Settings.FillRate = 100
	defaultGroupPb := defaultGroup.IntoProtoResourceGroup(keyspaceID)
	err = m.ModifyResourceGroup(defaultGroupPb)
	re.NoError(err)
	// Rebuild the manager based on the same storage.
	storage := m.storage
	m = NewManager[*mockConfigProvider](&mockConfigProvider{})
	m.storage = storage
	err = m.Init(ctx)
	re.NoError(err)
	re.Len(m.getKeyspaceResourceGroupManagers(), 2)
	// Get the default resource group.
	rg, err := m.GetResourceGroup(1, DefaultResourceGroupName, true)
	re.NoError(err)
	re.NotNil(rg)
	// Verify the default resource group settings are updated. This is to ensure the default resource group
	// can be loaded from the storage correctly rather than created as a new one.
	re.Equal(defaultGroup.getFillRate(), rg.getFillRate())
}

func TestBackgroundMetricsFlush(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)
	// Test without keyspace ID
	checkBackgroundMetricsFlush(ctx, re, m, nil)
	// Test with keyspace ID
	checkBackgroundMetricsFlush(ctx, re, m, &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: 1}})
}

func checkBackgroundMetricsFlush(ctx context.Context, re *require.Assertions, manager *Manager, keyspaceIDValue *rmpb.KeyspaceIDValue) {
	// Prepare the keyspace name for later lookup.
	prepareKeyspaceName(ctx, re, manager, keyspaceIDValue, "test_keyspace")
	// Add a resource group.
	group := &rmpb.ResourceGroup{
		Name:     "test_group",
		Mode:     rmpb.GroupMode_RUMode,
		Priority: 5,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   100,
					BurstLimit: 200,
				},
			},
		},
		KeyspaceId: keyspaceIDValue,
	}
	err := manager.AddResourceGroup(group)
	re.NoError(err)

	// Send consumption to the dispatcher.
	req := &rmpb.TokenBucketRequest{
		ResourceGroupName: group.GetName(),
		ConsumptionSinceLastRequest: &rmpb.Consumption{
			RRU: 10.0,
			WRU: 20.0,
		},
		KeyspaceId: keyspaceIDValue,
	}
	err = manager.dispatchConsumption(1, req.GetResourceGroupName(), req)
	re.NoError(err)

	keyspaceID := ExtractKeyspaceID(req.GetKeyspaceId())
	// Verify consumption was added to the resource group.
	testutil.Eventually(re, func() bool {
		updatedGroup, err := manager.GetResourceGroup(keyspaceID, req.GetResourceGroupName(), true)
		re.NoError(err)
		re.NotNil(updatedGroup)
		return updatedGroup.RUConsumption.RRU == req.ConsumptionSinceLastRequest.RRU &&
			updatedGroup.RUConsumption.WRU == req.ConsumptionSinceLastRequest.WRU
	})
}

func TestConsumptionWorkerSkipsDefaultInit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		svc, store := newCSETestService(t)
		m := svc.manager
		m.updateKeyspaceNameLookup(100, "a")
		m.updateKeyspaceNameLookup(101, "b")
		re.NoError(m.applyServiceLimitFromRaw(100, "0"))
		other := newTestResourceGroup("g", 5, 300, 600)
		re.NoError(m.applyResourceGroupSettingFromRaw(101, other.Name, mustMarshalResourceGroup(t, other), 1))

		// The first report targets a placeholder after the token path gave up.
		// Hold any further initialization until both reports have been checked.
		release := make(chan struct{})
		store.beforeCommit = func() error {
			<-release
			return context.DeadlineExceeded
		}
		report := func(id uint32, name string, rru float64) {
			re.NoError(m.dispatchConsumption(1, name, &rmpb.TokenBucketRequest{
				KeyspaceId:                  keyspaceIDValue(id),
				ConsumptionSinceLastRequest: &rmpb.Consumption{RRU: rru},
			}))
		}
		report(100, DefaultResourceGroupName, 5)
		report(101, other.Name, 7)
		ctx, cancel := context.WithCancel(t.Context())
		m.wg.Add(1)
		go m.backgroundMetricsFlush(ctx)
		defer func() {
			close(release)
			cancel()
			m.wg.Wait()
		}()
		synctest.Wait()
		re.Equal(7.0, m.getKeyspaceResourceGroupManager(101).getResourceGroup(other.Name, true).RUConsumption.GetRRU())
		re.Equal(5.0, m.getKeyspaceResourceGroupManager(100).getResourceGroup(DefaultResourceGroupName, true).RUConsumption.GetRRU())
		re.Zero(store.attempts)
	})
}

// TestBackgroundMetricsFlushResetsRUTimeline pins that the RU timeline belongs
// to one leadership term: the published peaks stop being exposed and the term
// state is cleared once the flush loop exits.
func TestBackgroundMetricsFlushResetsRUTimeline(t *testing.T) {
	re := require.New(t)
	const start = testTimelineStart
	m := newManagerBase(&ControllerConfig{}, ResourceGroupWriteRoleLegacyAll)
	timeline := m.metrics.ruTimeline
	timeline.since = start - 3600
	timeline.record(timelineReport(1, start, make([][2]float64, 60)), time.Unix(start+65, 0))
	timeline.flush(time.Unix(start+90, 0))
	re.Positive(promtestutil.CollectAndCount(ruPeakPerSec))

	ctx, cancel := context.WithCancel(context.Background())
	m.wg.Add(1)
	go m.backgroundMetricsFlush(ctx)
	cancel()
	m.wg.Wait()
	re.Zero(promtestutil.CollectAndCount(ruPeakPerSec))
	re.Empty(timeline.groups)
	re.Zero(timeline.since)
}

// TestBackgroundMetricsFlushLeavesQueueAfterCancel pins that a flusher whose
// term ended before it takes any event leaves the queue to the next term's
// flusher, which waits for it while a report may wait for a keyspace lock held
// across a storage write.
func TestBackgroundMetricsFlushLeavesQueueAfterCancel(t *testing.T) {
	re := require.New(t)
	m := newManagerBase(&ControllerConfig{}, ResourceGroupWriteRoleLegacyAll)
	for range 100 {
		re.NoError(m.dispatchConsumption(1, DefaultResourceGroupName, &rmpb.TokenBucketRequest{}))
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	m.wg.Add(1)
	m.backgroundMetricsFlush(ctx)
	re.Len(m.consumptionDispatcher, 100)
}

// TestInitDoesNotWaitForPreviousTerm pins that a term becomes ready without
// waiting for the previous term's goroutines, which may wait for locks held
// across storage writes, while its metrics flusher takes no report until the
// previous flusher exits, so the two never update the metrics at once and the
// previous one cannot reset this term's RU timeline.
func TestInitDoesNotWaitForPreviousTerm(t *testing.T) {
	re := require.New(t)
	m := prepareManager()
	// A previous flusher and persist loop that are still running.
	m.flushMu.Lock()
	persistExit := make(chan struct{})
	m.wg.Go(func() { <-persistExit })
	inited := make(chan error, 1)
	go func() { inited <- m.Init(t.Context()) }()
	select {
	case err := <-inited:
		re.NoError(err)
	case <-time.After(5 * time.Second):
		re.Fail("Init waited for the previous term")
	}
	// A goroutine waiting for a mutex is not durably blocked, so synctest
	// cannot tell when the new flusher is waiting; give it real time instead.
	re.NoError(m.dispatchConsumption(1, DefaultResourceGroupName, &rmpb.TokenBucketRequest{}))
	re.Never(func() bool { return len(m.consumptionDispatcher) == 0 }, 100*time.Millisecond, 10*time.Millisecond,
		"the flusher took a report before the previous one exited")
	m.flushMu.Unlock()
	re.Eventually(func() bool { return len(m.consumptionDispatcher) == 0 }, 5*time.Second, 10*time.Millisecond)
	close(persistExit)
	m.close()
}

func TestDispatchConsumptionIncludesOnlyConsumption(t *testing.T) {
	re := require.New(t)
	m := newManagerBase(&ControllerConfig{}, ResourceGroupWriteRoleLegacyAll)
	req := &rmpb.TokenBucketRequest{
		ResourceGroupName: "test_group",
		ConsumptionSinceLastRequest: &rmpb.Consumption{
			RRU:        12,
			WRU:        8,
			WriteBytes: 1024,
		},
		KeyspaceId: &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: 42}},
	}

	err := m.dispatchConsumption(7, DefaultResourceGroupName, req)
	re.NoError(err)

	item := <-m.consumptionDispatcher
	re.Equal(uint64(7), item.clientUniqueID)
	re.Equal(uint32(42), item.keyspaceID)
	re.Equal(DefaultResourceGroupName, item.resourceGroupName)
	re.Equal(req.GetConsumptionSinceLastRequest(), item.Consumption)
}

// Put a keyspace meta into the storage.
func prepareKeyspaceName(ctx context.Context, re *require.Assertions, manager *Manager, keyspaceIDValue *rmpb.KeyspaceIDValue, keyspaceName string) {
	keyspaceMeta := &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ExtractKeyspaceID(keyspaceIDValue)},
		Name:     keyspaceName,
	}
	err := manager.storage.RunInTxn(ctx, func(txn kv.Txn) error {
		err := manager.storage.SaveKeyspaceMeta(txn, keyspaceMeta)
		if err != nil {
			return err
		}
		return manager.storage.SaveKeyspaceID(txn, keyspaceMeta.GetId(), keyspaceMeta.Name)
	})
	re.NoError(err)
}

func TestAddAndModifyResourceGroup(t *testing.T) {
	re := require.New(t)

	storage := storage.NewStorageWithMemoryBackend()
	m := NewManager[*mockConfigProvider](&mockConfigProvider{})
	m.storage = storage

	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)

	// Test without keyspace ID
	checkAddAndModifyResourceGroup(re, m, nil)
	// Test with keyspace ID
	checkAddAndModifyResourceGroup(re, m, &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: 1}})
}

func checkAddAndModifyResourceGroup(re *require.Assertions, manager *Manager, keyspaceIDValue *rmpb.KeyspaceIDValue) {
	group := &rmpb.ResourceGroup{
		Name:     "test_group",
		Mode:     rmpb.GroupMode_RUMode,
		Priority: 5,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   100,
					BurstLimit: 200,
				},
			},
		},
		KeyspaceId: keyspaceIDValue,
	}
	err := manager.AddResourceGroup(group)
	re.NoError(err)

	group.Priority = 10
	group.RUSettings.RU.Settings.BurstLimit = 300
	err = manager.ModifyResourceGroup(group)
	re.NoError(err)

	keyspaceID := ExtractKeyspaceID(keyspaceIDValue)
	testutil.Eventually(re, func() bool {
		rg, err := manager.GetResourceGroup(keyspaceID, group.Name, true)
		re.NoError(err)
		re.NotNil(rg)
		return rg.Priority == group.Priority &&
			rg.RUSettings.RU.getBurstLimitSetting() == group.RUSettings.RU.Settings.BurstLimit
	})
}

type singleTokenStream struct {
	rmpb.ResourceManager_AcquireTokenBucketsServer
	ctx      context.Context
	request  *rmpb.TokenBucketsRequest
	response *rmpb.TokenBucketsResponse
}

func (s *singleTokenStream) Context() context.Context { return s.ctx }

func (s *singleTokenStream) Recv() (*rmpb.TokenBucketsRequest, error) {
	if s.request == nil {
		return nil, io.EOF
	}
	req := s.request
	s.request = nil
	return req, nil
}

func (s *singleTokenStream) Send(resp *rmpb.TokenBucketsResponse) error {
	s.response = resp
	return nil
}

func newCSETestService(t *testing.T) (*Service, *groupTxnStorage) {
	store := &groupTxnStorage{Storage: storage.NewStorageWithMemoryBackend()}
	m := newManagerBase(&ControllerConfig{}, ResourceGroupWriteRoleLegacyAll)
	m.storage = store
	m.srv = &testBasicServer{}
	return &Service{ctx: t.Context(), manager: m}, store
}

func getCSETestGroup(t *testing.T, svc *Service, name string) *rmpb.ResourceGroup {
	t.Helper()
	resp, err := svc.GetResourceGroup(t.Context(), &rmpb.GetResourceGroupRequest{
		KeyspaceId: keyspaceIDValue(100), ResourceGroupName: name, WithRuStats: true,
	})
	require.NoError(t, err)
	require.Equal(t, name, resp.GetGroup().GetName())
	return resp.GetGroup()
}

func prepareDefaultInitFailure(t *testing.T, failure string) (*Service, *groupTxnStorage) {
	t.Helper()
	svc, store := newCSETestService(t)
	legacy := newTestResourceGroup("100", 5, 300, 600)
	require.NoError(t, store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacy.Name, legacy))
	require.NoError(t, svc.manager.applyServiceLimitFromRaw(100, "0"))
	if failure == "lost_response" {
		store.afterCommit = func(int64) error { return context.DeadlineExceeded }
	} else {
		store.beforeCommit = func() error { return context.DeadlineExceeded }
	}
	return svc, store
}

func TestReadDefaultInitFailure(t *testing.T) {
	for _, failure := range []string{"before_commit", "lost_response"} {
		for _, method := range []string{"get", "list"} {
			t.Run(method+"_"+failure, func(t *testing.T) {
				re := require.New(t)
				svc, store := prepareDefaultInitFailure(t, failure)
				var group *rmpb.ResourceGroup
				if method == "get" {
					req := &rmpb.GetResourceGroupRequest{KeyspaceId: keyspaceIDValue(100), ResourceGroupName: DefaultResourceGroupName}
					resp, err := svc.GetResourceGroup(t.Context(), req)
					re.ErrorIs(err, context.DeadlineExceeded)
					re.Nil(resp)
					resp, err = svc.GetResourceGroup(t.Context(), req)
					re.NoError(err)
					group = resp.GetGroup()
				} else {
					req := &rmpb.ListResourceGroupsRequest{KeyspaceId: keyspaceIDValue(100)}
					resp, err := svc.ListResourceGroups(t.Context(), req)
					re.ErrorIs(err, context.DeadlineExceeded)
					re.Nil(resp)
					resp, err = svc.ListResourceGroups(t.Context(), req)
					re.NoError(err)
					re.Len(resp.GetGroups(), 1)
					group = resp.GetGroups()[0]
				}

				// A client may write the entire result back after changing only priority.
				re.Equal(uint64(300), group.GetRUSettings().GetRU().GetSettings().GetFillRate())
				group.Priority = 7
				re.NoError(svc.manager.ModifyResourceGroup(group))
				rg, err := newMetadataWatcherTestManager(store).GetResourceGroup(100, DefaultResourceGroupName, false)
				re.NoError(err)
				re.Equal(uint32(7), rg.Priority)
				re.Equal(300.0, rg.getFillRate())
			})
		}
	}
}

func TestModifyDefaultInitFailure(t *testing.T) {
	for _, failure := range []string{"before_commit", "lost_response"} {
		t.Run(failure, func(t *testing.T) {
			re := require.New(t)
			svc, store := prepareDefaultInitFailure(t, failure)
			m := svc.manager
			current := m.getKeyspaceResourceGroupManager(100).getMutableResourceGroup(DefaultResourceGroupName)
			current.UpdateRUConsumption(&rmpb.Consumption{RRU: 5})

			patch := newTestResourceGroup(DefaultResourceGroupName, 5, 0, 0)
			patch.KeyspaceId = keyspaceIDValue(100)
			patch.RUSettings.RU = &rmpb.TokenBucket{Tokens: 11}
			re.ErrorIs(m.ModifyResourceGroup(patch), context.DeadlineExceeded)
			re.Equal(1, store.attempts, "no Modify transaction after failed initialization")
			re.Zero(current.getRUToken())
			raw := mustLoadGroupKey(t, store, keypath.KeyspaceResourceGroupSettingPath(100, patch.Name))
			if failure == "before_commit" {
				re.Empty(raw)
			} else {
				stored, err := parseResourceGroupFromRaw(100, patch.Name, raw)
				re.NoError(err)
				re.Equal(uint64(300), stored.GetRUSettings().GetRU().GetSettings().GetFillRate())
				re.Zero(stored.GetRUSettings().GetRU().GetTokens())
			}

			re.NoError(m.ModifyResourceGroup(patch))
			re.Equal(300.0, current.getFillRate())
			re.Equal(11.0, current.getRUToken())
			re.Equal(5.0, current.Clone(true).RUConsumption.GetRRU())
		})
	}
}

func TestModifyDefaultMissingSettings(t *testing.T) {
	re := require.New(t)
	store := storage.NewStorageWithMemoryBackend()
	m := newMetadataWatcherTestManager(store)
	// The watcher can reserve an unscoped default without persisting it.
	legacy := newTestResourceGroup("100", 5, 300, 0)
	re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacy.Name, legacy))
	re.NoError(m.handleMetadataWatchPut("resource_group/settings/100", mustMarshalResourceGroup(t, legacy), 1))
	patch := newTestResourceGroup(DefaultResourceGroupName, 5, 700, 0)
	re.NoError(m.ModifyResourceGroup(patch))
	re.NotEmpty(mustLoadGroupKey(t, store, keypath.KeyspaceResourceGroupSettingPath(constant.NullKeyspaceID, patch.Name)))

	// A scoped default can disappear after initialization but before Modify reads it.
	krgm := m.getOrCreateKeyspaceResourceGroupManager(100, true)
	key := keypath.KeyspaceResourceGroupSettingPath(100, patch.Name)
	re.NoError(store.Remove(key))
	patch.KeyspaceId = keyspaceIDValue(100)
	re.ErrorIs(m.ModifyResourceGroup(patch), errs.ErrResourceGroupNotExists)
	re.Empty(mustLoadGroupKey(t, store, key))
	re.Equal(300.0, krgm.getMutableResourceGroup(patch.Name).getFillRate())
}

func TestAcquireTokenBucketsRetriesDefaultInit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		wantRate  float64
		wantBurst int64
	}{
		{"placeholder", 300, 600},
		{"lost_response", UnlimitedRate, UnlimitedBurstLimit},
		{"both_attempts_failed", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			svc, store := newCSETestService(t)
			krgm := svc.manager.getOrCreateKeyspaceResourceGroupManager(100, false)
			switch tc.name {
			case "lost_response":
				store.afterCommit = func(int64) error { return context.DeadlineExceeded }
			case "placeholder":
				krgm.ensureReservedDefaultGroupInCache()
				legacy := newTestResourceGroup("100", 5, 300, 600)
				re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacy.Name, legacy))
				store.beforeCommit = func() error { return context.DeadlineExceeded }
			case "both_attempts_failed":
				krgm.ensureReservedDefaultGroupInCache()
				store.beforeCommit = func() error {
					store.beforeCommit = func() error { return context.DeadlineExceeded }
					return context.DeadlineExceeded
				}
			}
			// Numeric token requests must not initialize a missing or synthetic default.
			id := keyspaceIDValue(100)
			re.Nil(krgm.getTokenResourceGroup(id, "100"))
			re.Zero(store.attempts)
			grant := requestDefaultTokens(t, svc)
			re.Equal(2, store.attempts)
			group := krgm.getTokenResourceGroup(id, "100")
			if tc.wantRate == 0 {
				re.Nil(grant, "a placeholder must not grant unlimited tokens")
				re.Nil(group)
				return
			}
			re.NotNil(grant)
			re.NotNil(group)
			re.Equal(tc.wantRate, group.getFillRate())
			re.Equal(tc.wantBurst, grant.GetSettings().GetBurstLimit())
		})
	}
}

func requestDefaultTokens(t *testing.T, svc *Service) *rmpb.TokenBucket {
	t.Helper()
	re := require.New(t)
	stream := &singleTokenStream{ctx: t.Context(), request: &rmpb.TokenBucketsRequest{
		ClientUniqueId: 1, TargetRequestPeriodMs: 1000,
		Requests: []*rmpb.TokenBucketRequest{{
			KeyspaceId:                  keyspaceIDValue(100),
			ResourceGroupName:           DefaultResourceGroupName,
			ConsumptionSinceLastRequest: &rmpb.Consumption{RRU: 5},
			Request: &rmpb.TokenBucketRequest_RuItems{RuItems: &rmpb.TokenBucketRequest_RequestRU{
				RequestRU: []*rmpb.RequestUnitItem{{Type: rmpb.RequestUnitType_RU, Value: 10}},
			}},
		}},
	}}
	re.NoError(svc.AcquireTokenBuckets(stream))
	re.Len(svc.manager.consumptionDispatcher, 1)
	re.Equal(5.0, (<-svc.manager.consumptionDispatcher).GetRRU())
	results := stream.response.GetResponses()
	if len(results) == 0 {
		return nil
	}
	re.Len(results, 1)
	re.Len(results[0].GrantedRUTokens, 1)
	re.NotNil(results[0].GrantedRUTokens[0].GetGrantedTokens())
	return results[0].GrantedRUTokens[0].GetGrantedTokens()
}

func TestCSEDefaultWithUnconfiguredLegacyGroup(t *testing.T) {
	for _, first := range []string{"get", "token"} {
		t.Run(first, func(t *testing.T) {
			re := require.New(t)
			svc, store := newCSETestService(t)
			// Add accepts an RU-mode group without a configured bucket.
			re.NoError(svc.manager.AddResourceGroup(&rmpb.ResourceGroup{Name: "100", Mode: rmpb.GroupMode_RUMode}))
			legacyKey := keypath.KeyspaceResourceGroupSettingPath(constant.NullKeyspaceID, "100")
			legacy := mustLoadGroupKey(t, store, legacyKey)
			re.NotEmpty(legacy)

			if first == "token" {
				re.NotNil(requestDefaultTokens(t, svc))
			}
			group := getCSETestGroup(t, svc, DefaultResourceGroupName)
			want := newDefaultResourceGroup().IntoProtoResourceGroup(100)
			re.Equal(want.GetRUSettings().GetRU().GetSettings(), group.GetRUSettings().GetRU().GetSettings())
			key := keypath.KeyspaceResourceGroupSettingPath(100, DefaultResourceGroupName)
			re.Equal(mustMarshalResourceGroup(t, want), mustLoadGroupKey(t, store, key))
			re.Equal(legacy, mustLoadGroupKey(t, store, legacyKey))
		})
	}
}

func TestCSEGroupLookupOrder(t *testing.T) {
	for _, tc := range []struct {
		name, first, second string
		placeholder         bool
	}{
		{"default_first", DefaultResourceGroupName, "100", false},
		{"numeric_first", "100", DefaultResourceGroupName, false},
		{"watcher_first", DefaultResourceGroupName, "100", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			svc, store := newCSETestService(t)
			legacy := newTestResourceGroup("100", 5, 300, 600)
			legacy.RUSettings.RU.Tokens = 17
			legacy.RUStats = &rmpb.Consumption{RRU: 50}
			re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacy.Name, legacy))
			if tc.placeholder {
				re.NoError(svc.manager.applyServiceLimitFromRaw(100, "1000"))
			}
			for _, name := range []string{tc.first, tc.second} {
				group := getCSETestGroup(t, svc, name)
				re.Equal(uint64(300), group.GetRUSettings().GetRU().GetSettings().GetFillRate())
				re.Equal(uint32(5), group.GetPriority())
				re.Zero(group.GetRUSettings().GetRU().GetTokens())
				re.Zero(group.GetRUStats().GetRRU())
				if tc.placeholder {
					krgm := svc.manager.getKeyspaceResourceGroupManager(100)
					re.Equal(int64(600), krgm.getMutableResourceGroup(DefaultResourceGroupName).getBurstLimit())
				}
			}
			// Only the quota is copied, without tokens, consumption or a state key.
			want := newTestResourceGroup(DefaultResourceGroupName, 5, 300, 600)
			want.KeyspaceId = keyspaceIDValue(100)
			key := keypath.KeyspaceResourceGroupSettingPath(100, want.Name)
			re.Equal(mustMarshalResourceGroup(t, want), mustLoadGroupKey(t, store, key))
			re.Empty(mustLoadGroupKey(t, store, keypath.KeyspaceResourceGroupStatePath(100, want.Name)))
		})
	}
}

func TestDefaultStateAfterSettingsWatch(t *testing.T) {
	for _, tc := range []struct {
		order, request string
	}{
		{"cold_alias", "100"},
		{"same_settings", "100"},
		{"older_settings", DefaultResourceGroupName},
		{"older_checkpoint", DefaultResourceGroupName},
	} {
		t.Run(tc.order, func(t *testing.T) {
			re := require.New(t)
			svc, store := newCSETestService(t)
			m := svc.manager
			const name = DefaultResourceGroupName
			settingsKey := keypath.KeyspaceResourceGroupSettingPath(100, name)
			stateKey := keypath.KeyspaceResourceGroupStatePath(100, name)
			save := func(key, raw string) int64 {
				revision, err := store.RunInTxnWithRevision(t.Context(), func(txn kv.Txn) error {
					return txn.Save(key, raw)
				})
				re.NoError(err)
				return revision
			}
			watched := newTestResourceGroup(name, 5, 300, 600)
			watched.RUSettings.RU.Tokens = 11
			watched.RUStats = &rmpb.Consumption{RRU: 2}
			settings := mustMarshalResourceGroup(t, watched)
			revision := save(settingsKey, settings)
			now := time.Now()
			checkpoint := func(tokens float64) string {
				raw, err := json.Marshal(&GroupStates{
					RU:            &GroupTokenBucketState{Tokens: tokens, LastUpdate: &now, Initialized: true},
					RUConsumption: &rmpb.Consumption{RRU: 17},
				})
				re.NoError(err)
				return string(raw)
			}
			old, latest := checkpoint(123), checkpoint(77)
			oldRev := save(stateKey, old)
			save(stateKey, latest)
			wantPriority := watched.Priority
			if tc.order == "older_settings" {
				wantPriority = 7
				re.NoError(store.SaveResourceGroupSetting(100, name, newTestResourceGroup(name, wantPriority, 700, 600)))
			}

			// The lookup already read the latest checkpoint, but the watch publishes first.
			if tc.order != "cold_alias" {
				store.afterCommit = func(int64) error {
					re.NoError(m.handleMetadataWatchPut(settingsKey, settings, revision))
					if tc.order == "older_checkpoint" {
						return m.handleMetadataWatchPut(stateKey, old, oldRev)
					}
					return nil
				}
			}
			re.Nil(m.getKeyspaceResourceGroupManager(100))
			got := getCSETestGroup(t, svc, tc.request)
			re.Equal(wantPriority, got.Priority)
			re.Equal(77.0, got.GetRUSettings().GetRU().GetTokens())
			re.Equal(17.0, got.GetRUStats().GetRRU())

			krgm := m.getKeyspaceResourceGroupManager(100)
			live := krgm.getTokenResourceGroup(keyspaceIDValue(100), "100")
			re.Same(krgm.getMutableResourceGroup(name), live)
			re.NoError(m.handleMetadataWatchPut(stateKey, old, oldRev))
			re.Equal(77.0, live.getRUToken())
			re.Equal(7.0, live.RequestRU(now, 7, 1000, 1, nil, nil).GetGrantedTokens().GetTokens())
			live.UpdateRUConsumption(&rmpb.Consumption{RRU: 5})
			// Neither a later settings revision nor a state replay can undo the grant.
			watched.Priority = 9
			re.NoError(store.SaveResourceGroupSetting(100, name, watched))
			got = getCSETestGroup(t, svc, "100")
			re.Equal(uint32(9), got.Priority)
			re.Equal(70.0, got.GetRUSettings().GetRU().GetTokens())
			re.Equal(22.0, got.GetRUStats().GetRRU())
			re.NoError(m.handleMetadataWatchPut(stateKey, latest, save(stateKey, latest)))
			re.Equal(70.0, live.getRUToken())
			re.Equal(22.0, live.Clone(true).RUConsumption.GetRRU())
		})
	}
}

func TestCSEDefaultInitializationPrecedence(t *testing.T) {
	re := require.New(t)
	store := storage.NewStorageWithMemoryBackend()
	for _, name := range []string{"100", "0101", strconv.FormatUint(uint64(constant.NullKeyspaceID), 10)} {
		re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, name, newTestResourceGroup(name, 5, 300, 0)))
	}
	scoped := newTestResourceGroup(DefaultResourceGroupName, 7, 700, 0)
	re.NoError(store.SaveResourceGroupSetting(100, scoped.Name, scoped))

	// A persisted default wins. Neither a padded name nor the null keyspace
	// itself identifies a legacy group to migrate.
	for id, want := range map[uint32]float64{100: 700, 101: UnlimitedRate, constant.NullKeyspaceID: UnlimitedRate} {
		krgm := newKeyspaceResourceGroupManager(id, store)
		krgm.initDefaultResourceGroup()
		group := krgm.getResourceGroup(DefaultResourceGroupName, false)
		re.NotNil(group)
		re.Equal(want, group.getFillRate(), "keyspace %d", id)
	}
}

func TestResolveCSEGroup(t *testing.T) {
	re := require.New(t)
	core, logs := observer.New(zap.InfoLevel)
	t.Cleanup(log.ReplaceGlobals(zap.New(core), nil))

	svc, store := newCSETestService(t)
	m := svc.manager
	keyspaceID := keyspaceIDValue(100)
	req := &rmpb.GetResourceGroupRequest{ResourceGroupName: "100", KeyspaceId: keyspaceID}
	_, err := svc.GetResourceGroup(t.Context(), req)
	re.ErrorIs(err, errs.ErrResourceGroupNotExists)

	krgm := m.getOrCreateKeyspaceResourceGroupManager(100, false)
	krgm.ensureReservedDefaultGroupInCache()
	synthetic := krgm.getMutableResourceGroup(DefaultResourceGroupName)
	synthetic.UpdateRUConsumption(&rmpb.Consumption{RRU: 5})
	re.Nil(krgm.getTokenResourceGroup(keyspaceID, "100"))

	legacyKey := keypath.KeyspaceResourceGroupSettingPath(constant.NullKeyspaceID, "100")
	defaultKey := keypath.KeyspaceResourceGroupSettingPath(100, DefaultResourceGroupName)
	nativeKey := keypath.KeyspaceResourceGroupSettingPath(100, "100")
	// Incomplete legacy settings must not create a default that masks a later repair.
	for _, ru := range []*rmpb.GroupRequestUnitSettings{nil, {}, {RU: &rmpb.TokenBucket{Tokens: 17}}} {
		invalid := &rmpb.ResourceGroup{Name: "100", Mode: rmpb.GroupMode_RUMode, RUSettings: ru}
		re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, invalid.Name, invalid))
		_, err := svc.GetResourceGroup(t.Context(), req)
		re.ErrorIs(err, errs.ErrInvalidGroup)
		re.Equal(mustMarshalResourceGroup(t, invalid), mustLoadGroupKey(t, store, legacyKey))
		re.Empty(mustLoadGroupKey(t, store, defaultKey))
		re.Nil(krgm.getTokenResourceGroup(keyspaceID, "100"))
	}

	legacyGroup := newTestResourceGroup("100", 5, 100, 0)
	legacyGroup.RUSettings.RU.Tokens = 17
	legacyGroup.RUStats = &rmpb.Consumption{RRU: 50}
	re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacyGroup.Name, legacyGroup))
	resp, err := svc.GetResourceGroup(t.Context(), req)
	re.NoError(err)
	re.Equal(uint32(5), resp.GetGroup().GetPriority())
	re.Zero(resp.GetGroup().GetRUSettings().GetRU().GetTokens())
	group := krgm.getTokenResourceGroup(keyspaceID, "100")
	re.Same(synthetic, group)
	re.Equal(float64(100), group.getFillRate())
	re.Equal(float64(5), group.Clone(true).RUConsumption.GetRRU())
	migrated := &rmpb.ResourceGroup{}
	re.NoError(proto.Unmarshal([]byte(mustLoadGroupKey(t, store, defaultKey)), migrated))
	re.Equal(DefaultResourceGroupName, migrated.GetName())
	re.Equal(resp.GetGroup().GetRUSettings(), migrated.GetRUSettings())
	re.Nil(migrated.GetRUStats())
	re.Equal(mustMarshalResourceGroup(t, legacyGroup), mustLoadGroupKey(t, store, legacyKey))
	re.Empty(mustLoadGroupKey(t, store, nativeKey))

	// An existing default takes precedence over subsequent legacy changes.
	legacyGroup.Priority = 9
	re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacyGroup.Name, legacyGroup))
	resp, err = svc.GetResourceGroup(t.Context(), req)
	re.NoError(err)
	re.Equal(uint32(5), resp.GetGroup().GetPriority())

	// An exact scoped name takes precedence even before its watch event arrives.
	nativeGroup := resp.GetGroup()
	nativeGroup.Priority = 10
	re.NoError(store.SaveResourceGroupSetting(100, nativeGroup.Name, nativeGroup))
	resp, err = svc.GetResourceGroup(t.Context(), req)
	re.NoError(err)
	re.Equal("100", resp.GetGroup().GetName())
	re.Equal(uint32(10), resp.GetGroup().GetPriority())
	re.Equal("100", krgm.getTokenResourceGroup(keyspaceID, "100").Name)

	// A lookup that began before a cache deletion must not publish the old group.
	beforeDelete, err := resolveResourceGroupSettings(t.Context(), store, 100, "100", krgm.writeRole)
	re.NoError(err)
	re.NoError(m.DeleteResourceGroup(100, nativeGroup.Name))
	re.Nil(krgm.cacheResolvedGroup("100", beforeDelete))
	re.Same(synthetic, krgm.getTokenResourceGroup(keyspaceID, "100"))

	rebuilds := logs.FilterMessage("rebuilt keyspace default resource group from legacy settings").All()
	re.Len(rebuilds, 1)
	re.Equal(map[string]any{
		"keyspace-id":          uint32(100),
		"legacy-settings-key":  legacyKey,
		"legacy-states-key":    keypath.KeyspaceResourceGroupStatePath(constant.NullKeyspaceID, legacyGroup.Name),
		"default-settings-key": defaultKey,
	}, rebuilds[0].ContextMap())
}

func TestCleanUpTicker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		m := prepareManager()

		ctx := t.Context()
		// Put a keyspace meta.
		keyspaceID := uint32(1)
		prepareKeyspaceName(ctx, re, m, &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: keyspaceID}}, "test_keyspace")
		// Insert two consumption records manually.
		m.metrics.consumptionRecordMap[consumptionRecordKey{
			keyspaceID: keyspaceID,
			groupName:  "test_group_1",
			ruType:     defaultTypeLabel,
		}] = time.Now().Add(-metricsCleanupTimeout * 2)
		m.metrics.consumptionRecordMap[consumptionRecordKey{
			keyspaceID: keyspaceID,
			groupName:  "test_group_2",
			ruType:     defaultTypeLabel,
		}] = time.Now().Add(-metricsCleanupTimeout / 2)
		// Start the background metrics flush loop.
		re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/mcs/resourcemanager/server/fastCleanupTicker", `return(true)`))
		defer func() {
			re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/mcs/resourcemanager/server/fastCleanupTicker"))
		}()
		err := m.Init(ctx)
		re.NoError(err)
		// Ensure the cleanup ticker is triggered.
		synctest.Sleep(200 * time.Millisecond)
		// Close the manager to avoid the data race.
		m.close()

		re.Len(m.metrics.consumptionRecordMap, 1)
		re.Contains(m.metrics.consumptionRecordMap, consumptionRecordKey{
			keyspaceID: keyspaceID,
			groupName:  "test_group_2",
			ruType:     defaultTypeLabel,
		})
		keyspaceName, err := m.getKeyspaceNameByID(ctx, keyspaceID)
		re.NoError(err)
		re.Equal("test_keyspace", keyspaceName)
	})
}

func TestKeyspaceServiceLimit(t *testing.T) {
	re := require.New(t)

	storage := storage.NewStorageWithMemoryBackend()
	m := NewManager[*mockConfigProvider](&mockConfigProvider{})
	m.storage = storage

	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)
	// Test the default service limit is 0.0.
	limiter := m.GetKeyspaceServiceLimiter(constant.NullKeyspaceID)
	re.NotNil(limiter)
	re.Equal(0.0, limiter.ServiceLimit)
	re.Equal(0.0, limiter.AvailableTokens)
	group := &rmpb.ResourceGroup{
		Name:     "test_group",
		Mode:     rmpb.GroupMode_RUMode,
		Priority: 5,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   100,
					BurstLimit: 200,
				},
			},
		},
		KeyspaceId: &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: 1}},
	}
	// Test the limiter of the non-existing keyspace is nil.
	limiter = m.GetKeyspaceServiceLimiter(group.KeyspaceId.GetValue())
	re.Nil(limiter)
	// Test the limiter of the newly created keyspace is 0.0.
	err = m.AddResourceGroup(group)
	re.NoError(err)
	limiter = m.GetKeyspaceServiceLimiter(1)
	re.Equal(0.0, limiter.ServiceLimit)
	re.Equal(0.0, limiter.AvailableTokens)
	// Test set the service limit of the keyspace.
	re.NoError(m.SetKeyspaceServiceLimit(1, 100.0))
	limiter = m.GetKeyspaceServiceLimiter(1)
	re.Equal(100.0, limiter.ServiceLimit)
	re.Equal(0.0, limiter.AvailableTokens) // When setting from 0 to positive, available tokens remain 0
	// Test set the service limit of the non-existing keyspace.
	limiter = m.GetKeyspaceServiceLimiter(2)
	re.Nil(limiter)
	re.NoError(m.SetKeyspaceServiceLimit(2, 100.0))
	limiter = m.GetKeyspaceServiceLimiter(2)
	re.Equal(100.0, limiter.ServiceLimit)
	re.Equal(0.0, limiter.AvailableTokens)
	// Ensure the keyspace resource group manager is initialized correctly.
	krgm := m.getKeyspaceResourceGroupManager(2)
	re.NotNil(krgm)
	re.Equal(uint32(2), krgm.keyspaceID)
	re.Equal(DefaultResourceGroupName, krgm.getMutableResourceGroup(DefaultResourceGroupName).Name)
}

func TestKeyspaceNameLookup(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)
	// Get the null keyspace ID by an empty name.
	idValue, err := m.GetKeyspaceIDByName(ctx, "")
	re.NoError(err)
	re.NotNil(idValue)
	re.Equal(constant.NullKeyspaceID, idValue.GetValue())
	// Get the non-existing keyspace ID by name.
	idValue, err = m.GetKeyspaceIDByName(ctx, "non-existing-keyspace")
	re.Error(err)
	re.Nil(idValue)
	// Get the null keyspace name.
	name, err := m.getKeyspaceNameByID(ctx, constant.NullKeyspaceID)
	re.NoError(err)
	re.Empty(name)
	// Get the non-existing keyspace name.
	name, err = m.getKeyspaceNameByID(ctx, 1)
	re.Error(err)
	re.Empty(name)
	// Get the keyspace ID by name first, then get the keyspace name by ID.
	prepareKeyspaceName(ctx, re, m, &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: 1}}, "test_keyspace")
	idValue, err = m.GetKeyspaceIDByName(ctx, "test_keyspace")
	re.NoError(err)
	re.NotNil(idValue)
	re.Equal(uint32(1), idValue.GetValue())
	name, err = m.getKeyspaceNameByID(ctx, 1)
	re.NoError(err)
	re.Equal("test_keyspace", name)
	// Get the keyspace name by ID first, then get the keyspace ID by name.
	prepareKeyspaceName(ctx, re, m, &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: 2}}, "test_keyspace_2")
	name, err = m.getKeyspaceNameByID(ctx, 2)
	re.NoError(err)
	re.Equal("test_keyspace_2", name)
	idValue, err = m.GetKeyspaceIDByName(ctx, "test_keyspace_2")
	re.NoError(err)
	re.NotNil(idValue)
	re.Equal(uint32(2), idValue.GetValue())
}

func TestResourceGroupPersistence(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	// Prepare the resource group and service limit.
	group := &rmpb.ResourceGroup{
		Name:       "test_group",
		Mode:       rmpb.GroupMode_RUMode,
		Priority:   5,
		KeyspaceId: &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: 1}},
	}
	err := m.AddResourceGroup(group)
	re.NoError(err)
	keyspaceID := ExtractKeyspaceID(group.KeyspaceId)
	re.NoError(m.SetKeyspaceServiceLimit(keyspaceID, 100.0))

	// Use the same storage to rebuild a manager.
	storage := m.storage
	m = NewManager[*mockConfigProvider](&mockConfigProvider{})
	m.storage = storage
	// Initialize the manager.
	ctx := t.Context()
	err = m.Init(ctx)
	re.NoError(err)
	// Check the resource group is loaded from the storage.
	rg, err := m.GetResourceGroup(keyspaceID, group.Name, true)
	re.NoError(err)
	re.NotNil(rg)
	re.Equal(group.Name, rg.Name)
	re.Equal(group.Mode, rg.Mode)
	re.Equal(group.Priority, rg.Priority)
	// Check the service limit is loaded from the storage.
	limiter := m.GetKeyspaceServiceLimiter(keyspaceID)
	re.NotNil(limiter)
	re.Equal(100.0, limiter.ServiceLimit)
	// Null keyspace ID should have a default zero service limit.
	limiter = m.GetKeyspaceServiceLimiter(constant.NullKeyspaceID)
	re.NotNil(limiter)
	re.Equal(0.0, limiter.ServiceLimit)
	// Non-existing keyspace should have a nil limiter.
	limiter = m.GetKeyspaceServiceLimiter(2)
	re.Nil(limiter)
}

func TestManagerMetadataWriteRoleGates(t *testing.T) {
	re := require.New(t)
	m := NewManager[*mockRoleConfigProvider](&mockRoleConfigProvider{
		role: ResourceGroupWriteRoleRMTokenOnly,
	})
	m.storage = storage.NewStorageWithMemoryBackend()
	ctx := t.Context()
	re.NoError(m.Init(ctx))
	re.Equal(ResourceGroupWriteRoleRMTokenOnly, m.GetWriteRole())

	group := &rmpb.ResourceGroup{
		Name: "test_group",
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 100}},
		},
	}
	re.ErrorIs(m.AddResourceGroup(group), errMetadataWriteDisabled)
	re.ErrorIs(m.ModifyResourceGroup(group), errMetadataWriteDisabled)
	re.ErrorIs(m.DeleteResourceGroup(constant.NullKeyspaceID, group.Name), errMetadataWriteDisabled)
	re.ErrorIs(m.UpdateControllerConfigItem("request-unit.read-base-cost", 1.0), errMetadataWriteDisabled)
	re.ErrorIs(m.SetKeyspaceServiceLimit(constant.NullKeyspaceID, 1.0), errMetadataWriteDisabled)
}

func TestKeyspaceResourceGroupManagerWriteRoleGates(t *testing.T) {
	re := require.New(t)
	memStorage := storage.NewStorageWithMemoryBackend()
	group := &rmpb.ResourceGroup{
		Name: "test_group",
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 100}},
		},
	}

	tokenOnlyKRGM := newKeyspaceResourceGroupManager(1, memStorage, ResourceGroupWriteRoleRMTokenOnly)
	re.NoError(tokenOnlyKRGM.addResourceGroup(group))
	modifiedGroup := &rmpb.ResourceGroup{
		Name: "test_group",
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 200}},
		},
	}
	re.ErrorIs(tokenOnlyKRGM.modifyResourceGroup(modifiedGroup), errMetadataWriteDisabled)
	re.Equal(float64(100), tokenOnlyKRGM.getResourceGroup(group.GetName(), false).getFillRate())
	re.ErrorIs(tokenOnlyKRGM.deleteResourceGroup(group.GetName()), errMetadataWriteDisabled)
	re.NotNil(tokenOnlyKRGM.getResourceGroup(group.GetName(), false))

	var tokenOnlySettingsCount int
	re.NoError(memStorage.LoadResourceGroupSettings(func(keyspaceID uint32, name, _ string) {
		if keyspaceID == tokenOnlyKRGM.keyspaceID && name == group.GetName() {
			tokenOnlySettingsCount++
		}
	}))
	var tokenOnlyStatesCount int
	re.NoError(memStorage.LoadResourceGroupStates(func(keyspaceID uint32, name, _ string) {
		if keyspaceID == tokenOnlyKRGM.keyspaceID && name == group.GetName() {
			tokenOnlyStatesCount++
		}
	}))
	re.Equal(0, tokenOnlySettingsCount)
	re.Equal(1, tokenOnlyStatesCount)

	metaOnlyKRGM := newKeyspaceResourceGroupManager(2, memStorage, ResourceGroupWriteRolePDMetaOnly)
	re.NoError(metaOnlyKRGM.addResourceGroup(group))
	metaOnlyKRGM.persistResourceGroupRunningState()

	var metaOnlySettingsCount int
	re.NoError(memStorage.LoadResourceGroupSettings(func(keyspaceID uint32, name, _ string) {
		if keyspaceID == metaOnlyKRGM.keyspaceID && name == group.GetName() {
			metaOnlySettingsCount++
		}
	}))
	var metaOnlyStatesCount int
	re.NoError(memStorage.LoadResourceGroupStates(func(keyspaceID uint32, name, _ string) {
		if keyspaceID == metaOnlyKRGM.keyspaceID && name == group.GetName() {
			metaOnlyStatesCount++
		}
	}))
	re.Equal(1, metaOnlySettingsCount)
	re.Equal(0, metaOnlyStatesCount)
}

func TestResourceGroupConsumptionPersistsAcrossReload(t *testing.T) {
	for _, keyspaceID := range []uint32{constant.NullKeyspaceID, 42} {
		for _, order := range []string{"same_snapshot", "settings_newer", "state_newer", "state_only"} {
			t.Run(strconv.FormatUint(uint64(keyspaceID), 10)+"/"+order, func(t *testing.T) {
				re := require.New(t)
				m := prepareManager()
				group := &rmpb.ResourceGroup{
					Name: "persisted-consumption", Mode: rmpb.GroupMode_RUMode,
					KeyspaceId: &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: keyspaceID}},
					RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 1000}}},
				}
				re.NoError(m.AddResourceGroup(group))
				rg, err := m.GetMutableResourceGroup(keyspaceID, group.Name)
				re.NoError(err)
				persistState := func() { m.getKeyspaceResourceGroupManager(keyspaceID).persistResourceGroupRunningState() }
				persistSettings := func() {
					// Normal metadata updates do not need to include RUStats.
					group.RUSettings.RU.Settings.FillRate++
					re.NoError(m.ModifyResourceGroup(group))
				}
				rg.UpdateRUConsumption(&rmpb.Consumption{RRU: 3})
				switch order {
				case "settings_newer":
					persistState()
				case "state_newer":
					persistSettings()
				}
				rg.UpdateRUConsumption(&rmpb.Consumption{RRU: 2})
				switch order {
				case "same_snapshot":
					persistSettings()
					persistState()
				case "settings_newer":
					persistSettings()
				case "state_newer", "state_only":
					persistState()
				}
				for range 2 {
					reloaded := prepareManager()
					reloaded.storage = m.storage
					re.NoError(reloaded.loadKeyspaceResourceGroups())
					actual, err := reloaded.GetResourceGroup(keyspaceID, group.Name, true)
					re.NoError(err)
					re.Equal(5.0, actual.RUConsumption.RRU)
					re.Empty(reloaded.ruCollector.Aggregate(), "loading cumulative API stats must not create metering records")
					m = reloaded
				}
			})
		}
	}
}
