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
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sasha-s/go-deadlock"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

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

type mockConfigProvider struct {
	bs.Server
	meteringWriter *metering.Writer
	startCallbacks []func()
}

func (*mockConfigProvider) GetControllerConfig() *ControllerConfig { return &ControllerConfig{} }

func (m *mockConfigProvider) GetMeteringWriter() *metering.Writer { return m.meteringWriter }

func (*mockConfigProvider) GetResourceGroupWriteRole() ResourceGroupWriteRole {
	return ResourceGroupWriteRoleLegacyAll
}

func (m *mockConfigProvider) AddStartCallback(callbacks ...func()) {
	m.startCallbacks = append(m.startCallbacks, callbacks...)
}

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

type testBasicServer struct{ client *clientv3.Client }

func (*testBasicServer) Name() string { return "test-rm" }

func (*testBasicServer) GetAddr() string { return "" }

func (*testBasicServer) Context() context.Context { return context.Background() }

func (*testBasicServer) Run() error { return nil }

func (*testBasicServer) Close() {}

func (*testBasicServer) GetServingUrls() []string { return nil }

func (s *testBasicServer) GetClient() *clientv3.Client { return s.client }

func (*testBasicServer) GetHTTPClient() *http.Client { return nil }

func (*testBasicServer) AddStartCallback(...func()) {}

func (*testBasicServer) IsServing() bool { return true }

func (*testBasicServer) AddServiceReadyCallback(...func(context.Context) error) {}

type fakeMetadataLoopWatcher struct {
	startWatchLoopFn func()
	waitLoadFn       func() error
	beforeLoadFn     func()
	afterLoadFn      func(bool)
}

func (w *fakeMetadataLoopWatcher) SetSnapshotCallbacks(before func(), after func(bool)) {
	w.beforeLoadFn, w.afterLoadFn = before, after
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

type cancelControllerConfigStorage struct {
	storage.Storage
	cancel context.CancelFunc
}

func (s cancelControllerConfigStorage) LoadControllerConfig() (string, error) {
	s.cancel()
	return s.Storage.LoadControllerConfig()
}

func (s failingControllerConfigStorage) SaveControllerConfig(any) error {
	return s.err
}

type cancelOnControllerConfigLoad struct {
	storage.Storage
	cancel context.CancelFunc
}

func (s cancelOnControllerConfigLoad) LoadControllerConfig() (string, error) {
	value, err := s.Storage.LoadControllerConfig()
	s.cancel()
	return value, err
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

	t.Run("skips_controller_config_load_when_context_is_canceled", func(t *testing.T) {
		re := require.New(t)
		m := prepareMetadataWatcherManager()
		// Leave the embedded storage nil so any unexpected load fails the test.
		m.storage = failingControllerConfigStorage{}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		re.ErrorIs(m.Init(ctx), context.Canceled)
	})

	t.Run("skips_controller_config_writeback_when_read_is_canceled", func(t *testing.T) {
		re := require.New(t)
		m := prepareMetadataWatcherManager()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		memStorage := storage.NewStorageWithMemoryBackend()
		re.NoError(memStorage.SaveControllerConfig(struct{}{}))
		m.storage = cancelOnControllerConfigLoad{Storage: memStorage, cancel: cancel}
		withMetadataLoopWatcherFactory(t, func(
			ctx context.Context, _ *sync.WaitGroup, _ *clientv3.Client, _, _ string,
			_ func([]*clientv3.Event) error, _, _ func(*mvccpb.KeyValue) error,
			_ func([]*clientv3.Event) error, _ bool,
		) metadataLoopWatcher {
			return &fakeMetadataLoopWatcher{waitLoadFn: ctx.Err}
		})

		re.ErrorIs(m.Init(ctx), context.Canceled)
		storedConfig, err := memStorage.LoadControllerConfig()
		re.NoError(err)
		re.Equal("{}", storedConfig)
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
		re.NoError(m.applyResourceGroupSettingFromRaw(101, other.Name, mustMarshalResourceGroup(t, other), 1, 0))
		// Both token attempts fail. The placeholder must still receive consumption.
		store.beforeCommit = func() error {
			store.beforeCommit = func() error { return context.DeadlineExceeded }
			return context.DeadlineExceeded
		}
		re.Nil(requestTestTokens(t, svc, DefaultResourceGroupName, 10))
		re.Equal(2, store.attempts)
		re.NoError(m.dispatchConsumption(1, other.Name, &rmpb.TokenBucketRequest{
			KeyspaceId: keyspaceIDValue(101), ConsumptionSinceLastRequest: &rmpb.Consumption{RRU: 7},
		}))
		// Block any attempt by the worker to initialize a group.
		ctx, cancel := context.WithCancel(t.Context())
		store.beforeCommit = func() error {
			<-ctx.Done()
			return ctx.Err()
		}
		term, err := m.metrics.beginTerm(ctx)
		re.NoError(err)
		m.wg.Add(1)
		go m.backgroundMetricsFlush(ctx, term, nil)
		defer m.wg.Wait()
		defer cancel()
		synctest.Wait()
		re.Equal(7.0, m.getKeyspaceResourceGroupManager(101).getResourceGroup(other.Name, true).RUConsumption.GetRRU())
		re.Equal(5.0, m.getKeyspaceResourceGroupManager(100).getResourceGroup(DefaultResourceGroupName, true).RUConsumption.GetRRU())
		re.Equal(2, store.attempts)
	})
}

// TestBackgroundMetricsFlushResetsRUTimeline pins that the RU timeline belongs
// to one leadership term: the published peaks stop being exposed and the term
// state is cleared once the flush loop exits.
func TestBackgroundMetricsFlushResetsRUTimeline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		const start = testTimelineStart
		m := newManagerBase(&ControllerConfig{}, ResourceGroupWriteRoleLegacyAll)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		term, err := m.metrics.beginTerm(ctx)
		re.NoError(err)
		m.wg.Add(1)
		go m.backgroundMetricsFlush(ctx, term, nil)
		synctest.Wait()

		timeline := m.metrics.ruTimeline
		timeline.since = start - 3600
		timeline.record(timelineReport(1, start, make([][2]float64, 60)), time.Unix(start+65, 0))
		timeline.flush(time.Unix(start+90, 0))
		re.Positive(promtestutil.CollectAndCount(ruPeakPerSec))

		cancel()
		m.wg.Wait()
		re.Zero(promtestutil.CollectAndCount(ruPeakPerSec))
		re.Empty(timeline.groups)
		re.Zero(timeline.since)
	})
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
	term, err := m.metrics.beginTerm(t.Context())
	re.NoError(err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	m.wg.Add(1)
	m.backgroundMetricsFlush(ctx, term, nil)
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

func TestDefaultInitFailure(t *testing.T) {
	const name = DefaultResourceGroupName
	for _, failure := range []string{"before_commit", "lost_response"} {
		for _, method := range []string{"get", "list", "modify", "token"} {
			t.Run(method+"_"+failure, func(t *testing.T) {
				re := require.New(t)
				svc, store := newCSETestService(t)
				m := svc.manager
				legacy := newTestResourceGroup("100", 5, 300, 600)
				re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacy.Name, legacy))
				re.NoError(m.applyServiceLimitFromRaw(100, "0"))
				krgm := m.getKeyspaceResourceGroupManager(100)
				live := krgm.getMutableResourceGroup(name)
				live.UpdateRUConsumption(&rmpb.Consumption{RRU: 5})
				var wantStored string
				if failure == "lost_response" {
					store.afterCommit = func(int64) error { return context.DeadlineExceeded }
					legacy.Name, legacy.KeyspaceId = name, keyspaceIDValue(100)
					wantStored = mustMarshalResourceGroup(t, legacy)
				} else {
					store.beforeCommit = func() error { return context.DeadlineExceeded }
				}
				patch := newTestResourceGroup(name, 7, 0, 0)
				patch.KeyspaceId = keyspaceIDValue(100)
				patch.RUSettings.RU = &rmpb.TokenBucket{Tokens: 11}
				switch method {
				case "token":
					re.Nil(krgm.getServingGroup(patch.KeyspaceId, "100"))
					grant := requestTestTokens(t, svc, DefaultResourceGroupName, 10)
					re.Equal(2, store.attempts, "one retry for the literal default")
					re.Equal(int64(600), grant.GetSettings().GetBurstLimit())
					re.Equal(300.0, live.getFillRate())
					return
				case "get":
					group, err := m.GetResourceGroup(100, name, false)
					re.ErrorIs(err, context.DeadlineExceeded)
					re.Nil(group)
				case "list":
					groups, err := m.GetResourceGroupList(100, false)
					re.ErrorIs(err, context.DeadlineExceeded)
					re.Nil(groups)
				case "modify":
					re.ErrorIs(m.ModifyResourceGroup(patch), context.DeadlineExceeded)
				}
				re.Equal(1, store.attempts, "no write after failed initialization")
				re.Zero(live.getRUToken())
				re.Equal(wantStored, mustLoadGroupKey(t, store, keypath.KeyspaceResourceGroupSettingPath(100, name)))
				re.NoError(m.ModifyResourceGroup(patch))
				re.Equal(300.0, live.getFillRate())
				re.Equal(11.0, live.getRUToken())
				re.Equal(5.0, live.RUConsumption.RRU)
			})
		}
	}
}

func TestModifyDefaultMissingSettings(t *testing.T) {
	re := require.New(t)
	svc, store := newCSETestService(t)
	m := svc.manager
	// The watcher can reserve an unscoped default without persisting it.
	legacy := newTestResourceGroup("100", 5, 300, 0)
	re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacy.Name, legacy))
	re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/settings/100"), Value: []byte(mustMarshalResourceGroup(t, legacy)), ModRevision: 1}))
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

func requestTestTokens(t *testing.T, svc *Service, name string, amount float64) *rmpb.TokenBucket {
	t.Helper()
	re := require.New(t)
	stream := &singleTokenStream{ctx: t.Context(), request: &rmpb.TokenBucketsRequest{
		ClientUniqueId: 1, TargetRequestPeriodMs: 1000,
		Requests: []*rmpb.TokenBucketRequest{{
			KeyspaceId:                  keyspaceIDValue(100),
			ResourceGroupName:           name,
			ConsumptionSinceLastRequest: &rmpb.Consumption{RRU: 5},
			Request: &rmpb.TokenBucketRequest_RuItems{RuItems: &rmpb.TokenBucketRequest_RequestRU{
				RequestRU: []*rmpb.RequestUnitItem{{Type: rmpb.RequestUnitType_RU, Value: amount}},
			}},
		}},
	}}
	re.NoError(svc.AcquireTokenBuckets(stream))
	re.Len(svc.manager.consumptionDispatcher, 1)
	results := stream.response.GetResponses()
	if len(results) == 0 {
		return nil
	}
	re.Len(results, 1)
	re.Equal(name, results[0].ResourceGroupName)
	re.Len(results[0].GrantedRUTokens, 1)
	return results[0].GrantedRUTokens[0].GetGrantedTokens()
}

func TestCSEDefaultWithUnconfiguredLegacyGroup(t *testing.T) {
	re := require.New(t)
	want := newDefaultResourceGroup().IntoProtoResourceGroup(100)
	for _, tokenFirst := range []bool{false, true} {
		svc, store := newCSETestService(t)
		re.NoError(svc.manager.AddResourceGroup(&rmpb.ResourceGroup{Name: "100", Mode: rmpb.GroupMode_RUMode}))
		re.NoError(store.SaveResourceGroupStates(100, want.Name, &GroupStates{RUConsumption: &rmpb.Consumption{RRU: 17}}))
		if tokenFirst {
			store.afterCommit = func(int64) error { return context.DeadlineExceeded }
			re.Equal(int64(UnlimitedBurstLimit), requestTestTokens(t, svc, DefaultResourceGroupName, 10).GetSettings().GetBurstLimit())
		}
		got := getCSETestGroup(t, svc, want.Name)
		re.Equal(want.RUSettings, got.RUSettings)
		re.Equal(17.0, got.RUStats.RRU)
		re.Equal(mustMarshalResourceGroup(t, want), mustLoadGroupKey(t, store, keypath.KeyspaceResourceGroupSettingPath(100, want.Name)))
	}
}

func TestRetryGroupLookupBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 125*time.Millisecond)
		defer cancel()
		var attempts []int64
		_, err := retryGroupLookup(ctx, func(context.Context) (*ResourceGroup, error) {
			attempts = append(attempts, time.Since(start).Milliseconds())
			re.LessOrEqual(len(attempts), 8, "retry loop did not back off")
			if len(attempts)%2 == 0 {
				return nil, nil // Invalidated before publication.
			}
			return nil, errs.ErrEtcdTxnConflict.FastGenByArgs()
		})
		re.ErrorIs(err, context.DeadlineExceeded)
		re.Equal(125*time.Millisecond, time.Since(start))
		re.Equal([]int64{0, 1, 3, 7, 15, 31, 63, 113}, attempts)
	})
}

func TestDefaultStateAfterSettingsWatch(t *testing.T) {
	const name = DefaultResourceGroupName
	for order, request := range map[string]string{
		"cold_alias": "100", "zero_grant": "100",
		"older_settings": name, "same_settings": name, "newer_settings": name,
	} {
		t.Run(order, func(t *testing.T) {
			re := require.New(t)
			svc, store := newCSETestService(t)
			m := svc.manager
			key := keypath.KeyspaceResourceGroupSettingPath(100, name)
			stateKey := keypath.KeyspaceResourceGroupStatePath(100, name)
			settings := newTestResourceGroup(name, 5, 300, 600)
			now := time.Now()
			state := &GroupStates{
				RU:            &GroupTokenBucketState{Tokens: 77, LastUpdate: &now, Initialized: true},
				RUConsumption: &rmpb.Consumption{RRU: 17},
			}
			re.NoError(store.SaveResourceGroupSetting(100, name, settings))
			re.NoError(store.SaveResourceGroupStates(100, name, state))
			if order != "cold_alias" {
				// Capture the old settings and publish them before the lookup returns.
				watched := mustReadGroupSettings(t, store, name)
				if order == "older_settings" {
					settings.Priority = 7
					re.NoError(store.SaveResourceGroupSetting(100, name, settings))
				}
				store.afterCommit = func(rev int64) error {
					krgm := m.getOrCreateKeyspaceResourceGroupManager(100, false)
					re.True(krgm.TryLock(), "initialization held the keyspace lock during I/O")
					krgm.Unlock()
					if order == "newer_settings" {
						settings.Priority = 7
						re.NoError(store.SaveResourceGroupSetting(100, name, settings))
						watched.group, watched.revision = settings, rev+1
					}
					re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte(key), Value: []byte(mustMarshalResourceGroup(t, watched.group)), ModRevision: watched.revision}))
					if order == "zero_grant" {
						grant := requestTestTokens(t, svc, request, 0)
						re.NotNil(grant)
						re.Zero(grant.Tokens)
					}
					return nil
				}
			}
			got := getCSETestGroup(t, svc, request)
			re.Equal(settings.Priority, got.Priority)
			re.Equal(77.0, got.RUSettings.RU.Tokens)
			re.Equal(17.0, got.RUStats.RRU)
			live := m.getKeyspaceResourceGroupManager(100).getServingGroup(keyspaceIDValue(100), "100")
			re.Equal(7.0, live.RequestRU(now, 7, 1000, 1, "", nil, nil, nil).GetGrantedTokens().GetTokens())
			live.UpdateRUConsumption(&rmpb.Consumption{RRU: 5})
			// Neither a later settings revision nor a state replay can undo the grant.
			settings.Priority = 9
			re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte(key), Value: []byte(mustMarshalResourceGroup(t, settings)), ModRevision: 9}))
			re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte(stateKey), Value: []byte(mustLoadGroupKey(t, store, stateKey)), ModRevision: 10}))
			re.NoError(store.Save(stateKey, "unreadable")) // A warm alias must not reload the checkpoint.
			got = getCSETestGroup(t, svc, "100")
			re.Equal(uint32(9), got.Priority)
			re.Equal(70.0, got.GetRUSettings().GetRU().GetTokens())
			re.Equal(22.0, got.GetRUStats().GetRRU())
		})
	}
}

func TestCSEGroupLookupOrder(t *testing.T) {
	re := require.New(t)
	want := newTestResourceGroup(DefaultResourceGroupName, 5, 300, 600)
	want.KeyspaceId = keyspaceIDValue(100)
	for _, first := range []string{"100", want.Name} {
		svc, store := newCSETestService(t)
		legacy := newTestResourceGroup("100", 5, 300, 600)
		legacy.RUSettings.RU.Tokens = 17
		legacy.RUStats = &rmpb.Consumption{RRU: 50}
		re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacy.Name, legacy))
		got := getCSETestGroup(t, svc, first)
		re.Equal(want.RUSettings, got.RUSettings)
		re.Zero(got.GetRUStats().GetRRU())
		re.Equal(mustMarshalResourceGroup(t, want), mustLoadGroupKey(t, store, keypath.KeyspaceResourceGroupSettingPath(100, want.Name)))
		re.Empty(mustLoadGroupKey(t, store, keypath.KeyspaceResourceGroupStatePath(100, want.Name)))

		// A cold lookup must prefer the persisted default over a changed legacy quota.
		legacy.Priority = 9
		re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacy.Name, legacy))
		cold, err := newMetadataWatcherTestManager(store).GetResourceGroup(100, want.Name, false)
		re.NoError(err)
		re.Equal(want.Priority, cold.Priority)
		re.Equal(want.Priority, getCSETestGroup(t, svc, "100").Priority)
	}
	re.False(isCSEGroupName(keyspaceIDValue(100), "0100"))
	re.False(isCSEGroupName(nil, strconv.FormatUint(uint64(constant.NullKeyspaceID), 10)))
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

	re.NoError(m.applyServiceLimitFromRaw(100, "1000"))
	krgm := m.getKeyspaceResourceGroupManager(100)
	synthetic := krgm.getMutableResourceGroup(DefaultResourceGroupName)
	synthetic.UpdateRUConsumption(&rmpb.Consumption{RRU: 5})
	re.Nil(krgm.getServingGroup(keyspaceID, "100"))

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
		re.Nil(krgm.getServingGroup(keyspaceID, "100"))
	}

	legacyGroup := newTestResourceGroup("100", 5, 100, 600)
	re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacyGroup.Name, legacyGroup))
	getCSETestGroup(t, svc, DefaultResourceGroupName)
	group := krgm.getServingGroup(keyspaceID, "100")
	re.Same(synthetic, group)
	re.Equal(float64(100), group.getFillRate())
	re.Equal(int64(600), group.getBurstLimit())
	re.Equal(5.0, group.RUConsumption.GetRRU())
	re.Equal(mustMarshalResourceGroup(t, legacyGroup), mustLoadGroupKey(t, store, legacyKey))
	re.Empty(mustLoadGroupKey(t, store, nativeKey))

	// An exact scoped name takes precedence even before its watch event arrives.
	nativeGroup := newTestResourceGroup("100", 10, 700, 600)
	re.NoError(store.SaveResourceGroupSetting(100, nativeGroup.Name, nativeGroup))
	re.Equal(uint32(10), getCSETestGroup(t, svc, "100").Priority)
	re.Equal("100", krgm.getServingGroup(keyspaceID, "100").Name)

	// A lookup that began before a cache deletion must not publish the old group.
	beforeDelete := mustReadGroupSettings(t, store, "100")
	re.NoError(m.DeleteResourceGroup(100, nativeGroup.Name))
	re.Nil(krgm.cacheResolvedGroup("100", beforeDelete))
	re.Same(synthetic, krgm.getServingGroup(keyspaceID, "100"))

	rebuilds := logs.FilterMessage("rebuilt keyspace default resource group from legacy settings").All()
	re.Len(rebuilds, 1)
	re.Equal(map[string]any{
		"keyspace-id":          uint32(100),
		"legacy-settings-key":  legacyKey,
		"legacy-states-key":    keypath.KeyspaceResourceGroupStatePath(constant.NullKeyspaceID, legacyGroup.Name),
		"default-settings-key": defaultKey,
	}, rebuilds[0].ContextMap())
}

func TestCleanUpMetrics(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	ctx := t.Context()
	// Put a keyspace meta.
	keyspaceID := uint32(1)
	prepareKeyspaceName(ctx, re, m, &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: keyspaceID}}, "test_keyspace")
	t.Cleanup(m.metrics.resetAll)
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
	const sharedGroup = "cleanup-shared-group"
	for _, background := range []bool{false, true} {
		updated := time.Now()
		if !background {
			updated = updated.Add(-metricsCleanupTimeout * 2)
		}
		m.metrics.recordConsumption(&consumptionItem{
			keyspaceID: keyspaceID, keyspaceName: "test_keyspace", resourceGroupName: sharedGroup,
			isBackground: background,
			Consumption:  &rmpb.Consumption{RRU: 1, ReadCrossAzTrafficBytes: 2},
		}, &ControllerConfig{}, updated)
	}
	gauge := m.metrics.getGaugeMetrics(keyspaceID, "test_keyspace", sharedGroup).availableRUCounter
	gauge.Set(3)
	m.cleanUpMetrics()

	re.Len(m.metrics.consumptionRecordMap, 2)
	re.Contains(m.metrics.consumptionRecordMap, consumptionRecordKey{
		keyspaceID: keyspaceID,
		groupName:  "test_group_2",
		ruType:     defaultTypeLabel,
	})
	keyspaceName, err := m.getKeyspaceNameByID(ctx, keyspaceID)
	re.NoError(err)
	re.Equal("test_keyspace", keyspaceName)
	re.Equal(4.0, promtestutil.ToFloat64(crossAZTrafficCost.WithLabelValues(sharedGroup, "read", keyspaceName)))
	re.Equal(3.0, promtestutil.ToFloat64(gauge))
	re.Contains(m.metrics.gaugeMetricsMap, metricsKey{keyspaceID, sharedGroup, ""})
	re.Contains(m.metrics.maxPerSecTrackerMap, trackerKey{keyspaceID, sharedGroup})
	activeRecord := consumptionRecordKey{keyspaceID, sharedGroup, backgroundTypeLabel}
	re.Contains(m.metrics.consumptionRecordMap, activeRecord)
	re.NotContains(m.metrics.consumptionRecordMap, consumptionRecordKey{keyspaceID, sharedGroup, defaultTypeLabel})
	m.metrics.consumptionRecordMap[activeRecord] = time.Now().Add(-metricsCleanupTimeout * 2)
	m.cleanUpMetrics()
	re.Len(m.metrics.consumptionRecordMap, 1)
	re.NotContains(m.metrics.counterMetricsMap, metricsKey{keyspaceID, sharedGroup, backgroundTypeLabel})
	re.NotContains(m.metrics.gaugeMetricsMap, metricsKey{keyspaceID, sharedGroup, ""})
	re.False(crossAZTrafficCost.DeleteLabelValues(sharedGroup, "read", keyspaceName), "expired shared series must be removed before its cached labels are discarded")

	const (
		reusedGroup = "cleanup-reused-labels"
		counterName = "cleanup-old-counter"
		nextName    = "cleanup-next-counter"
		gaugeName   = "cleanup-old-gauge"
		trackerName = "cleanup-old-tracker"
	)
	for _, name := range []string{counterName, nextName, gaugeName, trackerName} {
		t.Cleanup(func() {
			for _, ruType := range []string{defaultTypeLabel, backgroundTypeLabel, tiflashTypeLabel} {
				deleteLabelValues(name, reusedGroup, ruType)
			}
		})
	}
	for _, ruType := range []string{defaultTypeLabel, backgroundTypeLabel, tiflashTypeLabel} {
		name, updated := counterName, time.Now()
		switch ruType {
		case defaultTypeLabel:
			updated = updated.Add(-metricsCleanupTimeout * 2)
		case tiflashTypeLabel:
			name = nextName
		}
		m.metrics.recordConsumption(&consumptionItem{
			keyspaceID: keyspaceID, keyspaceName: name, resourceGroupName: reusedGroup,
			isBackground: ruType == backgroundTypeLabel,
			isTiFlash:    ruType == tiflashTypeLabel,
			Consumption:  &rmpb.Consumption{RRU: 1, ReadCrossAzTrafficBytes: 2},
		}, &ControllerConfig{}, updated)
	}
	// Populate gauge and tracker after consumption so their cached labels differ from counter labels.
	m.metrics.getGaugeMetrics(keyspaceID, gaugeName, reusedGroup).availableRUCounter.Set(3)
	m.metrics.getMaxPerSecTracker(keyspaceID, trackerName, reusedGroup).rruMaxMetrics.Set(4)
	hasSeries := func(name string) bool {
		families, err := prometheus.DefaultGatherer.Gather()
		re.NoError(err)
		for _, family := range families {
			for _, metric := range family.GetMetric() {
				for _, label := range metric.GetLabel() {
					if label.GetName() == keyspaceNameLabel && label.GetValue() == name {
						return true
					}
				}
			}
		}
		return false
	}
	m.cleanUpMetrics()
	re.False(readRequestUnitCost.DeleteLabelValues(reusedGroup, reusedGroup, defaultTypeLabel, counterName))
	re.Equal(4.0, promtestutil.ToFloat64(crossAZTrafficCost.WithLabelValues(reusedGroup, "read", counterName)))
	re.True(hasSeries(nextName))
	re.True(hasSeries(gaugeName))
	re.True(hasSeries(trackerName))

	m.metrics.consumptionRecordMap[consumptionRecordKey{keyspaceID, reusedGroup, backgroundTypeLabel}] = time.Now().Add(-metricsCleanupTimeout * 2)
	m.cleanUpMetrics()
	re.False(hasSeries(counterName), "discarding the last cache for a label must also remove its shared series")
	re.True(hasSeries(nextName))
	re.True(hasSeries(gaugeName))
	re.True(hasSeries(trackerName))

	m.metrics.consumptionRecordMap[consumptionRecordKey{keyspaceID, reusedGroup, tiflashTypeLabel}] = time.Now().Add(-metricsCleanupTimeout * 2)
	m.cleanUpMetrics()
	for _, name := range []string{counterName, nextName, gaugeName, trackerName} {
		re.False(hasSeries(name), "stale series under %s must be removed before its cached labels are discarded", name)
	}
}

func TestFlushResourceGroupMetricsDrainsLiveSlotEvents(t *testing.T) {
	re := require.New(t)
	const (
		keyspaceID   = uint32(10867)
		keyspaceName = "slot_metrics_keyspace"
		groupName    = "slot_metrics_group"
	)

	m := prepareManager()
	m.updateKeyspaceNameLookup(keyspaceID, keyspaceName)
	t.Cleanup(func() {
		m.metrics.cleanupAllMetrics(consumptionRecordKey{
			keyspaceID: keyspaceID,
			groupName:  groupName,
			ruType:     defaultTypeLabel,
		})
	})

	krgm := newKeyspaceResourceGroupManager(keyspaceID, m.storage)
	rg := &ResourceGroup{
		Name: groupName,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: NewRequestUnitSettings(groupName, &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{
				FillRate:   100,
				BurstLimit: 200,
			},
		}),
	}
	slot := newTokenSlot(1, time.Now())
	rg.RUSettings.RU.tokenSlots[1] = slot
	rg.RUSettings.RU.setSlotTokenCapacity(slot, -12.5)
	rg.RUSettings.RU.slotsCreated = 2
	rg.RUSettings.RU.slotsDeleted = 1
	rg.RUSettings.RU.slotsExpired = 3
	krgm.groups[groupName] = rg

	gm := m.metrics.getGaugeMetrics(keyspaceID, keyspaceName, groupName)
	m.flushResourceGroupMetrics(context.Background(), krgm)

	re.Equal(1.0, promtestutil.ToFloat64(gm.activeSlotCountGauge))
	re.Equal(12.5, promtestutil.ToFloat64(gm.tokenLoanGauge))
	re.Equal(2.0, promtestutil.ToFloat64(gm.slotCreatedCounter))
	re.Equal(1.0, promtestutil.ToFloat64(gm.slotDeletedCounter))
	re.Equal(3.0, promtestutil.ToFloat64(gm.slotExpiredCounter))

	created, deleted, expired := rg.DrainSlotEvents()
	re.Zero(created)
	re.Zero(deleted)
	re.Zero(expired)

	m.flushResourceGroupMetrics(context.Background(), krgm)

	re.Equal(2.0, promtestutil.ToFloat64(gm.slotCreatedCounter))
	re.Equal(1.0, promtestutil.ToFloat64(gm.slotDeletedCounter))
	re.Equal(3.0, promtestutil.ToFloat64(gm.slotExpiredCounter))
}

func TestUnresolvedKeyspaceConsumptionSkipsMetering(t *testing.T) {
	re := require.New(t)
	const (
		keyspaceID   = uint32(10880)
		resolvedName = "resolved_metering_keyspace"
		groupName    = "unresolved_metering_group"
	)
	fallbackName := fallbackKeyspaceName(keyspaceID)
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)

	ctx := t.Context()
	m.handleConsumption(ctx, &consumptionItem{
		keyspaceID:        keyspaceID,
		resourceGroupName: groupName,
		Consumption: &rmpb.Consumption{
			RRU: 15,
			WRU: 5,
		},
	})

	re.Empty(m.ruCollector.Aggregate())
	counter := m.metrics.getCounterMetrics(keyspaceID, fallbackName, groupName, defaultTypeLabel)
	re.Equal(15.0, promtestutil.ToFloat64(counter.RRUMetrics))
	re.Equal(5.0, promtestutil.ToFloat64(counter.WRUMetrics))

	prepareKeyspaceName(ctx, re, m, &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: keyspaceID}}, resolvedName)
	m.handleConsumption(ctx, &consumptionItem{
		keyspaceID:        keyspaceID,
		resourceGroupName: groupName,
		Consumption: &rmpb.Consumption{
			RRU: 12,
			WRU: 8,
		},
	})

	records := m.ruCollector.Aggregate()
	re.Len(records, 1)
	re.Equal(resolvedName, records[0][metering.DataClusterIDField])
	re.Equal(metering.NewRUValue(20.0), records[0][meteringDataOLTPRUField])
}

func TestCleanUpStaleGroupKeepsKeyspaceMetering(t *testing.T) {
	re := require.New(t)
	const (
		keyspaceID   = uint32(10881)
		keyspaceName = "metering_cleanup_keyspace"
		activeGroup  = "active_metering_group"
		staleGroup   = "stale_grant_only_group"
	)
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)

	ctx := t.Context()
	prepareKeyspaceName(ctx, re, m, &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: keyspaceID}}, keyspaceName)

	m.handleConsumption(ctx, &consumptionItem{
		keyspaceID:        keyspaceID,
		resourceGroupName: activeGroup,
		Consumption: &rmpb.Consumption{
			RRU: 30,
			WRU: 10,
		},
	})

	staleTime := time.Now().Add(-metricsCleanupTimeout - time.Second)
	rm := m.metrics.getRequestMetrics(m.metrics.currentTerm(), keyspaceID, keyspaceName, staleGroup, staleTime)
	rm.observe(requestMetricsObservation{grantedTokens: 5})

	m.cleanUpMetrics()

	m.metrics.mu.RLock()
	_, staleRequestExists := m.metrics.requestMetricsMap[requestMetricsKey{keyspaceID: keyspaceID, groupName: staleGroup}]
	_, staleRecordExists := m.metrics.consumptionRecordMap[consumptionRecordKey{
		keyspaceID: keyspaceID,
		groupName:  staleGroup,
		ruType:     defaultTypeLabel,
	}]
	_, activeRecordExists := m.metrics.consumptionRecordMap[consumptionRecordKey{
		keyspaceID: keyspaceID,
		groupName:  activeGroup,
		ruType:     defaultTypeLabel,
	}]
	m.metrics.mu.RUnlock()
	re.False(staleRequestExists)
	re.False(staleRecordExists)
	re.True(activeRecordExists)

	records := m.ruCollector.Aggregate()
	re.Len(records, 1)
	re.Equal(keyspaceName, records[0][metering.DataClusterIDField])
	re.Equal(metering.NewRUValue(40.0), records[0][meteringDataOLTPRUField])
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
	re.Equal("keyspace:1", m.getKeyspaceNameForMetrics(ctx, 1))
	re.Equal("keyspace:1", m.getCachedKeyspaceNameForMetrics(1))
	// Get the keyspace ID by name first, then get the keyspace name by ID.
	prepareKeyspaceName(ctx, re, m, &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: 1}}, "test_keyspace")
	idValue, err = m.GetKeyspaceIDByName(ctx, "test_keyspace")
	re.NoError(err)
	re.NotNil(idValue)
	re.Equal(uint32(1), idValue.GetValue())
	name, err = m.getKeyspaceNameByID(ctx, 1)
	re.NoError(err)
	re.Equal("test_keyspace", name)
	re.Equal("test_keyspace", m.getCachedKeyspaceNameForMetrics(1))
	re.Empty(m.getCachedKeyspaceNameForMetrics(constant.NullKeyspaceID))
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

func TestManagerMeteringRequiresWriter(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			re := require.New(t)
			provider := &mockConfigProvider{Server: &testBasicServer{}}
			if enabled {
				provider.meteringWriter = &metering.Writer{}
			}
			m := NewManager[*mockConfigProvider](provider)
			for _, callback := range provider.startCallbacks {
				callback()
			}
			m.storage = storage.NewStorageWithMemoryBackend()
			t.Cleanup(m.close)
			re.NoError(m.Init(t.Context()))
			re.NoError(m.dispatchConsumption(1, DefaultResourceGroupName, &rmpb.TokenBucketRequest{
				ResourceGroupName:           DefaultResourceGroupName,
				ConsumptionSinceLastRequest: &rmpb.Consumption{RRU: 10},
			}))
			testutil.Eventually(re, func() bool {
				return promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(DefaultResourceGroupName, DefaultResourceGroupName, defaultTypeLabel, "")) == 10
			})
			m.close()
			re.NoError(m.Init(t.Context()))
			m.close()
			re.Empty(m.metrics.consumptionRecordMap)
			if enabled {
				re.NotNil(m.ruCollector)
				re.Len(m.ruCollector.Aggregate(), 1, "leadership reset must preserve data awaiting the writer")
			} else if m.ruCollector != nil {
				re.Empty(m.ruCollector.Aggregate(), "reports must not accumulate without a writer after the expiry records are reset")
			}
		})
	}
}

func TestManagerInitResetsPreviousMetrics(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	const (
		keyspaceName = "reinit-metrics-keyspace"
		groupName    = "reinit-metrics-group"
		keyspaceID   = uint32(511)
	)
	t.Cleanup(func() {
		deleteLabelValues(keyspaceName, groupName, defaultTypeLabel)
		serviceLimit.DeleteLabelValues(keyspaceName)
	})
	t.Cleanup(m.close)
	hasReadRU := func() bool {
		return hasMetric("resource_manager_resource_unit_read_request_unit_sum", map[string]string{
			resourceGroupNameLabel: groupName, newResourceGroupNameLabel: groupName,
			typeLabel: defaultTypeLabel, keyspaceNameLabel: keyspaceName,
		})
	}
	hasServiceLimit := func() bool {
		return hasMetric("resource_manager_resource_unit_service_limit", map[string]string{keyspaceNameLabel: keyspaceName})
	}
	re.False(hasReadRU())
	re.False(hasServiceLimit())
	m.metrics.recordConsumption(&consumptionItem{
		keyspaceID:        keyspaceID,
		keyspaceName:      keyspaceName,
		resourceGroupName: groupName,
		Consumption:       &rmpb.Consumption{RRU: 1},
	}, &ControllerConfig{}, time.Now())
	m.metrics.setOrRemoveServiceLimitMetrics(keyspaceID, keyspaceName, 100)
	re.True(hasReadRU())
	re.True(hasServiceLimit())

	ctx := t.Context()
	re.NoError(m.Init(ctx))
	testutil.Eventually(re, func() bool {
		return !hasReadRU() && !hasServiceLimit()
	})
	m.close()

	re.Empty(m.metrics.consumptionRecordMap)
	re.Empty(m.metrics.counterMetricsMap)
	re.Empty(m.metrics.maxPerSecTrackerMap)
	re.Empty(m.metrics.requestMetricsMap)
	re.Empty(m.metrics.serviceLimitMetricsMap)
	re.Empty(m.metrics.seriesRefs)
	re.False(hasReadRU())
	re.False(hasServiceLimit())
}

func TestManagerInitRejectsCanceledContext(t *testing.T) {
	for _, phase := range []string{"before", "during-load"} {
		t.Run(phase, func(t *testing.T) {
			re := require.New(t)
			m := prepareManager()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			t.Cleanup(m.close)
			m.storage = cancelControllerConfigStorage{Storage: storage.NewStorageWithMemoryBackend(), cancel: cancel}
			if phase == "before" {
				cancel()
			}
			re.ErrorIs(m.Init(ctx), context.Canceled)
		})
	}
}

func TestMetricsResetOnStepDown(t *testing.T) {
	re := require.New(t)
	m := prepareManager()
	t.Cleanup(m.close)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const (
		keyspaceName = "step-down-keyspace"
		groupName    = "step-down-group"
		keyspaceID   = uint32(507)
	)
	keyspaceIDValue := &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: keyspaceID}}
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue, keyspaceName)
	m.updateKeyspaceNameLookup(keyspaceID, keyspaceName)
	t.Cleanup(func() {
		deleteLabelValues(keyspaceName, groupName, defaultTypeLabel)
		deleteLabelValues(keyspaceName, DefaultResourceGroupName, defaultTypeLabel)
		serviceLimit.DeleteLabelValues(keyspaceName)
	})

	re.NoError(m.Init(ctx))
	re.NoError(m.AddResourceGroup(&rmpb.ResourceGroup{
		Name:       groupName,
		Mode:       rmpb.GroupMode_RUMode,
		KeyspaceId: keyspaceIDValue,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 200}},
		},
	}))
	re.NoError(m.SetKeyspaceServiceLimit(keyspaceID, 100))
	rg, err := m.GetMutableResourceGroup(keyspaceID, groupName)
	re.NoError(err)
	re.NotNil(rg)
	now := time.Now()
	rm := m.metrics.getRequestMetrics(m.metrics.currentTerm(), keyspaceID, keyspaceName, groupName, now)
	re.NotNil(rg.RequestRU(now, 1000, 1000, 1, keyspaceName, nil, nil, rm))
	rm.observe(requestMetricsObservation{
		grantedTokens:   10,
		trickleTimeMs:   100,
		serviceLimited:  true,
		groupLimited:    true,
		serviceTrickled: true,
		groupTrickled:   true,
	})
	re.NoError(m.dispatchConsumption(1, groupName, &rmpb.TokenBucketRequest{
		KeyspaceId:                  keyspaceIDValue,
		ResourceGroupName:           groupName,
		ConsumptionSinceLastRequest: &rmpb.Consumption{RRU: 1},
	}))

	// Wait for both consumption and the periodic gauges in the live term.
	// Prometheus children are safe to inspect while the worker updates them.
	testutil.Eventually(re, func() bool {
		return promtestutil.ToFloat64(readRequestUnitCost.WithLabelValues(groupName, groupName, defaultTypeLabel, keyspaceName)) == 1 &&
			promtestutil.ToFloat64(serviceLimit.WithLabelValues(keyspaceName)) == 100 &&
			promtestutil.ToFloat64(resourceGroupConfigGauge.WithLabelValues(groupName, ruPerSecLabel, keyspaceName)) > 0 &&
			promtestutil.ToFloat64(activeSlotCountGauge.WithLabelValues(groupName, keyspaceName)) == 1 &&
			promtestutil.ToFloat64(slotEventsCounter.WithLabelValues(groupName, keyspaceName, slotCreatedEventLabel)) == 1
	})

	cancel()
	m.close()

	re.Empty(m.metrics.consumptionRecordMap)
	re.Empty(m.metrics.counterMetricsMap)
	re.Empty(m.metrics.gaugeMetricsMap)
	re.Empty(m.metrics.maxPerSecTrackerMap)
	re.Empty(m.metrics.requestMetricsMap)
	re.Empty(m.metrics.serviceLimitMetricsMap)
	re.Empty(m.metrics.seriesRefs)

	registry := prometheus.NewRegistry()
	registry.MustRegister(readRequestUnitCost, writeRequestUnitCost, availableRUCounter,
		resourceGroupConfigGauge, serviceLimit, readRequestUnitMaxPerSecCost, writeRequestUnitMaxPerSecCost,
		grantedTokensHistogram, activeSlotCountGauge, slotEventsCounter, tokenLoanGauge,
		trickleDurationHistogram, requestCauseCounter)
	families, err := registry.Gather()
	re.NoError(err)
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == keyspaceNameLabel {
					re.NotEqual(keyspaceName, label.GetValue(), "stale metric series: %s", family.GetName())
				}
			}
		}
	}
}

type blockingSaveStatesStorage struct {
	storage.Storage
	enteredOnce sync.Once
	entered     chan struct{}
	release     chan struct{}
}

func (s *blockingSaveStatesStorage) SaveResourceGroupStates(keyspaceID uint32, group string, obj any) error {
	s.enteredOnce.Do(func() { close(s.entered) })
	<-s.release
	return s.Storage.SaveResourceGroupStates(keyspaceID, group, obj)
}

func TestFlushResourceGroupMetricsDoesNotBlockOnPersist(t *testing.T) {
	re := require.New(t)
	const (
		keyspaceID   = uint32(10901)
		keyspaceName = "b1-flush-persist-ks"
	)
	blockingStorage := &blockingSaveStatesStorage{
		Storage: storage.NewStorageWithMemoryBackend(),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	m := prepareManager()
	m.storage = blockingStorage
	m.updateKeyspaceNameLookup(keyspaceID, keyspaceName)
	t.Cleanup(func() {
		m.metrics.resetAll()
		deleteLabelValues(keyspaceName, DefaultResourceGroupName, defaultTypeLabel)
	})

	krgm := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, true)
	persistDone := make(chan struct{})
	var releaseOnce sync.Once
	releaseSave := func() { releaseOnce.Do(func() { close(blockingStorage.release) }) }
	defer func() {
		releaseSave()
		<-persistDone
	}()

	go func() {
		defer close(persistDone)
		krgm.persistResourceGroupRunningState()
	}()

	select {
	case <-blockingStorage.entered:
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for persistResourceGroupRunningState to enter SaveResourceGroupStates")
	}

	flushDone := make(chan struct{})
	go func() {
		defer close(flushDone)
		m.flushResourceGroupMetrics(t.Context(), krgm)
	}()

	select {
	case <-flushDone:
	case <-time.After(5 * time.Second):
		re.FailNow("flushResourceGroupMetrics blocked while SaveResourceGroupStates was paused")
	}

	// Verify the persist call is still blocked and readers are not starved.
	select {
	case <-persistDone:
		re.FailNow("persistResourceGroupRunningState returned before SaveResourceGroupStates was released")
	default:
	}
	re.True(krgm.TryRLock())
	krgm.RUnlock()

	releaseSave()
	select {
	case <-persistDone:
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for persistResourceGroupRunningState to finish")
	}
}

func TestUnresolvedKeyspaceConsumptionSkipsGroupStats(t *testing.T) {
	re := require.New(t)
	const (
		keyspaceID   = uint32(10902)
		resolvedName = "m1-resolved-group-stats-ks"
		groupName    = "m1_unresolved_stats_group"
	)
	fallbackName := fallbackKeyspaceName(keyspaceID)
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)

	re.NoError(m.AddResourceGroup(&rmpb.ResourceGroup{
		Name:       groupName,
		Mode:       rmpb.GroupMode_RUMode,
		KeyspaceId: keyspaceIDValue(keyspaceID),
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 200}},
		},
	}))
	rg, err := m.GetMutableResourceGroup(keyspaceID, groupName)
	re.NoError(err)
	re.NotNil(rg)

	ctx := t.Context()
	m.handleConsumption(ctx, &consumptionItem{
		keyspaceID:        keyspaceID,
		resourceGroupName: groupName,
		Consumption:       &rmpb.Consumption{RRU: 15, WRU: 5},
	})

	counter := m.metrics.getCounterMetrics(keyspaceID, fallbackName, groupName, defaultTypeLabel)
	re.Equal(15.0, promtestutil.ToFloat64(counter.RRUMetrics))
	re.Equal(5.0, promtestutil.ToFloat64(counter.WRUMetrics))
	re.Empty(m.ruCollector.Aggregate())
	re.Zero(rg.RUConsumption.RRU)
	re.Zero(rg.RUConsumption.WRU)

	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(keyspaceID), resolvedName)
	m.handleConsumption(ctx, &consumptionItem{
		keyspaceID:        keyspaceID,
		resourceGroupName: groupName,
		Consumption:       &rmpb.Consumption{RRU: 12, WRU: 8},
	})
	re.Equal(12.0, rg.RUConsumption.RRU)
	re.Equal(8.0, rg.RUConsumption.WRU)
}

func TestFlushResourceGroupMetricsRebindsRUTimeline(t *testing.T) {
	re := require.New(t)
	const (
		keyspaceID   = uint32(10922)
		resolvedName = "m2-rebind-flush-ks"
		groupName    = "m2_rebind_flush_group"
		peakMetric   = "resource_manager_resource_unit_peak_per_second_rolling_60s"
	)
	fallbackName := fallbackKeyspaceName(keyspaceID)
	m := prepareManager()
	t.Cleanup(m.metrics.resetAll)

	re.NoError(m.AddResourceGroup(&rmpb.ResourceGroup{
		Name:       groupName,
		Mode:       rmpb.GroupMode_RUMode,
		KeyspaceId: keyspaceIDValue(keyspaceID),
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 200}},
		},
	}))
	krgm := m.getKeyspaceResourceGroupManager(keyspaceID)
	re.NotNil(krgm)

	nowSec := time.Now().Unix()
	m.metrics.ruTimeline.since = nowSec - 3600
	ctx := t.Context()
	m.handleConsumption(ctx, &consumptionItem{
		clientUniqueID:    1,
		keyspaceID:        keyspaceID,
		resourceGroupName: groupName,
		Consumption: &rmpb.Consumption{
			RRU: 9,
			RuBySecond: &rmpb.RUConsumptionBySecond{
				StartUnixSec: nowSec - 50,
				EndUnixSec:   nowSec - 49,
				Buckets:      []*rmpb.RUConsumptionBucket{{Rru: 9, Offset: 0}},
			},
		},
	})
	m.metrics.ruTimeline.flush(time.Unix(nowSec, 0))

	fallbackLabels := map[string]string{
		newResourceGroupNameLabel: groupName,
		keyspaceNameLabel:         fallbackName,
	}
	resolvedLabels := map[string]string{
		newResourceGroupNameLabel: groupName,
		keyspaceNameLabel:         resolvedName,
	}
	re.True(hasMetric(peakMetric, fallbackLabels))
	re.Equal(9.0, promtestutil.ToFloat64(ruPeakPerSec.WithLabelValues(groupName, fallbackName)))
	re.False(hasMetric(peakMetric, resolvedLabels))

	// Resolve the keyspace name and run periodic flush with no further RuBySecond report.
	prepareKeyspaceName(ctx, re, m, keyspaceIDValue(keyspaceID), resolvedName)
	m.flushResourceGroupMetrics(ctx, krgm)
	re.False(hasMetric(peakMetric, fallbackLabels))

	m.metrics.ruTimeline.flush(time.Unix(nowSec+1, 0))
	re.False(hasMetric(peakMetric, fallbackLabels))
	re.True(hasMetric(peakMetric, resolvedLabels))
	re.Equal(9.0, promtestutil.ToFloat64(ruPeakPerSec.WithLabelValues(groupName, resolvedName)))
}

func TestLateTokenRPCAfterEndTermDoesNotRecreateRequestMetrics(t *testing.T) {
	re := require.New(t)
	const (
		keyspaceID    = uint32(10941)
		keyspaceName  = "m5-late-rpc-ks"
		groupName     = "m5_late_rpc_group"
		grantedMetric = "resource_manager_server_granted_tokens"
	)
	svc, _ := newCSETestService(t)
	m := svc.manager
	m.updateKeyspaceNameLookup(keyspaceID, keyspaceName)
	t.Cleanup(func() {
		m.metrics.resetAll()
		deleteRequestMetricLabelValues(keyspaceName, groupName)
	})

	re.NoError(m.AddResourceGroup(&rmpb.ResourceGroup{
		Name:       groupName,
		Mode:       rmpb.GroupMode_RUMode,
		KeyspaceId: keyspaceIDValue(keyspaceID),
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 100, BurstLimit: 200}},
		},
	}))

	// End the current metric term before a late token RPC arrives.
	m.metrics.endTerm(m.metrics.currentTerm())
	re.Zero(m.metrics.currentTerm())

	stream := &singleTokenStream{
		ctx: t.Context(),
		request: &rmpb.TokenBucketsRequest{
			ClientUniqueId:        1,
			TargetRequestPeriodMs: 1000,
			Requests: []*rmpb.TokenBucketRequest{{
				KeyspaceId:        keyspaceIDValue(keyspaceID),
				ResourceGroupName: groupName,
				Request: &rmpb.TokenBucketRequest_RuItems{
					RuItems: &rmpb.TokenBucketRequest_RequestRU{
						RequestRU: []*rmpb.RequestUnitItem{{Type: rmpb.RequestUnitType_RU, Value: 10}},
					},
				},
			}},
		},
	}
	re.NoError(svc.AcquireTokenBuckets(stream))
	re.Len(stream.response.GetResponses(), 1)
	re.Len(stream.response.GetResponses()[0].GetGrantedRUTokens(), 1)
	re.Greater(stream.response.GetResponses()[0].GetGrantedRUTokens()[0].GetGrantedTokens().GetTokens(), 0.0)

	re.Empty(m.metrics.requestMetricsMap)
	re.Empty(m.metrics.consumptionRecordMap)
	re.Empty(m.metrics.seriesRefs)
	re.False(hasMetric(grantedMetric, map[string]string{
		newResourceGroupNameLabel: groupName,
		keyspaceNameLabel:         keyspaceName,
	}))

	// A flusher whose context is already canceled must end its own term and return immediately.
	term, err := m.metrics.beginTerm(t.Context())
	re.NoError(err)
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	m.wg.Add(1)
	m.backgroundMetricsFlush(canceledCtx, term, nil)
	re.Zero(m.metrics.currentTerm())
}
