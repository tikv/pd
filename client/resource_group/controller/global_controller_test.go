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

// Copyright 2023 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/metastorage"
	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/utils/testutil"
	"github.com/tikv/pd/client/resource_group/controller/metrics"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// MockResourceGroupProvider is a mock implementation of the ResourceGroupProvider interface.
type MockResourceGroupProvider struct {
	mock.Mock
}

func newMockResourceGroupProvider() *MockResourceGroupProvider {
	mockProvider := &MockResourceGroupProvider{}
	mockProvider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
	mockProvider.On("Watch", mock.Anything, mock.Anything, mock.Anything).Return(make(chan *metastorage.WatchResponse), nil)
	return mockProvider
}

func resourceGroupMetaKey(keyspaceID uint32, name string) []byte {
	if keyspaceID == constants.NullKeyspaceID {
		return []byte("resource_group/settings/" + name)
	}
	return fmt.Appendf(nil, "resource_group/keyspace/settings/%d/%s", keyspaceID, name)
}

func resourceGroupMetaResponse(t *testing.T, group *rmpb.ResourceGroup, revision int64) *meta_storagepb.GetResponse {
	t.Helper()
	resp := &meta_storagepb.GetResponse{Header: &meta_storagepb.ResponseHeader{Revision: revision}}
	if group != nil {
		value, err := proto.Marshal(group)
		require.NoError(t, err)
		resp.Kvs = []*meta_storagepb.KeyValue{{Value: value}}
	}
	return resp
}

func newResourceGroupTestController(t *testing.T, keyspaceID uint32, opts ...ResourceControlCreateOption) (*ResourceGroupsController, *MockResourceGroupProvider) {
	t.Helper()
	provider := &MockResourceGroupProvider{}
	provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
	controller, err := NewResourceGroupController(t.Context(), 1, provider, nil, keyspaceID, opts...)
	require.NoError(t, err)
	controller.loopCtx = t.Context()
	return controller, provider
}

func testResourceGroup(name string, priority uint32, fillRate uint64) *rmpb.ResourceGroup {
	return &rmpb.ResourceGroup{
		Name: name, Mode: rmpb.GroupMode_RUMode, Priority: priority,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: fillRate}},
		},
	}
}

func requireCachedGroup(t *testing.T, controller *ResourceGroupsController, name string) *groupCostController {
	t.Helper()
	gc, ok := controller.loadGroupController(name)
	require.True(t, ok, "resource group %q must be cached", name)
	return gc
}

func (m *MockResourceGroupProvider) GetResourceGroup(ctx context.Context, resourceGroupName string, opts ...pd.GetResourceGroupOption) (*rmpb.ResourceGroup, error) {
	var err error
	failpoint.Inject("gerResourceGroupError", func() {
		err = errors.New("fake get resource group error")
	})
	if err != nil {
		return nil, &errs.ErrClientGetResourceGroup{ResourceGroupName: resourceGroupName, Cause: err.Error(), Err: err}
	}

	args := m.Called(ctx, resourceGroupName, opts)
	var group *rmpb.ResourceGroup
	if ret := args.Get(0); ret != nil {
		group = ret.(*rmpb.ResourceGroup)
	}
	return group, args.Error(1)
}

func (m *MockResourceGroupProvider) ListResourceGroups(ctx context.Context, opts ...pd.GetResourceGroupOption) ([]*rmpb.ResourceGroup, error) {
	args := m.Called(ctx, opts)
	return args.Get(0).([]*rmpb.ResourceGroup), args.Error(1)
}

func (m *MockResourceGroupProvider) AddResourceGroup(ctx context.Context, metaGroup *rmpb.ResourceGroup) (string, error) {
	args := m.Called(ctx, metaGroup)
	return args.String(0), args.Error(1)
}

func (m *MockResourceGroupProvider) ModifyResourceGroup(ctx context.Context, metaGroup *rmpb.ResourceGroup) (string, error) {
	args := m.Called(ctx, metaGroup)
	return args.String(0), args.Error(1)
}

func (m *MockResourceGroupProvider) DeleteResourceGroup(ctx context.Context, resourceGroupName string) (string, error) {
	args := m.Called(ctx, resourceGroupName)
	return args.String(0), args.Error(1)
}

func (m *MockResourceGroupProvider) AcquireTokenBuckets(ctx context.Context, request *rmpb.TokenBucketsRequest) ([]*rmpb.TokenBucketResponse, error) {
	args := m.Called(ctx, request)
	return args.Get(0).([]*rmpb.TokenBucketResponse), args.Error(1)
}

func (m *MockResourceGroupProvider) LoadResourceGroups(ctx context.Context) ([]*rmpb.ResourceGroup, int64, error) {
	args := m.Called(ctx)
	return args.Get(0).([]*rmpb.ResourceGroup), args.Get(1).(int64), args.Error(2)
}

func (m *MockResourceGroupProvider) Watch(ctx context.Context, key []byte, opts ...opt.MetaStorageOption) (chan *metastorage.WatchResponse, error) {
	args := m.Called(ctx, key, opts)
	return args.Get(0).(chan *metastorage.WatchResponse), args.Error(1)
}

func (m *MockResourceGroupProvider) Get(ctx context.Context, key []byte, opts ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	args := m.Called(ctx, key, opts)
	if get, ok := args.Get(0).(func(context.Context, []byte, []opt.MetaStorageOption) (*meta_storagepb.GetResponse, error)); ok {
		return get(ctx, key, opts)
	}
	return args.Get(0).(*meta_storagepb.GetResponse), args.Error(1)
}

func (m *MockResourceGroupProvider) Put(ctx context.Context, key []byte, value []byte, opts ...opt.MetaStorageOption) (*meta_storagepb.PutResponse, error) {
	args := m.Called(ctx, key, value, opts)
	return args.Get(0).(*meta_storagepb.PutResponse), args.Error(1)
}

func mockResourceGroupSnapshot(t *testing.T, provider *MockResourceGroupProvider, keyspaceID uint32, groups []*rmpb.ResourceGroup, revision int64, err error) *mock.Call {
	t.Helper()
	resp := resourceGroupMetaResponse(t, nil, revision)
	for _, group := range groups {
		resp.Kvs = append(resp.Kvs, resourceGroupMetaResponse(t, group, revision).Kvs...)
	}
	return provider.On("Get", mock.Anything, pd.GroupSettingsPathPrefixBytes(keyspaceID), mock.Anything).Return(resp, err)
}

func reloadResourceGroupMeta(ctx context.Context, controller *ResourceGroupsController) error {
	snapshot, err := controller.loadResourceGroupSnapshot(ctx)
	if err != nil {
		return err
	}
	controller.applyResourceGroupSnapshot(snapshot)
	return nil
}

func TestResourceGroupRecoverySnapshot(t *testing.T) {
	for _, keyspaceID := range []uint32{constants.NullKeyspaceID, 1} {
		for _, scenario := range []string{"empty", "complete", "paged", "invalid"} {
			t.Run(fmt.Sprintf("%d/%s", keyspaceID, scenario), func(t *testing.T) {
				re := require.New(t)
				controller, provider := newResourceGroupTestController(t, keyspaceID)
				var page int
				prefix := pd.GroupSettingsPathPrefixBytes(keyspaceID)
				provider.On("Get", mock.Anything, mock.Anything, mock.Anything).Return(func(_ context.Context, key []byte, options []opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
					op := &opt.MetaStorageOp{}
					for _, option := range options {
						option(op)
					}
					expectedEnd := "resource_group/settingt"
					if keyspaceID == 1 {
						expectedEnd = "resource_group/keyspace/settings/10"
					}
					re.Equal(expectedEnd, string(op.RangeEnd))
					if page == 0 {
						re.Zero(op.Revision)
						re.Equal(prefix, key)
					} else {
						re.Equal(int64(10), op.Revision, "later pages must retain the first revision")
						re.Equal(string(resourceGroupMetaKey(keyspaceID, "g"))+"\x00", string(key))
					}
					if scenario == "paged" && op.Limit > 1 {
						return nil, status.Error(codes.ResourceExhausted, "snapshot page exceeds receive limit")
					}
					resp := resourceGroupMetaResponse(t, nil, 10+int64(page))
					if scenario != "empty" && page == 0 {
						resp = resourceGroupMetaResponse(t, testResourceGroup("g", 1, 1000), 10)
						resp.Kvs[0].Key = resourceGroupMetaKey(keyspaceID, "g")
						resp.More = scenario == "paged"
						if scenario == "invalid" {
							resp.Kvs[0].Value = []byte{0xff}
						}
					}
					if page == 1 {
						resp.Kvs = resourceGroupMetaResponse(t, testResourceGroup("h", 1, 1000), 11).Kvs
					}
					page++
					return resp, nil
				})
				groups, revision, err := controller.loadResourceGroups(t.Context())
				if scenario == "invalid" {
					re.Error(err, "an unreadable record must not become a successful deletion snapshot")
					return
				}
				re.NoError(err)
				re.Equal(int64(10), revision)
				if scenario == "empty" {
					re.Empty(groups)
				} else {
					re.Equal(testResourceGroup("g", 1, 1000), groups[0])
					if scenario == "paged" {
						re.Equal(testResourceGroup("h", 1, 1000), groups[1])
					} else {
						re.Len(groups, 1)
					}
				}
				if scenario == "paged" {
					re.Equal(2, page)
				}
			})
		}
	}
}

func TestWatchCompactionReloadsControllerState(t *testing.T) {
	for _, tc := range []struct {
		name            string
		failReload      bool
		overrideRU      bool
		emptyConfig     bool
		enableDegraded  bool
		blockedReload   string
		stopReload      bool
		uncachedDefault bool
		missingDefault  bool
		failDefault     bool
		replay          bool
	}{
		{name: "reload"},
		{name: "reload retry", failReload: true},
		{name: "custom RU", overrideRU: true},
		{name: "without server config", emptyConfig: true},
		{name: "enable degraded mode", enableDegraded: true},
		{name: "slow metadata", blockedReload: "metadata"},
		{name: "slow config", blockedReload: "config"},
		{name: "stop slow metadata", blockedReload: "metadata", stopReload: true},
		{name: "snapshot default", uncachedDefault: true},
		{name: "slow default", uncachedDefault: true, missingDefault: true, blockedReload: "default"},
		{name: "stop slow default", uncachedDefault: true, missingDefault: true, blockedReload: "default", stopReload: true},
		{name: "degraded default retry", uncachedDefault: true, missingDefault: true, failDefault: true},
		{name: "failed default with concurrent fill", uncachedDefault: true, missingDefault: true, failDefault: true, blockedReload: "default"},
		{name: "replayed metadata", replay: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				ctx := t.Context()
				provider := &MockResourceGroupProvider{}
				initial := DefaultConfig()
				if tc.blockedReload != "" {
					initial.DegradedModeWaitDuration = NewDuration(time.Second)
				}
				initialData, err := json.Marshal(initial)
				re.NoError(err)
				initialResponse := &meta_storagepb.GetResponse{
					Header: &meta_storagepb.ResponseHeader{Revision: 10},
					Kvs:    []*meta_storagepb.KeyValue{{Value: initialData}},
				}
				if tc.emptyConfig {
					initialResponse.Kvs = nil
				}
				provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(initialResponse, nil).Twice()
				updated := DefaultConfig()
				updated.RUVersionPolicy = &RUVersionPolicy{Default: 2}
				updated.RequestUnit.ReadBaseCost = 1.5
				if tc.enableDegraded {
					updated.DegradedModeWaitDuration = NewDuration(time.Second)
				}
				updatedData, err := json.Marshal(updated)
				re.NoError(err)
				reloadResponse := &meta_storagepb.GetResponse{
					Header: &meta_storagepb.ResponseHeader{Revision: 20},
					Kvs:    []*meta_storagepb.KeyValue{{Value: updatedData}},
				}
				expectedCost := RequestUnit(updated.RequestUnit.ReadBaseCost)
				expectedVersion := RUVersion(2)
				if tc.emptyConfig {
					reloadResponse.Kvs = nil
					expectedCost = RequestUnit(initial.RequestUnit.ReadBaseCost)
					expectedVersion = DefaultRUVersion
				}
				reloadStarted, releaseReload := make(chan struct{}), make(chan struct{})
				unblockReload := sync.OnceFunc(func() { close(releaseReload) })
				defer unblockReload()
				blockReload := func(args mock.Arguments) {
					close(reloadStarted)
					select {
					case <-releaseReload:
					case <-args.Get(0).(context.Context).Done():
					}
				}
				configReload := provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(reloadResponse, nil).Once()
				if tc.blockedReload == "config" {
					configReload.Run(blockReload)
				}
				provider.On("AcquireTokenBuckets", mock.Anything, mock.Anything).Return([]*rmpb.TokenBucketResponse(nil), nil)
				group := func(name string, priority uint32) *rmpb.ResourceGroup {
					return testResourceGroup(name, priority, 1000000)
				}
				var requestUnitConfig *RequestUnitConfig
				if tc.overrideRU {
					customRU := DefaultRequestUnitConfig()
					customRU.ReadBaseCost = 42.5
					requestUnitConfig = &customRU
					expectedCost = 42.5
				}
				retryDefault := tc.failDefault && tc.blockedReload == ""
				var options []ResourceControlCreateOption
				if tc.failDefault {
					options = append(options, WithDegradedRUSettings(group(defaultResourceGroupName, 0).RUSettings))
				}
				controller, err := NewResourceGroupController(ctx, 1, provider, requestUnitConfig, constants.NullKeyspaceID, options...)
				re.NoError(err)
				if requestUnitConfig != nil {
					re.Equal(expectedCost, controller.GetConfig().ReadBaseCost)
					requestUnitConfig.ReadBaseCost = 99
				}
				for _, name := range []string{defaultResourceGroupName, "changed", "deleted", "deleted-too", "revived", "already-deleted"} {
					if tc.uncachedDefault && name == defaultResourceGroupName {
						continue
					}
					provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, name), mock.Anything).Return(resourceGroupMetaResponse(t, group(name, 1), 10), nil)
					cached, err := controller.tryGetResourceGroupController(ctx, name, false)
					re.NoError(err)
					if name == "revived" {
						cached.tombstone.Store(true)
					}
					if name == "already-deleted" {
						cached.tombstone.Store(true)
						cached.addRUConsumption(&rmpb.Consumption{RRU: 17})
					}
				}
				if tc.failReload {
					mockResourceGroupSnapshot(t, provider, controller.keyspaceID, nil, 0, errors.New("snapshot unavailable")).Once()
				}
				groups := []*rmpb.ResourceGroup{group("changed", 8), group("revived", 8), group("uncached", 8)}
				if !tc.missingDefault {
					groups = append(groups, group(defaultResourceGroupName, 1))
				} else {
					defaultResponse := resourceGroupMetaResponse(t, group(defaultResourceGroupName, 1), 21)
					var defaultErr error
					if tc.failDefault {
						defaultErr = status.Error(codes.Unavailable, "default metadata unavailable")
					}

					defaultReload := provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).
						Return(defaultResponse, defaultErr).Once()
					if tc.blockedReload == "default" {
						defaultReload.Run(blockReload)
					}
					if retryDefault {
						provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).
							Return(defaultResponse, nil).Once()
					}
				}
				metaReload := mockResourceGroupSnapshot(t, provider, controller.keyspaceID, groups, 20, nil).Once()
				if retryDefault {
					metaReload.Twice()
				}
				if tc.blockedReload == "metadata" {
					metaReload.Run(blockReload)
				}
				prefix := pd.GroupSettingsPathPrefixBytes(constants.NullKeyspaceID)
				watch := func(key []byte, revision int64) chan *metastorage.WatchResponse {
					ch := make(chan *metastorage.WatchResponse, 1)
					provider.On("Watch", mock.Anything, key, mock.MatchedBy(func(options []opt.MetaStorageOption) bool {
						op := &opt.MetaStorageOp{}
						for _, option := range options {
							option(op)
						}
						return op.Revision == revision
					})).Return(ch, nil).Once()
					return ch
				}
				meta, configs := watch(prefix, 0), watch(pd.ControllerConfigPathPrefixBytes, 10)
				nextMeta, nextConfigs := watch(prefix, 21), watch(pd.ControllerConfigPathPrefixBytes, 21)
				controller.Start(ctx)
				defer func() {
					unblockReload()
					synctest.Wait()
					re.NoError(controller.Stop())
				}()
				synctest.Wait()
				meta <- &metastorage.WatchResponse{CompactRevision: 15}
				configs <- &metastorage.WatchResponse{CompactRevision: 15}
				close(meta)
				close(configs)
				synctest.Wait()
				time.Sleep(watchRetryInterval)
				synctest.Wait()
				if tc.blockedReload != "" {
					select {
					case <-reloadStarted:
					default:
						t.Fatal("reconnect reload did not start")
					}
					if tc.stopReload {
						re.NoError(controller.Stop())
						re.True(controller.groupMetaMu.TryAcquire(math.MaxInt64), "shutdown must release snapshot publication access")
						controller.groupMetaMu.Release(math.MaxInt64)
						return
					}
					if tc.blockedReload == "default" {
						provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).
							Return(resourceGroupMetaResponse(t, group(defaultResourceGroupName, 8), 22), nil).Once()
						_, err := controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
						re.NoError(err)
						provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "after-snapshot"), mock.Anything).
							Return(resourceGroupMetaResponse(t, group("after-snapshot", 8), 21), nil).Once()
						lookupDone := make(chan error, 1)
						go func() {
							_, err := controller.tryGetResourceGroupController(ctx, "after-snapshot", false)
							lookupDone <- err
						}()
						synctest.Wait()
						select {
						case err := <-lookupDone:
							re.NoError(err)
						default:
							t.Error("default metadata reads must not block cache publication")
						}
					}
					cached := requireCachedGroup(t, controller, "changed")
					cached.initialRequestCompleted.Store(false)
					select {
					case controller.tokenResponseChan <- []*rmpb.TokenBucketResponse{{ResourceGroupName: "changed"}}:
					default:
						t.Fatal("token responses must apply before the reload finishes")
					}
					synctest.Wait()
					re.True(cached.initialRequestCompleted.Load(), "token responses must apply before the reload finishes")
					re.False(controller.IsDegraded())
					controller.lowTokenNotifyChan <- notifyMsg{}
					synctest.Wait()
					re.Empty(controller.lowTokenNotifyChan, "low-token notifications must be handled during reload")
					time.Sleep(time.Second)
					synctest.Wait()
					re.True(controller.IsDegraded(), "response deadlines must fire before the reload finishes")
					unblockReload()
					synctest.Wait()
				}
				if retryDefault {
					_, cached := controller.loadGroupController(defaultResourceGroupName)
					re.False(cached, "synthetic degraded defaults must remain uncached")
				}
				if tc.failReload || retryDefault {
					cached := requireCachedGroup(t, controller, "changed")
					re.Equal(uint32(1), cached.getMeta().Priority, "failed snapshots must preserve cached state")
					time.Sleep(watchRetryInterval)
					synctest.Wait()
				}
				for _, name := range []string{"changed", "revived"} {
					cached := requireCachedGroup(t, controller, name)
					re.Equal(uint32(8), cached.getMeta().Priority)
					re.False(cached.tombstone.Load())
				}
				for _, name := range []string{"deleted", "deleted-too"} {
					deleted := requireCachedGroup(t, controller, name)
					re.True(deleted.tombstone.Load())
					if tc.blockedReload == "default" {
						re.Equal(uint32(8), deleted.getMeta().Priority, "tombstones must use the concurrent default cache fill")
					}
				}
				defaultGC := requireCachedGroup(t, controller, defaultResourceGroupName)
				if retryDefault {
					re.Equal(uint32(1), defaultGC.getMeta().Priority, "retry must restore the real default metadata")
				}
				controller.tokenResponseChan <- []*rmpb.TokenBucketResponse{{ResourceGroupName: defaultResourceGroupName}}
				synctest.Wait()
				re.True(defaultGC.initialRequestCompleted.Load(), "default token responses must have a cached destination")
				alreadyDeleted := requireCachedGroup(t, controller, "already-deleted")
				re.True(alreadyDeleted.tombstone.Load())
				alreadyDeleted.mu.Lock()
				pendingRRU := alreadyDeleted.mu.consumption.RRU
				alreadyDeleted.mu.Unlock()
				re.Equal(float64(17), pendingRRU, "snapshot reload must preserve unreported tombstone consumption")
				_, ok := controller.loadGroupController("uncached")
				re.False(ok, "snapshot reload must preserve lazy cache population")
				re.Equal(expectedVersion, controller.GetRUVersion())
				re.Equal(expectedCost, controller.GetConfig().ReadBaseCost)
				if tc.replay {
					// A cache miss can see the recreated group before the resumed watch
					// delivers the create/delete/recreate history after snapshot 20.
					provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "created"), mock.Anything).
						Return(resourceGroupMetaResponse(t, group("created", 8), 23), nil).Once()
					created, err := controller.tryGetResourceGroupController(ctx, "created", false)
					re.NoError(err)
					controller.ReportConsumption("created", &rmpb.Consumption{RRU: 17})
					oldData, err := proto.Marshal(group("created", 1))
					re.NoError(err)
					newData, err := proto.Marshal(group("created", 8))
					re.NoError(err)
					for _, event := range []*meta_storagepb.Event{
						{Type: meta_storagepb.Event_PUT, Kv: &meta_storagepb.KeyValue{Value: oldData, ModRevision: 21}},
						{Type: meta_storagepb.Event_DELETE, Kv: &meta_storagepb.KeyValue{ModRevision: 22}, PrevKv: &meta_storagepb.KeyValue{Value: oldData}},
						{Type: meta_storagepb.Event_PUT, Kv: &meta_storagepb.KeyValue{Value: newData, ModRevision: 23}},
					} {
						nextMeta <- &metastorage.WatchResponse{Events: []*meta_storagepb.Event{event}}
						synctest.Wait()
						cached := requireCachedGroup(t, controller, "created")
						if cached != created {
							t.Error("replay must preserve the newer controller and its counters")
						}
						if priority := cached.getMeta().Priority; priority != 8 {
							t.Errorf("replay must preserve newer metadata: priority %d, want 8", priority)
						}
						if consumption := cached.mu.consumption.RRU; consumption != 17 {
							t.Errorf("replay must preserve unreported consumption: RRU %v, want 17", consumption)
						}
					}
					deletion := &metastorage.WatchResponse{Events: []*meta_storagepb.Event{{
						Type: meta_storagepb.Event_DELETE, Kv: &meta_storagepb.KeyValue{ModRevision: 24}, PrevKv: &meta_storagepb.KeyValue{Value: newData},
					}}}
					nextMeta <- deletion
					synctest.Wait()
					tombstone := requireCachedGroup(t, controller, "created")
					re.True(tombstone.tombstone.Load(), "a newer delete must still apply")
					controller.ReportConsumption("created", &rmpb.Consumption{RRU: 5})
					nextMeta <- deletion
					synctest.Wait()
					cached := requireCachedGroup(t, controller, "created")
					re.Same(tombstone, cached, "duplicate deletes must preserve tombstone consumption")
					re.Equal(float64(5), cached.mu.consumption.RRU)
				}
				if tc.enableDegraded {
					time.Sleep(defaultTargetPeriod)
					synctest.Wait()
				}
				data, err := proto.Marshal(group("changed", 16))
				re.NoError(err)
				nextMeta <- &metastorage.WatchResponse{Events: []*meta_storagepb.Event{{
					Type: meta_storagepb.Event_PUT, Kv: &meta_storagepb.KeyValue{Value: data, ModRevision: 21},
				}}}
				synctest.Wait()
				cached := requireCachedGroup(t, controller, "changed")
				re.Equal(uint32(16), cached.getMeta().Priority, "updates after the snapshot must still apply")
				nextConfigs <- &metastorage.WatchResponse{Events: []*meta_storagepb.Event{{
					Type: meta_storagepb.Event_PUT, Kv: &meta_storagepb.KeyValue{Value: updatedData, ModRevision: 21},
				}}}
				synctest.Wait()
				if !tc.overrideRU {
					expectedCost = RequestUnit(updated.RequestUnit.ReadBaseCost)
				}
				re.Equal(expectedCost, controller.GetConfig().ReadBaseCost)
				re.Equal(RUVersion(2), controller.GetRUVersion())
				provider.AssertExpectations(t)
			})
		})
	}
}

func TestSendTokenBucketRequestsStopsWhenContextIsCanceled(t *testing.T) {
	defer goleak.VerifyNone(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	mockProvider := newMockResourceGroupProvider()
	called := make(chan struct{})
	var response []*rmpb.TokenBucketResponse
	mockProvider.On("AcquireTokenBuckets", mock.Anything, mock.Anything).
		Run(func(mock.Arguments) { close(called) }).
		Return(response, context.Canceled).
		Once()
	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
	require.NoError(t, err)
	// Make a plain send block so the canceled context is the only exit path.
	controller.tokenResponseChan <- nil
	controller.sendTokenBucketRequests(ctx, nil, nil, FromLowRU, notifyMsg{})
	select {
	case <-called:
	case <-time.After(time.Second):
		t.Fatal("AcquireTokenBuckets was not called")
	}
}

func TestControllerWithTwoGroupRequestConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		re.NoError(failpoint.Enable("github.com/tikv/pd/client/resource_group/controller/triggerPeriodicReport", fmt.Sprintf("return(\"%s\")", defaultResourceGroupName)))
		re.NoError(failpoint.Enable("github.com/tikv/pd/client/resource_group/controller/triggerLowRUReport", fmt.Sprintf("return(\"%s\")", "test-group")))
		defer func() {
			re.NoError(failpoint.Disable("github.com/tikv/pd/client/resource_group/controller/triggerPeriodicReport"))
			re.NoError(failpoint.Disable("github.com/tikv/pd/client/resource_group/controller/triggerLowRUReport"))
		}()

		mockProvider := newMockResourceGroupProvider()
		controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
		re.NoError(err)
		controller.Start(ctx)

		defaultResourceGroup := &rmpb.ResourceGroup{Name: defaultResourceGroupName, Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
		testResourceGroup := &rmpb.ResourceGroup{Name: "test-group", Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).Return(resourceGroupMetaResponse(t, defaultResourceGroup, 10), nil)
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).Return(resourceGroupMetaResponse(t, testResourceGroup, 10), nil)

		c1, err := controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
		re.NoError(err)
		re.Equal(defaultResourceGroup, c1.meta)

		c2, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.Equal(testResourceGroup, c2.meta)

		// test report ru consumption
		var totalConsumption rmpb.Consumption
		c2.mu.Lock()
		totalConsumption = *c2.mu.consumption
		c2.mu.Unlock()
		delta := &rmpb.Consumption{
			RRU:                      1.0,
			WRU:                      2.0,
			ReadBytes:                10,
			WriteBytes:               20,
			TotalCpuTimeMs:           30.0,
			SqlLayerCpuTimeMs:        40.0,
			KvReadRpcCount:           50,
			KvWriteRpcCount:          60,
			ReadCrossAzTrafficBytes:  100,
			WriteCrossAzTrafficBytes: 200,
		}
		controller.ReportConsumption("test-group", delta)
		// check the consumption
		c2.mu.Lock()
		add(&totalConsumption, delta)
		require.Equal(t, c2.mu.consumption, &totalConsumption)
		c2.mu.Unlock()

		controller.ReportRUV2Consumption("test-group", 3.0, 4.0, 5.0)
		c2.mu.Lock()
		totalConsumption.TikvRUV2 += 3.0
		totalConsumption.TidbRUV2 += 4.0
		totalConsumption.TiflashRUV2 += 5.0
		require.Equal(t, c2.mu.consumption, &totalConsumption)
		c2.mu.Unlock()

		// test report with unknown group
		controller.ReportConsumption("unknown-name", delta)
		controller.ReportRUV2Consumption("unknown-name", 1.0, 1.0, 1.0)

		var expectResp []*rmpb.TokenBucketResponse
		recTestGroupAcquireTokenRequest := make(chan bool)
		mockProvider.On("AcquireTokenBuckets", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			request := args.Get(1).(*rmpb.TokenBucketsRequest)
			var responses []*rmpb.TokenBucketResponse
			for _, req := range request.Requests {
				if req.ResourceGroupName == defaultResourceGroupName {
					// no response the default group request, that's mean `len(c.run.currentRequests) != 0` always.
					select {
					case <-ctx.Done():
						return
					case <-time.After(100 * time.Second):
					}
					responses = append(responses, &rmpb.TokenBucketResponse{
						ResourceGroupName: defaultResourceGroupName,
						GrantedRUTokens: []*rmpb.GrantedRUTokenBucket{
							{
								GrantedTokens: &rmpb.TokenBucket{
									Tokens: 100000,
								},
							},
						},
					})
				} else {
					responses = append(responses, &rmpb.TokenBucketResponse{
						ResourceGroupName: req.ResourceGroupName,
						GrantedRUTokens: []*rmpb.GrantedRUTokenBucket{
							{
								GrantedTokens: &rmpb.TokenBucket{
									Tokens: 100000,
								},
							},
						},
					})
				}
			}
			// receive test-group request
			if len(request.Requests) == 1 && request.Requests[0].ResourceGroupName == "test-group" {
				recTestGroupAcquireTokenRequest <- true
			}
			expectResp = responses
		}).Return(expectResp, nil)
		// wait default group request token by PeriodicReport.
		synctest.Sleep(2 * time.Second)
		counter := c2.run.requestUnitTokens
		counter.limiter.mu.Lock()
		counter.limiter.notify()
		counter.limiter.mu.Unlock()
		select {
		case res := <-recTestGroupAcquireTokenRequest:
			re.True(res)
		case <-time.After(5 * time.Second):
			re.Fail("timeout")
		}
	})
}

func TestTryGetController(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	mockProvider := newMockResourceGroupProvider()
	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
	re.NoError(err)
	controller.Start(ctx)

	defaultResourceGroup := &rmpb.ResourceGroup{Name: defaultResourceGroupName, Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
	testResourceGroup := &rmpb.ResourceGroup{Name: "test-group", Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
	mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).Return(resourceGroupMetaResponse(t, defaultResourceGroup, 10), nil)
	mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).Return(resourceGroupMetaResponse(t, testResourceGroup, 10), nil)
	mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group-non-existent"), mock.Anything).Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), nil)

	gc, err := controller.tryGetResourceGroupController(ctx, "test-group-non-existent", false)
	re.Error(err)
	re.Nil(gc)
	gc, err = controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
	re.NoError(err)
	re.Equal(defaultResourceGroup, gc.getMeta())
	gc, err = controller.tryGetResourceGroupController(ctx, "test-group", false)
	re.NoError(err)
	re.Equal(testResourceGroup, gc.getMeta())
	requestInfo, responseInfo := NewTestRequestInfo(true, 1, 1, AccessCrossZone), NewTestResponseInfo(1, time.Millisecond, true)
	_, _, _, _, err = controller.OnRequestWait(ctx, "test-group", requestInfo)
	re.NoError(err)
	consumption, err := controller.OnResponse("test-group", requestInfo, responseInfo)
	re.NoError(err)
	re.NotEmpty(consumption)
	// Mark the tombstone manually to test the fallback case.
	gc, err = controller.tryGetResourceGroupController(ctx, "test-group", false)
	re.NoError(err)
	re.NotNil(gc)
	controller.tombstoneGroupCostController("test-group", 0)
	gc, err = controller.tryGetResourceGroupController(ctx, "test-group", false)
	re.Error(err)
	re.Nil(gc)
	gc, err = controller.tryGetResourceGroupController(ctx, "test-group", true)
	re.NoError(err)
	re.Equal(defaultResourceGroup, gc.getMeta())
	_, _, _, _, err = controller.OnRequestWait(ctx, "test-group", requestInfo)
	re.NoError(err)
	consumption, err = controller.OnResponse("test-group", requestInfo, responseInfo)
	re.NoError(err)
	re.NotEmpty(consumption)
	// Test the default group protection.
	gc, err = controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
	re.NoError(err)
	re.Equal(defaultResourceGroup, gc.getMeta())
	controller.tombstoneGroupCostController(defaultResourceGroupName, 0)
	gc, err = controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
	re.NoError(err)
	re.Equal(defaultResourceGroup, gc.getMeta())
	gc, err = controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, true)
	re.NoError(err)
	re.Equal(defaultResourceGroup, gc.getMeta())
	_, _, _, _, err = controller.OnRequestWait(ctx, defaultResourceGroupName, requestInfo)
	re.NoError(err)
	consumption, err = controller.OnResponse(defaultResourceGroupName, requestInfo, responseInfo)
	re.NoError(err)
	re.NotEmpty(consumption)
}

func TestTryGetControllerConcurrentCreation(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	mockProvider := newMockResourceGroupProvider()
	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID, WithMaxWaitDuration(5*time.Second))
	re.NoError(err)
	const callers = 32
	var fetched sync.WaitGroup
	fetched.Add(callers)
	group := &rmpb.ResourceGroup{Name: "test-group", Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
	// Every caller misses the cache before any of them stores a controller.
	mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
		Run(func(mock.Arguments) {
			fetched.Done()
			fetched.Wait()
		}).
		Return(resourceGroupMetaResponse(t, group, 10), nil)

	configUpdated := make(chan struct{})
	go func() {
		fetched.Wait()
		controller.applyConfig(DefaultConfig())
		close(configUpdated)
	}()
	results := make(chan *groupCostController, callers)
	for range callers {
		go func() {
			gc, _ := controller.tryGetResourceGroupController(ctx, "test-group", false)
			results <- gc
		}()
	}
	gcs := make([]*groupCostController, 0, callers)
	for range callers {
		gcs = append(gcs, <-results)
	}
	<-configUpdated
	// A caller that loses the race must use the registered controller, or
	// what it records is never reported.
	registered, ok := controller.loadGroupController("test-group")
	re.True(ok)
	for _, gc := range gcs {
		re.Same(registered, gc)
		re.Equal(5*time.Second, gc.mainCfg.LTBMaxWaitDuration)
	}
}

func TestTryGetControllerDuringSnapshotReload(t *testing.T) {
	for _, tc := range []struct {
		name    string
		deleted bool
		cached  bool
	}{
		{name: "updated"},
		{name: "deleted", deleted: true},
		{name: "cached-deleted", deleted: true, cached: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			controller, provider := newResourceGroupTestController(t, constants.NullKeyspaceID)
			group := func(priority uint32) *rmpb.ResourceGroup {
				return testResourceGroup("g", priority, 1000)
			}
			started, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "g"), mock.Anything).Run(func(mock.Arguments) {
				close(started)
				<-release
			}).Return(resourceGroupMetaResponse(t, group(1), 10), nil).Once()
			if tc.cached {
				provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "g"), mock.Anything).Return(resourceGroupMetaResponse(t, group(1), 10), nil).Once()
				defaultGroup := group(1)
				defaultGroup.Name = defaultResourceGroupName
				provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).Return(resourceGroupMetaResponse(t, defaultGroup, 20), nil)
			}
			var current *rmpb.ResourceGroup
			if !tc.deleted {
				current = group(8)
			}
			var snapshot []*rmpb.ResourceGroup
			if current != nil {
				snapshot = append(snapshot, current)
			}
			mockResourceGroupSnapshot(t, provider, controller.keyspaceID, snapshot, 20, nil)
			provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "g"), mock.Anything).Return(resourceGroupMetaResponse(t, current, 20), nil)
			result := make(chan error, 1)
			go func() {
				_, err := controller.tryGetResourceGroupController(ctx, "g", false)
				result <- err
			}()
			<-started
			if tc.cached {
				_, err := controller.tryGetResourceGroupController(ctx, "g", false)
				re.NoError(err)
			}
			re.NoError(reloadResourceGroupMeta(ctx, controller))
			unblock()
			err := <-result
			cached, ok := controller.loadGroupController("g")
			if tc.deleted {
				re.Error(err)
				re.Equal(tc.cached, ok, "a deleted group must not be resurrected by an older read")
				if tc.cached {
					re.True(cached.tombstone.Load())
				}
			} else {
				re.NoError(err)
				re.True(ok)
				re.Equal(uint32(8), cached.getMeta().Priority)
			}
		})
	}
}

func TestTryGetControllerAfterSnapshotReload(t *testing.T) {
	for _, keyspaceID := range []uint32{constants.NullKeyspaceID, 7} {
		for _, state := range []string{"deleted", "updated", "created"} {
			t.Run(fmt.Sprintf("keyspace=%d/%s", keyspaceID, state), func(t *testing.T) {
				re := require.New(t)
				ctx := t.Context()
				controller, provider := newResourceGroupTestController(t, keyspaceID)
				group := testResourceGroup("g", 8, 1000)
				stale := proto.Clone(group).(*rmpb.ResourceGroup)
				stale.Priority = 1
				var snapshot []*rmpb.ResourceGroup
				if state == "updated" {
					snapshot = append(snapshot, group)
				}
				if state == "created" {
					stale = nil
				}
				// The standalone RM has not yet applied the snapshot's metadata changes.
				provider.On("GetResourceGroup", mock.Anything, "g", mock.Anything).Return(stale, nil).Maybe()
				mockResourceGroupSnapshot(t, provider, controller.keyspaceID, snapshot, 20, nil).Once()
				re.NoError(reloadResourceGroupMeta(ctx, controller))
				if state == "deleted" {
					group = nil
				}
				stored := group
				if stored != nil {
					stored = proto.Clone(group).(*rmpb.ResourceGroup)
					stored.RUStats = &rmpb.Consumption{RRU: 17}
				}
				provider.On("Get", mock.Anything, resourceGroupMetaKey(keyspaceID, "g"), mock.Anything).
					Return(resourceGroupMetaResponse(t, stored, 21), nil).Once()
				gc, err := controller.tryGetResourceGroupController(ctx, "g", false)
				if state == "deleted" {
					re.Error(err)
					re.Nil(gc)
					_, cached := controller.loadGroupController("g")
					re.False(cached, "a deleted uncached group must not be resurrected by the RM's stale cache")
				} else {
					re.NoError(err)
					re.Equal(group, gc.getMeta())
					cached, err := controller.tryGetResourceGroupController(ctx, "g", false)
					re.NoError(err)
					re.Same(gc, cached)
				}
				provider.AssertNotCalled(t, "GetResourceGroup", mock.Anything, "g", mock.Anything)
				provider.AssertExpectations(t)
			})
		}
	}
}

func TestTryGetControllerCancellationDuringSnapshotReload(t *testing.T) {
	for _, degraded := range []bool{false, true} {
		t.Run(fmt.Sprintf("degraded=%t", degraded), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				ctx := t.Context()
				group := testResourceGroup("g", 0, 1000)
				controller, provider := newResourceGroupTestController(t, constants.NullKeyspaceID, WithDegradedRUSettings(group.RUSettings))
				cachedGroup := proto.Clone(group).(*rmpb.ResourceGroup)
				cachedGroup.Name = "cached"
				cached, err := newGroupCostController(cachedGroup, controller.clientUniqueID, controller.GetConfig(), controller.lowTokenNotifyChan, controller.tokenBucketUpdateChan)
				re.NoError(err)
				controller.groupsController.Store("cached", cached)
				var fetchErr error
				if degraded {
					fetchErr = status.Error(codes.Unavailable, "metadata unavailable")
				}
				provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "g"), mock.Anything).
					Return(resourceGroupMetaResponse(t, group, 21), fetchErr).Once()
				// Keep the cached group in the snapshot so reconciliation does not remove it.
				snapshotReady, releaseSnapshot := make(chan struct{}), make(chan struct{})
				mockResourceGroupSnapshot(t, provider, controller.keyspaceID, []*rmpb.ResourceGroup{cachedGroup}, 20, nil).Run(func(mock.Arguments) {
					close(snapshotReady)
					<-releaseSnapshot
				}).Once()
				reloaded := make(chan error, 1)
				go func() {
					err := reloadResourceGroupMeta(ctx, controller)
					reloaded <- err
				}()
				finishReload := sync.OnceFunc(func() {
					close(releaseSnapshot)
					re.NoError(<-reloaded)
				})
				defer finishReload()
				<-snapshotReady
				lookupCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				lookupDone := make(chan error, 1)
				go func() {
					_, err := controller.tryGetResourceGroupController(lookupCtx, "g", false)
					lookupDone <- err
				}()
				synctest.Wait()
				re.Empty(lookupDone, "lookup must be waiting for publication access")
				cancel()
				synctest.Wait()
				select {
				case err := <-lookupDone:
					re.ErrorIs(err, context.Canceled)
				default:
					t.Error("canceled lookup must return before the snapshot is released")
				}
				gc, err := controller.tryGetResourceGroupController(lookupCtx, "cached", false)
				re.NoError(err)
				re.Same(cached, gc)
				finishReload()
				_, ok := controller.loadGroupController("g")
				re.False(ok, "canceled lookups must not publish a controller")
			})
		})
	}
}

func TestSnapshotReloadPreservesConcurrentGroupConsumption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()
		controller, provider := newResourceGroupTestController(t, constants.NullKeyspaceID)
		for _, name := range []string{"deleted", "created", defaultResourceGroupName} {
			group := testResourceGroup(name, 0, 1000)
			revision := int64(21)
			if name == "deleted" {
				revision = 19
			}
			provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, name), mock.Anything).Return(resourceGroupMetaResponse(t, group, revision), nil).Once()
		}
		_, err := controller.GetResourceGroup("deleted")
		re.NoError(err)

		snapshotReady, releaseSnapshot := make(chan struct{}), make(chan struct{})
		mockResourceGroupSnapshot(t, provider, controller.keyspaceID, nil, 20, nil).Run(func(mock.Arguments) {
			close(snapshotReady)
			<-releaseSnapshot
		}).Once()
		reloaded := make(chan error, 1)
		go func() {
			err := reloadResourceGroupMeta(ctx, controller)
			reloaded <- err
		}()
		<-snapshotReady

		// This group was created after the snapshot revision and must survive its application.
		lookupDone := make(chan error, 1)
		go func() {
			_, err := controller.GetResourceGroup("created")
			if err == nil {
				controller.ReportConsumption("created", &rmpb.Consumption{RRU: 17})
			}
			lookupDone <- err
		}()
		// Wait until the lookup is blocked on metadata access, rather than merely scheduled.
		synctest.Wait()
		// A cache miss cannot publish while the snapshot is being acquired.
		var published bool
		select {
		case err = <-lookupDone:
			published = true
		default:
		}
		close(releaseSnapshot)
		re.NoError(<-reloaded)
		if !published {
			err = <-lookupDone
		}
		re.NoError(err)
		re.False(published, "snapshot acquisition must exclude cache publication")
		gc := requireCachedGroup(t, controller, "created")
		re.Equal(float64(17), gc.mu.consumption.RRU)
		_, err = controller.GetResourceGroup("created")
		re.NoError(err)
		deleted := requireCachedGroup(t, controller, "deleted")
		re.True(deleted.tombstone.Load(), "deletion must also work when the default group was not cached")
	})
}

func TestCleanUpResourceGroupJudgesWholeInterval(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	mockProvider := newMockResourceGroupProvider()
	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, 0)
	re.NoError(err)

	newGroup := func(name string) *rmpb.ResourceGroup {
		return &rmpb.ResourceGroup{Name: name, Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
	}
	for _, name := range []string{defaultResourceGroupName, "bursty", "idle", "deleted"} {
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, name), mock.Anything).Return(resourceGroupMetaResponse(t, newGroup(name), 10), nil)
		_, err = controller.tryGetResourceGroupController(ctx, name, false)
		re.NoError(err)
	}
	controller.tombstoneGroupCostController("deleted", 0)

	requestInfo, responseInfo := NewTestRequestInfo(true, 1, 1, AccessCrossZone), NewTestResponseInfo(1, time.Millisecond, true)
	consume := func(name string) {
		gc, err := controller.tryGetResourceGroupController(ctx, name, true)
		re.NoError(err)
		_, _, _, _, err = gc.onRequestWaitImpl(ctx, requestInfo)
		re.NoError(err)
		_, err = gc.onResponseImpl(requestInfo, responseInfo)
		re.NoError(err)
	}
	// cleanUpAfterIdleSecond simulates a cleanup pass that sees no consumption since the last state update.
	cleanUpAfterIdleSecond := func() {
		controller.executeOnAllGroups((*groupCostController).updateRunState)
		controller.cleanUpResourceGroup()
	}
	exists := func(name string) bool {
		_, ok := controller.loadGroupController(name)
		return ok
	}

	// The bursty group consumes during every cleanup interval, the tombstone only during the first one.
	consume("bursty")
	consume("deleted")
	cleanUpAfterIdleSecond()
	re.True(exists("bursty"))
	re.True(exists("idle"))
	re.True(exists("deleted"))

	consume("bursty")
	cleanUpAfterIdleSecond()
	re.True(exists("bursty"))
	re.False(exists("idle"))
	re.False(exists("deleted"))

	// The bursty group is deleted after two cleanup intervals without consumption.
	cleanUpAfterIdleSecond()
	re.True(exists("bursty"))
	cleanUpAfterIdleSecond()
	re.False(exists("bursty"))
}

func TestCleanupResourceGroupMetrics(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	mockProvider := newMockResourceGroupProvider()
	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
	re.NoError(err)

	testResourceGroup := &rmpb.ResourceGroup{
		Name: "cleanup-group",
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{FillRate: 1000},
			},
		},
	}
	mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "cleanup-group"), mock.Anything).Return(resourceGroupMetaResponse(t, testResourceGroup, 10), nil)

	gc, err := controller.tryGetResourceGroupController(ctx, "cleanup-group", false)
	re.NoError(err)
	re.NotNil(gc)

	metrics.ResourceGroupStatusGauge.WithLabelValues("cleanup-group", "cleanup-group").Set(1)
	metrics.TokenConsumedHistogram.WithLabelValues("cleanup-group").Observe(1)
	metrics.TokenConsumedByTypeCounter.WithLabelValues("cleanup-group", "rru", chargeDirection).Add(1)
	metrics.TokenConsumedByTypeCounter.WithLabelValues("cleanup-group", "rru", refundDirection).Add(1)
	metrics.TokenConsumedByTypeCounter.WithLabelValues("cleanup-group", "wru", chargeDirection).Add(1)
	metrics.TokenConsumedByTypeCounter.WithLabelValues("cleanup-group", "wru", refundDirection).Add(1)
	metrics.TokenBalanceGauge.WithLabelValues("cleanup-group").Set(1)
	metrics.FillRateGauge.WithLabelValues("cleanup-group").Set(1)
	metrics.BurstLimitGauge.WithLabelValues("cleanup-group").Set(1)
	metrics.AvgRUPerSecGauge.WithLabelValues("cleanup-group").Set(1)
	metrics.DemandRUPerSecGauge.WithLabelValues("cleanup-group").Set(1)
	metrics.ActualGrantTokensCounter.WithLabelValues("cleanup-group").Add(1)
	metrics.ThrottledGauge.WithLabelValues("cleanup-group").Set(1)
	metrics.ReadByteCost.WithLabelValues("cleanup-group").Add(1)
	metrics.WriteByteCost.WithLabelValues("cleanup-group", chargeDirection).Add(1)
	metrics.WriteByteCost.WithLabelValues("cleanup-group", refundDirection).Add(1)
	metrics.KVCPUCost.WithLabelValues("cleanup-group").Add(1)
	metrics.SQLCPUCost.WithLabelValues("cleanup-group").Add(1)

	gc.inactive = true
	controller.cleanUpResourceGroup()

	re.False(metrics.ResourceGroupStatusGauge.DeleteLabelValues("cleanup-group", "cleanup-group"))
	re.False(metrics.TokenConsumedHistogram.DeleteLabelValues("cleanup-group"))
	re.False(metrics.TokenConsumedByTypeCounter.DeleteLabelValues("cleanup-group", "rru", chargeDirection))
	re.False(metrics.TokenConsumedByTypeCounter.DeleteLabelValues("cleanup-group", "rru", refundDirection))
	re.False(metrics.TokenConsumedByTypeCounter.DeleteLabelValues("cleanup-group", "wru", chargeDirection))
	re.False(metrics.TokenConsumedByTypeCounter.DeleteLabelValues("cleanup-group", "wru", refundDirection))
	re.False(metrics.TokenBalanceGauge.DeleteLabelValues("cleanup-group"))
	re.False(metrics.FillRateGauge.DeleteLabelValues("cleanup-group"))
	re.False(metrics.BurstLimitGauge.DeleteLabelValues("cleanup-group"))
	re.False(metrics.AvgRUPerSecGauge.DeleteLabelValues("cleanup-group"))
	re.False(metrics.DemandRUPerSecGauge.DeleteLabelValues("cleanup-group"))
	re.False(metrics.ActualGrantTokensCounter.DeleteLabelValues("cleanup-group"))
	re.False(metrics.ThrottledGauge.DeleteLabelValues("cleanup-group"))
	re.False(metrics.ReadByteCost.DeleteLabelValues("cleanup-group"))
	re.False(metrics.WriteByteCost.DeleteLabelValues("cleanup-group", chargeDirection))
	re.False(metrics.WriteByteCost.DeleteLabelValues("cleanup-group", refundDirection))
	re.False(metrics.KVCPUCost.DeleteLabelValues("cleanup-group"))
	re.False(metrics.SQLCPUCost.DeleteLabelValues("cleanup-group"))
}

func TestTombstoneMetricsDoNotOverwriteDefault(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	mockProvider := newMockResourceGroupProvider()
	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
	re.NoError(err)

	defaultGroup := &rmpb.ResourceGroup{
		Name: defaultResourceGroupName,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{FillRate: 1000, BurstLimit: 0},
			},
		},
	}
	targetName := "tombstone-metrics-group"
	targetGroup := &rmpb.ResourceGroup{
		Name: targetName,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{FillRate: 500, BurstLimit: 0},
			},
		},
	}
	mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).Return(resourceGroupMetaResponse(t, defaultGroup, 10), nil)
	mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, targetName), mock.Anything).Return(resourceGroupMetaResponse(t, targetGroup, 10), nil)

	defaultGC, err := controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
	re.NoError(err)
	_, err = controller.tryGetResourceGroupController(ctx, targetName, false)
	re.NoError(err)

	// Give the live default group distinct gauge values: non-default token balance,
	// positive demand RU/s, and throttled=1.
	defaultCounter := defaultGC.run.requestUnitTokens
	defaultCounter.limiter.Reconfigure(time.Now(), tokenBucketReconfigureArgs{
		newTokens:   123,
		newFillRate: 1000,
		newBurst:    0,
	})
	defaultGC.isThrottled.Store(true)
	defaultGC.observeDemand(&rmpb.Consumption{RRU: 200})
	now := time.Now()
	defaultCounter.avgLastTime = now.Add(-time.Second)
	defaultCounter.demandAvgLastTime = now.Add(-time.Second)
	defaultGC.updateRunState()
	defaultGC.updateAvgRequestResourcePerSec()

	defaultBalanceBefore := promtestutil.ToFloat64(metrics.TokenBalanceGauge.WithLabelValues(defaultResourceGroupName))
	defaultDemandBefore := promtestutil.ToFloat64(metrics.DemandRUPerSecGauge.WithLabelValues(defaultResourceGroupName))
	defaultThrottledBefore := promtestutil.ToFloat64(metrics.ThrottledGauge.WithLabelValues(defaultResourceGroupName))
	re.Greater(defaultDemandBefore, 0.0)
	re.Equal(1.0, defaultThrottledBefore)

	// Tombstone the deleted group and run its periodic state/rate updates.
	controller.tombstoneGroupCostController(targetName, 0)
	tombstoneGC, ok := controller.loadGroupController(targetName)
	re.True(ok)
	re.True(tombstoneGC.tombstone.Load())
	re.Equal(defaultResourceGroupName, tombstoneGC.name)

	tombstoneCounter := tombstoneGC.run.requestUnitTokens
	tombstoneNow := time.Now()
	tombstoneCounter.avgLastTime = tombstoneNow.Add(-time.Second)
	tombstoneCounter.demandAvgLastTime = tombstoneNow.Add(-time.Second)
	tombstoneGC.updateRunState()
	tombstoneGC.updateAvgRequestResourcePerSec()

	// The live default group's gauges must remain intact.
	re.Equal(defaultBalanceBefore, promtestutil.ToFloat64(metrics.TokenBalanceGauge.WithLabelValues(defaultResourceGroupName)))
	re.Equal(defaultDemandBefore, promtestutil.ToFloat64(metrics.DemandRUPerSecGauge.WithLabelValues(defaultResourceGroupName)))
	re.Equal(defaultThrottledBefore, promtestutil.ToFloat64(metrics.ThrottledGauge.WithLabelValues(defaultResourceGroupName)))

	// The tombstone's gauges are recorded under the tombstoned group's label.
	re.GreaterOrEqual(promtestutil.ToFloat64(metrics.TokenBalanceGauge.WithLabelValues(targetName)), 1000.0)
	re.Equal(0.0, promtestutil.ToFloat64(metrics.DemandRUPerSecGauge.WithLabelValues(targetName)))
	re.Equal(0.0, promtestutil.ToFloat64(metrics.ThrottledGauge.WithLabelValues(targetName)))

	t.Cleanup(func() {
		deleteResourceGroupMetrics(tombstoneGC, targetName)
	})
}

func TestTombstoneDirectDeleteCleansUpMetrics(t *testing.T) {
	populateAllMetrics := func(name string) {
		metrics.ResourceGroupStatusGauge.WithLabelValues(name, name).Set(1)
		metrics.CopReadPrechargeCounter.WithLabelValues(name).Add(1)
		metrics.CopReadNoPrechargeCounter.WithLabelValues(name).Add(1)
		metrics.PagingPrechargeBytesCounter.WithLabelValues(name).Add(1)
		metrics.PagingActualBytesCounter.WithLabelValues(name).Add(1)
		metrics.PagingPredictionResidualBytes.WithLabelValues(name).Observe(1)
		metrics.TokenConsumedHistogram.WithLabelValues(name).Observe(1)
		metrics.TokenConsumedByTypeCounter.WithLabelValues(name, "rru", chargeDirection).Add(1)
		metrics.TokenConsumedByTypeCounter.WithLabelValues(name, "rru", refundDirection).Add(1)
		metrics.TokenConsumedByTypeCounter.WithLabelValues(name, "wru", chargeDirection).Add(1)
		metrics.TokenConsumedByTypeCounter.WithLabelValues(name, "wru", refundDirection).Add(1)
		metrics.TokenBalanceGauge.WithLabelValues(name).Set(1)
		metrics.FillRateGauge.WithLabelValues(name).Set(1)
		metrics.BurstLimitGauge.WithLabelValues(name).Set(1)
		metrics.AvgRUPerSecGauge.WithLabelValues(name).Set(1)
		metrics.DemandRUPerSecGauge.WithLabelValues(name).Set(1)
		metrics.ActualGrantTokensCounter.WithLabelValues(name).Add(1)
		metrics.ThrottledGauge.WithLabelValues(name).Set(1)
		metrics.ReadByteCost.WithLabelValues(name).Add(1)
		metrics.WriteByteCost.WithLabelValues(name, chargeDirection).Add(1)
		metrics.WriteByteCost.WithLabelValues(name, refundDirection).Add(1)
		metrics.KVCPUCost.WithLabelValues(name).Add(1)
		metrics.SQLCPUCost.WithLabelValues(name).Add(1)
	}
	assertAllMetricsDeleted := func(re *require.Assertions, name string) {
		re.False(metrics.ResourceGroupStatusGauge.DeleteLabelValues(name, name))
		re.False(metrics.CopReadPrechargeCounter.DeleteLabelValues(name))
		re.False(metrics.CopReadNoPrechargeCounter.DeleteLabelValues(name))
		re.False(metrics.PagingPrechargeBytesCounter.DeleteLabelValues(name))
		re.False(metrics.PagingActualBytesCounter.DeleteLabelValues(name))
		re.False(metrics.PagingPredictionResidualBytes.DeleteLabelValues(name))
		re.False(metrics.TokenConsumedHistogram.DeleteLabelValues(name))
		re.False(metrics.TokenConsumedByTypeCounter.DeleteLabelValues(name, "rru", chargeDirection))
		re.False(metrics.TokenConsumedByTypeCounter.DeleteLabelValues(name, "rru", refundDirection))
		re.False(metrics.TokenConsumedByTypeCounter.DeleteLabelValues(name, "wru", chargeDirection))
		re.False(metrics.TokenConsumedByTypeCounter.DeleteLabelValues(name, "wru", refundDirection))
		re.False(metrics.TokenBalanceGauge.DeleteLabelValues(name))
		re.False(metrics.FillRateGauge.DeleteLabelValues(name))
		re.False(metrics.BurstLimitGauge.DeleteLabelValues(name))
		re.False(metrics.AvgRUPerSecGauge.DeleteLabelValues(name))
		re.False(metrics.DemandRUPerSecGauge.DeleteLabelValues(name))
		re.False(metrics.ActualGrantTokensCounter.DeleteLabelValues(name))
		re.False(metrics.ThrottledGauge.DeleteLabelValues(name))
		re.False(metrics.ReadByteCost.DeleteLabelValues(name))
		re.False(metrics.WriteByteCost.DeleteLabelValues(name, chargeDirection))
		re.False(metrics.WriteByteCost.DeleteLabelValues(name, refundDirection))
		re.False(metrics.KVCPUCost.DeleteLabelValues(name))
		re.False(metrics.SQLCPUCost.DeleteLabelValues(name))
	}

	t.Run("default lookup failure", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		mockProvider := newMockResourceGroupProvider()
		controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
		re.NoError(err)
		controller.loopCtx = ctx

		groupName := "direct-delete-no-default"
		group := &rmpb.ResourceGroup{
			Name: groupName,
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000}},
			},
		}
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, groupName), mock.Anything).Return(resourceGroupMetaResponse(t, group, 10), nil)
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).Return((*meta_storagepb.GetResponse)(nil), errors.New("default lookup failed"))

		_, err = controller.tryGetResourceGroupController(ctx, groupName, false)
		re.NoError(err)
		populateAllMetrics(groupName)

		controller.tombstoneGroupCostController(groupName, 0)
		_, ok := controller.loadGroupController(groupName)
		re.False(ok)
		assertAllMetricsDeleted(re, groupName)
	})

	t.Run("fallback creation failure", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		mockProvider := newMockResourceGroupProvider()
		controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
		re.NoError(err)

		groupName := "direct-delete-bad-default"
		group := &rmpb.ResourceGroup{
			Name: groupName,
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000}},
			},
		}
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, groupName), mock.Anything).Return(resourceGroupMetaResponse(t, group, 10), nil)

		_, err = controller.tryGetResourceGroupController(ctx, groupName, false)
		re.NoError(err)
		populateAllMetrics(groupName)

		invalidDefault := &rmpb.ResourceGroup{
			Name:       defaultResourceGroupName,
			Mode:       rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{},
		}
		controller.applyResourceGroupTombstone(groupName, invalidDefault, 0)
		_, ok := controller.loadGroupController(groupName)
		re.False(ok)
		assertAllMetricsDeleted(re, groupName)
	})
}

func TestGetResourceGroup(t *testing.T) {
	ctx := t.Context()

	newResourceGroup := func(name string, fillRate uint64, burstLimit int64) *rmpb.ResourceGroup {
		return &rmpb.ResourceGroup{
			Name: name,
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{
					Settings: &rmpb.TokenLimitSettings{
						FillRate:   fillRate,
						BurstLimit: burstLimit,
					},
				},
			},
		}
	}
	wrapGetResourceGroupErr := func(name string, err error) error {
		if err == nil {
			return nil
		}
		return &errs.ErrClientGetResourceGroup{
			ResourceGroupName: name,
			Cause:             err.Error(),
			Err:               err,
		}
	}
	newController := func(t *testing.T, provider *MockResourceGroupProvider, opts ...ResourceControlCreateOption) *ResourceGroupsController {
		re := require.New(t)
		controller, err := NewResourceGroupController(ctx, 1, provider, nil, constants.NullKeyspaceID, opts...)
		re.NoError(err)
		return controller
	}

	degradedRUSettings := &rmpb.GroupRequestUnitSettings{
		RU: &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{
				FillRate:   50,
				BurstLimit: 100,
			},
		},
	}
	degradedResourceGroup := newResourceGroup("test-group", 50, 100)

	t.Run("reserved-default-is-created-lazily", func(t *testing.T) {
		re := require.New(t)
		provider := &MockResourceGroupProvider{}
		provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
		controller := newController(t, provider)
		group := newResourceGroup(defaultResourceGroupName, 1000, -1)
		provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).
			Return(resourceGroupMetaResponse(t, nil, 10), nil).Once()
		provider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).Return(group, nil).Once()
		gc, err := controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
		re.NoError(err)
		re.Equal(group, gc.getMeta())
		provider.AssertExpectations(t)
	})

	t.Run("single-group-uses-resource-manager", func(t *testing.T) {
		re := require.New(t)
		provider := &MockResourceGroupProvider{}
		provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
		controller := newController(t, provider, EnableSingleGroupByKeyspace())
		group := newResourceGroup(defaultResourceGroupName, 1000, -1)
		provider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).Return(group, nil).Once()
		gc, err := controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
		re.NoError(err)
		re.Equal(group, gc.getMeta())
		provider.AssertNotCalled(t, "Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything)
		provider.AssertExpectations(t)
	})

	t.Run("config-reload-during-degraded-lookups", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), status.Error(codes.Unavailable, "resource manager unavailable"))
		var wg sync.WaitGroup
		wg.Go(func() {
			for range 32 {
				controller.applyConfig(DefaultConfig())
			}
		})
		defer wg.Wait()
		for range 32 {
			gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
			re.NoError(err)
			re.Equal(degradedResourceGroup, gc.getMeta())
		}
	})

	t.Run("transient-metadata-unavailability-uses-degraded-and-recovers", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		realGroup := newResourceGroup("test-group", 1000000, 0)
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, nil, 10), wrapGetResourceGroupErr("test-group", status.Error(codes.Unavailable, "metadata unavailable"))).Once()
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), errs.ErrClientGetMetaStorageClient).
			Once()
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, realGroup, 10), nil).
			Once()

		for range 2 {
			gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
			re.NoError(err)
			re.Equal(degradedResourceGroup, gc.getMeta())
		}

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.Equal(realGroup, gc.getMeta())
		mockProvider.AssertNumberOfCalls(t, "Get", 4)
	})

	t.Run("resource-group-not-found-does-not-degrade", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		notFoundErr := wrapGetResourceGroupErr("test-group",
			status.Error(codes.Unknown, "[PD:resourcemanager:ErrGroupNotExists]the test-group resource group does not exist"))
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), notFoundErr).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.Error(err)
		re.Same(notFoundErr, err)
		re.Nil(gc)

		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, nil, 10), status.Error(codes.Unknown, "resource group does not exist")).Once()
		_, _, _, _, err = controller.OnRequestWait(ctx, "test-group", nil)
		var groupErr *errs.ErrClientGetResourceGroup
		re.ErrorAs(err, &groupErr)
		re.Equal("test-group", groupErr.ResourceGroupName)
		re.NoError(groupErr.Err)
	})

	t.Run("caller-cancellation-returns-context-canceled", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		callerCtx, cancel := context.WithCancel(ctx)
		cancel()

		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), status.Error(codes.Canceled, "caller context is done")).
			Once()

		gc, err := controller.tryGetResourceGroupController(callerCtx, "test-group", false)
		re.ErrorIs(err, context.Canceled)
		re.Equal(context.Canceled, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "Get", 2)
	})

	t.Run("caller-deadline-returns-context-deadline-exceeded", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		callerCtx, cancel := context.WithDeadline(ctx, time.Unix(0, 0))
		defer cancel()

		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), status.Error(codes.DeadlineExceeded, "caller context is done")).
			Once()

		gc, err := controller.tryGetResourceGroupController(callerCtx, "test-group", false)
		re.ErrorIs(err, context.DeadlineExceeded)
		re.Equal(context.DeadlineExceeded, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "Get", 2)
	})

	for _, tc := range []struct {
		name   string
		single bool
	}{
		{name: "single-group-rm-failure", single: true},
		{name: "default-group-rm-fallback-failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			provider := &MockResourceGroupProvider{}
			provider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil).Once()
			var opts []ResourceControlCreateOption
			if tc.single {
				opts = append(opts, EnableSingleGroupByKeyspace())
			}
			controller := newController(t, provider, opts...)
			if !tc.single {
				provider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, defaultResourceGroupName), mock.Anything).
					Return(resourceGroupMetaResponse(t, nil, 10), nil)
			}
			for _, code := range []codes.Code{codes.Canceled, codes.DeadlineExceeded, codes.Unavailable} {
				rpcErr := status.Error(code, "resource manager unavailable")
				provider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).
					Return(nil, wrapGetResourceGroupErr(defaultResourceGroupName, rpcErr)).Once()

				_, _, _, _, err := controller.OnRequestWait(ctx, defaultResourceGroupName, nil)
				re.ErrorIs(err, errs.ErrClientResourceGroupConfigUnavailable)
				re.Equal(codes.Unknown, status.Code(err))
				re.ErrorContains(err, code.String())
			}
			for _, ctxErr := range []error{context.Canceled, context.DeadlineExceeded} {
				provider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).
					Return(nil, wrapGetResourceGroupErr(defaultResourceGroupName, ctxErr)).Once()
				_, _, _, _, err := controller.OnRequestWait(ctx, defaultResourceGroupName, nil)
				re.Equal(ctxErr, err)
			}
			provider.AssertExpectations(t)
		})
	}

	t.Run("grpc-deadline-exceeded-uses-degraded-group", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), wrapGetResourceGroupErr("test-group", status.Error(codes.DeadlineExceeded, "rpc deadline exceeded"))).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.Equal(degradedResourceGroup, gc.getMeta())
		mockProvider.AssertNumberOfCalls(t, "Get", 2)
	})

	t.Run("permission-denied-does-not-degrade", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		permissionErr := wrapGetResourceGroupErr("test-group", status.Error(codes.PermissionDenied, "permission denied"))
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).
			Return(resourceGroupMetaResponse(t, (*rmpb.ResourceGroup)(nil), 10), permissionErr).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.ErrorIs(err, errs.ErrClientResourceGroupConfigUnavailable)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "Get", 2)
	})

	t.Run("metadata-rpc-failure-is-config-unavailable", func(t *testing.T) {
		re := require.New(t)
		mockProvider := &MockResourceGroupProvider{}
		mockProvider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{}, nil).Once()
		controller := newController(t, mockProvider)

		for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.PermissionDenied} {
			want := errs.ErrClientResourceGroupConfigUnavailable.FastGenByArgs(code.String())
			for _, name := range []string{"group-a", "group-b"} {
				rpcErr := status.Error(code, "metadata lookup failed for "+name)
				mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, name), mock.Anything).
					Return(resourceGroupMetaResponse(t, nil, 10), rpcErr).Once()

				_, _, _, _, err := controller.OnRequestWait(ctx, name, nil)
				re.ErrorIs(err, errs.ErrClientResourceGroupConfigUnavailable)
				re.EqualError(err, want.Error())
				re.Equal(codes.Unknown, status.Code(err))
			}
		}
		mockProvider.AssertExpectations(t)
	})
}

func TestGetResourceGroupRuntimeState(t *testing.T) {
	testCases := []struct {
		name                            string
		responseBurstLimit              int64
		sendResponse                    bool
		resourceGroupName               string
		expectOK                        bool
		expectResourceGroupRuntimeState ResourceGroupRuntimeState
	}{
		{
			name:              "unknown before first token response",
			resourceGroupName: "test-group",
		},
		{
			name:               "unlimited response remains burstable",
			responseBurstLimit: -1,
			sendResponse:       true,
			resourceGroupName:  "test-group",
			expectOK:           true,
		},
		{
			name:               "override limited burst from token response",
			responseBurstLimit: 100,
			sendResponse:       true,
			resourceGroupName:  "test-group",
			expectOK:           true,
			expectResourceGroupRuntimeState: ResourceGroupRuntimeState{
				HasLimitedBurst: true,
			},
		},
		{
			name:               "unknown resource group",
			responseBurstLimit: 100,
			sendResponse:       true,
			resourceGroupName:  "unknown",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)

			group := &rmpb.ResourceGroup{
				Name: "test-group",
				Mode: rmpb.GroupMode_RUMode,
				RUSettings: &rmpb.GroupRequestUnitSettings{
					RU: &rmpb.TokenBucket{
						Settings: &rmpb.TokenLimitSettings{
							FillRate:   1000,
							BurstLimit: -1,
						},
					},
				},
			}
			gc, err := newGroupCostController(group, 0, DefaultRUConfig(), make(chan notifyMsg), make(chan *groupCostController))
			re.NoError(err)

			controller := &ResourceGroupsController{}
			controller.groupsController.Store(group.Name, gc)

			if tc.sendResponse {
				controller.handleTokenBucketResponse([]*rmpb.TokenBucketResponse{
					{
						ResourceGroupName: group.Name,
						GrantedRUTokens: []*rmpb.GrantedRUTokenBucket{
							{
								GrantedTokens: &rmpb.TokenBucket{
									Settings: &rmpb.TokenLimitSettings{
										FillRate:   1000,
										BurstLimit: tc.responseBurstLimit,
									},
									Tokens: 1000,
								},
							},
						},
					},
				})
				// Mirror the main loop, which refreshes the derived state
				// (e.g. burstable) after handling token bucket responses.
				gc.updateRunState()
				gc.updateAvgRequestResourcePerSec()
			}

			state, ok := controller.GetResourceGroupRuntimeState(tc.resourceGroupName)
			re.Equal(tc.expectOK, ok)
			re.Equal(tc.expectResourceGroupRuntimeState, state)
		})
	}
}

func TestTokenBucketsRequestWithKeyspaceID(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	checkKeyspace := func(keyspaceID uint32) {
		mockProvider := newMockResourceGroupProvider()
		controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, keyspaceID)
		re.NoError(err)
		controller.Start(ctx)

		testResourceGroup := &rmpb.ResourceGroup{
			Name: "test-group",
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}},
			},
		}
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, "test-group"), mock.Anything).Return(resourceGroupMetaResponse(t, testResourceGroup, 10), nil)

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.NotNil(gc)

		requestReceived := make(chan bool, 1)

		mockProvider.On("AcquireTokenBuckets", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			request := args.Get(1).(*rmpb.TokenBucketsRequest)
			re.Len(request.Requests, 1)
			req := request.Requests[0]
			re.NotNil(req.KeyspaceId)
			re.Equal(keyspaceID, req.GetKeyspaceId().GetValue())
			requestReceived <- true
		}).Return([]*rmpb.TokenBucketResponse{}, nil)

		// Trigger a low token report to ensure collectTokenBucketRequests is called
		counter := gc.run.requestUnitTokens
		counter.limiter.mu.Lock()
		counter.limiter.notify()
		counter.limiter.mu.Unlock()

		select {
		case <-requestReceived:
			// Success
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for AcquireTokenBuckets to be called")
		}
	}
	checkKeyspace(constants.NullKeyspaceID)
	checkKeyspace(1)
}

func TestGetRUVersionDefault(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 1)
	re.NoError(err)

	// Default should return 1 (v1) when no policy is set.
	re.Equal(int32(1), gc.GetRUVersion())
}

func TestGetRUVersionAfterSet(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 1)
	re.NoError(err)

	// Simulate ru_version update via atomic store.
	gc.ruVersion.Store(3)
	re.Equal(int32(3), gc.GetRUVersion())

	// Zero should return 1 (default).
	gc.ruVersion.Store(0)
	re.Equal(int32(1), gc.GetRUVersion())

	// Negative should also return 1 (default).
	gc.ruVersion.Store(-1)
	re.Equal(int32(1), gc.GetRUVersion())
}

func TestRUVersionFromControllerConfig(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	// keyspaceID = 42
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 42)
	re.NoError(err)

	// Simulate a controller config with RUVersionPolicy containing an override for keyspace 42.
	config := DefaultConfig()
	config.RUVersionPolicy = &RUVersionPolicy{
		Default:   1,
		Overrides: map[uint32]RUVersion{42: 3},
	}
	gc.updateRUVersionFromConfig(config)
	re.Equal(int32(3), gc.GetRUVersion())
}

func TestRUVersionOverrideFromControllerConfig(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	// keyspaceID = 42
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 42)
	re.NoError(err)

	// Override takes precedence over default.
	config := DefaultConfig()
	config.RUVersionPolicy = &RUVersionPolicy{
		Default:   5,
		Overrides: map[uint32]RUVersion{42: 3, 100: 7},
	}
	gc.updateRUVersionFromConfig(config)
	re.Equal(int32(3), gc.GetRUVersion())
}

func TestRUVersionDefaultFallback(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	// keyspaceID = 42, no override for 42
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 42)
	re.NoError(err)

	config := DefaultConfig()
	config.RUVersionPolicy = &RUVersionPolicy{
		Default:   5,
		Overrides: map[uint32]RUVersion{100: 7},
	}
	gc.updateRUVersionFromConfig(config)
	// No override for keyspace 42, use default.
	re.Equal(int32(5), gc.GetRUVersion())
}

func TestRUVersionNilPolicy(t *testing.T) {
	re := require.New(t)
	mockProvider := newMockResourceGroupProvider()
	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 42)
	re.NoError(err)

	// Set a non-default version first.
	gc.ruVersion.Store(5)
	re.Equal(int32(5), gc.GetRUVersion())

	// Nil policy resets to 0 (GetRUVersion returns 1 as default).
	config := DefaultConfig()
	config.RUVersionPolicy = nil
	gc.updateRUVersionFromConfig(config)
	re.Equal(int32(1), gc.GetRUVersion())
}

func TestRUVersionFromInitialControllerConfig(t *testing.T) {
	re := require.New(t)

	// Simulate a provider that returns a controller config with RUVersionPolicy.
	configWithPolicy := &Config{
		RUVersionPolicy: &RUVersionPolicy{
			Default:   1,
			Overrides: map[uint32]RUVersion{42: 3},
		},
	}
	configBytes, err := json.Marshal(configWithPolicy)
	re.NoError(err)

	mockProvider := &MockResourceGroupProvider{}
	mockProvider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{
		Header: &meta_storagepb.ResponseHeader{Revision: 1},
		Kvs: []*meta_storagepb.KeyValue{
			{Value: configBytes},
		},
	}, nil)
	mockProvider.On("Watch", mock.Anything, mock.Anything, mock.Anything).Return(make(chan *metastorage.WatchResponse), nil)

	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 42)
	re.NoError(err)
	// The initial load should set ruVersion from the policy.
	re.Equal(int32(3), gc.GetRUVersion())
}

func TestRUVersionWatchViaControllerConfig(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	mockProvider := &MockResourceGroupProvider{}
	mockProvider.On("Get", mock.Anything, []byte(controllerConfigPath), mock.Anything).Return(&meta_storagepb.GetResponse{
		Header: &meta_storagepb.ResponseHeader{Revision: 1},
	}, nil)

	watchConfigChan := make(chan *metastorage.WatchResponse, 1)
	mockProvider.On("Watch", mock.Anything, pd.ControllerConfigPathPrefixBytes, mock.Anything).Return(watchConfigChan, nil)
	mockProvider.On("Watch", mock.Anything, mock.Anything, mock.Anything).Return(make(chan *metastorage.WatchResponse), nil)

	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, 42)
	re.NoError(err)
	controller.Start(ctx)
	t.Cleanup(func() {
		re.NoError(controller.Stop())
	})

	// Case 1: Config with RUVersionPolicy containing override for keyspace 42
	configWithPolicy := &Config{
		RUVersionPolicy: &RUVersionPolicy{
			Default:   1,
			Overrides: map[uint32]RUVersion{42: 3},
		},
	}
	val, _ := json.Marshal(configWithPolicy)
	watchConfigChan <- &metastorage.WatchResponse{
		Events: []*meta_storagepb.Event{{
			Type: meta_storagepb.Event_PUT,
			Kv:   &meta_storagepb.KeyValue{Value: val},
		}},
	}
	testutil.Eventually(re, func() bool {
		return controller.GetRUVersion() == 3
	})

	// Case 2: Config without RUVersionPolicy (nil) resets to default
	configNoPolicy := &Config{}
	val, _ = json.Marshal(configNoPolicy)
	watchConfigChan <- &metastorage.WatchResponse{
		Events: []*meta_storagepb.Event{{
			Type: meta_storagepb.Event_PUT,
			Kv:   &meta_storagepb.KeyValue{Value: val},
		}},
	}
	testutil.Eventually(re, func() bool {
		return controller.GetRUVersion() == 1 // Reset to default
	})
}

func TestEvictGroupControllerSeriesSync(t *testing.T) {
	newGroup := func(name string) *rmpb.ResourceGroup {
		return &rmpb.ResourceGroup{
			Name: name,
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{
					Settings: &rmpb.TokenLimitSettings{
						FillRate:   1000,
						BurstLimit: 1000,
					},
				},
			},
		}
	}

	t.Run("concurrent-eviction-and-lookup-preserves-metric-series", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		mockProvider := newMockResourceGroupProvider()
		controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
		re.NoError(err)

		for i := range 50 {
			groupName := fmt.Sprintf("evict-series-race-%d", i)
			group := newGroup(groupName)
			mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, groupName), mock.Anything).
				Return(resourceGroupMetaResponse(t, group, 10), nil)

			oldGC, err := controller.tryGetResourceGroupController(ctx, groupName, false)
			re.NoError(err)

			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Go(func() {
				<-start
				controller.evictGroupController(groupName, oldGC)
			})
			for range 4 {
				wg.Go(func() {
					<-start
					_, _ = controller.tryGetResourceGroupController(ctx, groupName, false)
				})
			}
			close(start)
			wg.Wait()

			gc, err := controller.tryGetResourceGroupController(ctx, groupName, false)
			re.NoError(err)
			re.NotNil(gc)

			// Verify status gauge and response RU recording are still attached to live series.
			re.Equal(1.0, promtestutil.ToFloat64(metrics.ResourceGroupStatusGauge.WithLabelValues(groupName, groupName)))

			rruBefore := promtestutil.ToFloat64(metrics.TokenConsumedByTypeCounter.WithLabelValues(groupName, "rru", chargeDirection))
			readBefore := promtestutil.ToFloat64(metrics.ReadByteCost.WithLabelValues(groupName))
			respDelta, err := gc.onResponseImpl(&TestRequestInfo{}, &TestResponseInfo{
				readBytes: 64 * 1024,
				succeed:   true,
			})
			re.NoError(err)
			re.Positive(respDelta.RRU)
			re.Equal(rruBefore+respDelta.RRU, promtestutil.ToFloat64(metrics.TokenConsumedByTypeCounter.WithLabelValues(groupName, "rru", chargeDirection)))
			re.Equal(readBefore+respDelta.ReadBytes, promtestutil.ToFloat64(metrics.ReadByteCost.WithLabelValues(groupName)))

			// Verify every cached metric handle deleted by deleteResourceGroupMetrics
			// still points to the live series in the corresponding vector.
			prechargeBefore := promtestutil.ToFloat64(metrics.CopReadPrechargeCounter.WithLabelValues(groupName))
			gc.metrics.prechargeCounter.Add(1)
			re.Equal(prechargeBefore+1, promtestutil.ToFloat64(metrics.CopReadPrechargeCounter.WithLabelValues(groupName)))

			noPrechargeBefore := promtestutil.ToFloat64(metrics.CopReadNoPrechargeCounter.WithLabelValues(groupName))
			gc.metrics.noPrechargeCounter.Add(1)
			re.Equal(noPrechargeBefore+1, promtestutil.ToFloat64(metrics.CopReadNoPrechargeCounter.WithLabelValues(groupName)))

			prechargeBytesBefore := promtestutil.ToFloat64(metrics.PagingPrechargeBytesCounter.WithLabelValues(groupName))
			gc.metrics.prechargeBytesCounter.Add(16)
			re.Equal(prechargeBytesBefore+16, promtestutil.ToFloat64(metrics.PagingPrechargeBytesCounter.WithLabelValues(groupName)))

			actualBytesBefore := promtestutil.ToFloat64(metrics.PagingActualBytesCounter.WithLabelValues(groupName))
			gc.metrics.actualBytesCounter.Add(32)
			re.Equal(actualBytesBefore+32, promtestutil.ToFloat64(metrics.PagingActualBytesCounter.WithLabelValues(groupName)))

			residualBefore := histogramSampleCount(re, metrics.PagingPredictionResidualBytes.WithLabelValues(groupName))
			gc.metrics.predictionResidualBytes.Observe(16)
			re.Equal(residualBefore+1, histogramSampleCount(re, metrics.PagingPredictionResidualBytes.WithLabelValues(groupName)))

			histBefore := histogramSampleCount(re, metrics.TokenConsumedHistogram.WithLabelValues(groupName))
			gc.metrics.consumeTokenHistogram.Observe(3)
			re.Equal(histBefore+1, histogramSampleCount(re, metrics.TokenConsumedHistogram.WithLabelValues(groupName)))

			rruRefundBefore := promtestutil.ToFloat64(metrics.TokenConsumedByTypeCounter.WithLabelValues(groupName, "rru", refundDirection))
			gc.metrics.refundTokenByTypeRRU.Add(2)
			re.Equal(rruRefundBefore+2, promtestutil.ToFloat64(metrics.TokenConsumedByTypeCounter.WithLabelValues(groupName, "rru", refundDirection)))

			wruChargeBefore := promtestutil.ToFloat64(metrics.TokenConsumedByTypeCounter.WithLabelValues(groupName, "wru", chargeDirection))
			gc.metrics.chargeTokenByTypeWRU.Add(3)
			re.Equal(wruChargeBefore+3, promtestutil.ToFloat64(metrics.TokenConsumedByTypeCounter.WithLabelValues(groupName, "wru", chargeDirection)))

			wruRefundBefore := promtestutil.ToFloat64(metrics.TokenConsumedByTypeCounter.WithLabelValues(groupName, "wru", refundDirection))
			gc.metrics.refundTokenByTypeWRU.Add(4)
			re.Equal(wruRefundBefore+4, promtestutil.ToFloat64(metrics.TokenConsumedByTypeCounter.WithLabelValues(groupName, "wru", refundDirection)))

			gc.metrics.tokenBalanceGauge.Set(11)
			re.Equal(11.0, promtestutil.ToFloat64(metrics.TokenBalanceGauge.WithLabelValues(groupName)))

			gc.metrics.fillRateGauge.Set(12)
			re.Equal(12.0, promtestutil.ToFloat64(metrics.FillRateGauge.WithLabelValues(groupName)))

			gc.metrics.burstLimitGauge.Set(13)
			re.Equal(13.0, promtestutil.ToFloat64(metrics.BurstLimitGauge.WithLabelValues(groupName)))

			gc.metrics.avgRUPerSecGauge.Set(14)
			re.Equal(14.0, promtestutil.ToFloat64(metrics.AvgRUPerSecGauge.WithLabelValues(groupName)))

			gc.metrics.demandRUPerSecGauge.Set(15)
			re.Equal(15.0, promtestutil.ToFloat64(metrics.DemandRUPerSecGauge.WithLabelValues(groupName)))

			grantBefore := promtestutil.ToFloat64(metrics.ActualGrantTokensCounter.WithLabelValues(groupName))
			gc.metrics.actualGrantTokensCounter.Add(5)
			re.Equal(grantBefore+5, promtestutil.ToFloat64(metrics.ActualGrantTokensCounter.WithLabelValues(groupName)))

			gc.metrics.throttledGauge.Set(1)
			re.Equal(1.0, promtestutil.ToFloat64(metrics.ThrottledGauge.WithLabelValues(groupName)))

			writeChargeBefore := promtestutil.ToFloat64(metrics.WriteByteCost.WithLabelValues(groupName, chargeDirection))
			gc.metrics.chargeWriteByteCostCounter.Add(6)
			re.Equal(writeChargeBefore+6, promtestutil.ToFloat64(metrics.WriteByteCost.WithLabelValues(groupName, chargeDirection)))

			writeRefundBefore := promtestutil.ToFloat64(metrics.WriteByteCost.WithLabelValues(groupName, refundDirection))
			gc.metrics.refundWriteByteCostCounter.Add(7)
			re.Equal(writeRefundBefore+7, promtestutil.ToFloat64(metrics.WriteByteCost.WithLabelValues(groupName, refundDirection)))

			kvBefore := promtestutil.ToFloat64(metrics.KVCPUCost.WithLabelValues(groupName))
			gc.metrics.kvCPUCostCounter.Add(8)
			re.Equal(kvBefore+8, promtestutil.ToFloat64(metrics.KVCPUCost.WithLabelValues(groupName)))

			sqlBefore := promtestutil.ToFloat64(metrics.SQLCPUCost.WithLabelValues(groupName))
			gc.metrics.sqlCPUCostCounter.Add(9)
			re.Equal(sqlBefore+9, promtestutil.ToFloat64(metrics.SQLCPUCost.WithLabelValues(groupName)))

			controller.evictGroupController(groupName, gc)
		}
	})

	t.Run("eviction-does-not-stall-during-slow-snapshot-load", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		mockProvider := newMockResourceGroupProvider()
		controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
		re.NoError(err)

		groupName := "evict-during-slow-snapshot"
		group := newGroup(groupName)
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, groupName), mock.Anything).
			Return(resourceGroupMetaResponse(t, group, 10), nil)

		gc, err := controller.tryGetResourceGroupController(ctx, groupName, false)
		re.NoError(err)

		snapshotStarted := make(chan struct{})
		releaseSnapshot := make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseSnapshot) })
		t.Cleanup(release)

		prefix := pd.GroupSettingsPathPrefixBytes(controller.keyspaceID)
		mockProvider.On("Get", mock.Anything, prefix, mock.Anything).Run(func(mock.Arguments) {
			close(snapshotStarted)
			<-releaseSnapshot
		}).Return(&meta_storagepb.GetResponse{
			Header: &meta_storagepb.ResponseHeader{Revision: 11},
		}, nil).Once()

		snapshotDone := make(chan error, 1)
		go func() {
			_, err := controller.loadResourceGroupSnapshot(ctx)
			snapshotDone <- err
		}()

		select {
		case <-snapshotStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("snapshot load did not start")
		}

		// loadResourceGroupSnapshot now holds groupMetaMu across the RPC;
		// evictGroupController must still complete without stalling.
		evictDone := make(chan struct{})
		go func() {
			controller.evictGroupController(groupName, gc)
			close(evictDone)
		}()
		select {
		case <-evictDone:
		case <-time.After(time.Second):
			t.Fatal("evictGroupController stalled during slow snapshot load")
		}

		_, ok := controller.loadGroupController(groupName)
		re.False(ok)
		re.False(metrics.ResourceGroupStatusGauge.DeleteLabelValues(groupName, groupName))

		release()
		select {
		case err := <-snapshotDone:
			re.NoError(err)
		case <-time.After(5 * time.Second):
			t.Fatal("snapshot load did not finish")
		}
	})

	t.Run("tombstone-swap-serialized-with-lookup", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		mockProvider := newMockResourceGroupProvider()
		controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
		re.NoError(err)
		defaultGroup := newGroup(defaultResourceGroupName)

		groupName := "tombstone-status-serialized"
		group := newGroup(groupName)
		mockProvider.On("Get", mock.Anything, resourceGroupMetaKey(controller.keyspaceID, groupName), mock.Anything).
			Return(resourceGroupMetaResponse(t, group, 10), nil)

		oldGC, err := controller.tryGetResourceGroupController(ctx, groupName, false)
		re.NoError(err)
		t.Cleanup(func() {
			if gc, ok := controller.loadGroupController(groupName); ok {
				controller.evictGroupController(groupName, gc)
			}
		})

		controller.groupSeriesMu.RLock()
		release := sync.OnceFunc(controller.groupSeriesMu.RUnlock)
		t.Cleanup(release)
		swapped := make(chan struct{})
		go func() {
			controller.applyResourceGroupTombstone(groupName, defaultGroup, 11)
			close(swapped)
		}()
		re.Never(func() bool {
			gc, _ := controller.loadGroupController(groupName)
			return gc != oldGC
		}, 50*time.Millisecond, time.Millisecond)
		release()
		<-swapped

		re.True(requireCachedGroup(t, controller, groupName).tombstone.Load())
		re.Equal(2.0, promtestutil.ToFloat64(metrics.ResourceGroupStatusGauge.WithLabelValues(groupName, groupName)))
	})
}

// TestGroupSeriesMuForcedInterleavings pins each critical section at a known point
// instead of relying on scheduling, so a missing lock fails every time.
func TestGroupSeriesMuForcedInterleavings(t *testing.T) {
	setup := func(t *testing.T) (*ResourceGroupsController, string) {
		name := t.Name()
		provider := newMockResourceGroupProvider()
		provider.On("Get", mock.Anything, resourceGroupMetaKey(constants.NullKeyspaceID, name), mock.Anything).
			Return(resourceGroupMetaResponse(t, testResourceGroup(name, 1, 1000), 10), nil)
		c, err := NewResourceGroupController(t.Context(), 1, provider, nil, constants.NullKeyspaceID)
		require.NoError(t, err)
		t.Cleanup(func() {
			if gc, ok := c.loadGroupController(name); ok {
				c.evictGroupController(name, gc)
			}
		})
		return c, name
	}
	// parkScrape holds the status vector's read lock until the returned function runs.
	parkScrape := func(t *testing.T) func() {
		for _, s := range []string{"parked-1", "parked-2"} {
			metrics.ResourceGroupStatusGauge.WithLabelValues(s, s).Set(1)
			t.Cleanup(func() { metrics.ResourceGroupStatusGauge.DeleteLabelValues(s, s) })
		}
		ch := make(chan prometheus.Metric)
		go func() {
			metrics.ResourceGroupStatusGauge.Collect(ch)
			close(ch)
		}()
		<-ch
		drain := sync.OnceFunc(func() {
			for range ch {
			}
		})
		t.Cleanup(drain)
		return drain
	}
	cached := func(c *ResourceGroupsController, name string) func() bool {
		return func() bool { _, ok := c.loadGroupController(name); return ok }
	}

	t.Run("lookup-waits-for-series-deletion", func(t *testing.T) {
		re := require.New(t)
		c, name := setup(t)
		oldGC, err := c.tryGetResourceGroupController(t.Context(), name, false)
		re.NoError(err)
		drain := parkScrape(t)
		evicted := make(chan struct{})
		go func() { c.evictGroupController(name, oldGC); close(evicted) }()
		re.Eventually(func() bool { return !cached(c, name)() }, 5*time.Second, time.Millisecond)
		looked := make(chan *groupCostController, 1)
		go func() {
			gc, _ := c.tryGetResourceGroupController(t.Context(), name, false)
			looked <- gc
		}()
		re.Never(cached(c, name), 50*time.Millisecond, time.Millisecond)
		drain()
		<-evicted
		gc := <-looked
		re.NotNil(gc)
		gc.metrics.demandRUPerSecGauge.Set(15)
		re.Equal(15.0, promtestutil.ToFloat64(metrics.DemandRUPerSecGauge.WithLabelValues(name)))
	})

	t.Run("lookup-sets-status-under-lock", func(t *testing.T) {
		re := require.New(t)
		c, name := setup(t)
		drain := parkScrape(t)
		looked := make(chan struct{})
		go func() { _, _ = c.tryGetResourceGroupController(t.Context(), name, false); close(looked) }()
		re.Eventually(cached(c, name), 5*time.Second, time.Millisecond)
		// The lookup is published and parked in Set(1), so it must still hold the read lock.
		time.Sleep(20 * time.Millisecond)
		locked := c.groupSeriesMu.TryLock()
		if locked {
			c.groupSeriesMu.Unlock()
		}
		re.False(locked)
		drain()
		<-looked
	})
}

func TestLowTokenNotificationSkipsDemandSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		name := t.Name()
		provider := newMockResourceGroupProvider()
		provider.On("Get", mock.Anything, resourceGroupMetaKey(constants.NullKeyspaceID, name), mock.Anything).
			Return(resourceGroupMetaResponse(t, testResourceGroup(name, 1, 1000000), 10), nil)
		provider.On("AcquireTokenBuckets", mock.Anything, mock.Anything).Return([]*rmpb.TokenBucketResponse{}, nil)
		c, err := NewResourceGroupController(t.Context(), 1, provider, nil, constants.NullKeyspaceID)
		re.NoError(err)
		gc, err := c.tryGetResourceGroupController(t.Context(), name, false)
		re.NoError(err)
		c.Start(t.Context())
		synctest.Wait()
		gc.observeDemand(&rmpb.Consumption{WRU: 101.7})
		time.Sleep(time.Millisecond)
		c.lowTokenNotifyChan <- notifyMsg{}
		synctest.Wait()
		_, demand := gc.run.requestUnitTokens.getAvgStats()
		re.Zero(demand)
		time.Sleep(999 * time.Millisecond)
		synctest.Wait()
		_, demand = gc.run.requestUnitTokens.getAvgStats()
		re.InDelta(50.85, demand, 1e-9)
		re.NoError(c.Stop())
	})
}
