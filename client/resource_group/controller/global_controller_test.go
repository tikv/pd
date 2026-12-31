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
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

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
	mockProvider.On("Get", mock.Anything, mock.Anything, mock.Anything).Return(&meta_storagepb.GetResponse{}, nil)
	mockProvider.On("LoadResourceGroups", mock.Anything).Return([]*rmpb.ResourceGroup{}, int64(0), nil)
	mockProvider.On("Watch", mock.Anything, mock.Anything, mock.Anything).Return(make(chan *metastorage.WatchResponse), nil)
	return mockProvider
}

func testResourceGroup(name string, priority uint32, fillRate uint64) *rmpb.ResourceGroup {
	return &rmpb.ResourceGroup{
		Name:     name,
		Mode:     rmpb.GroupMode_RUMode,
		Priority: priority,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate: fillRate,
				},
			},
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
	return args.Get(0).(*meta_storagepb.GetResponse), args.Error(1)
}

func (m *MockResourceGroupProvider) Put(ctx context.Context, key []byte, value []byte, opts ...opt.MetaStorageOption) (*meta_storagepb.PutResponse, error) {
	args := m.Called(ctx, key, value, opts)
	return args.Get(0).(*meta_storagepb.PutResponse), args.Error(1)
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
	controller.sendTokenBucketRequests(ctx, nil, FromLowRU, notifyMsg{})
	select {
	case <-called:
	case <-time.After(time.Second):
		t.Fatal("AcquireTokenBuckets was not called")
	}
}

func TestControllerWithTwoGroupRequestConcurrency(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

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
	mockProvider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).Return(defaultResourceGroup, nil)
	mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).Return(testResourceGroup, nil)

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
	time.Sleep(2 * time.Second)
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
}

func TestTryGetController(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockProvider := newMockResourceGroupProvider()
	controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
	re.NoError(err)
	controller.Start(ctx)

	defaultResourceGroup := &rmpb.ResourceGroup{Name: defaultResourceGroupName, Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
	testResourceGroup := &rmpb.ResourceGroup{Name: "test-group", Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000}}}}
	mockProvider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).Return(defaultResourceGroup, nil)
	mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).Return(testResourceGroup, nil)
	mockProvider.On("GetResourceGroup", mock.Anything, "test-group-non-existent", mock.Anything).Return((*rmpb.ResourceGroup)(nil), nil)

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
	controller.tombstoneGroupCostController("test-group")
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
	controller.tombstoneGroupCostController(defaultResourceGroupName)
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
	mockProvider.On("GetResourceGroup", mock.Anything, "cleanup-group", mock.Anything).Return(testResourceGroup, nil)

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
	mockProvider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).Return(defaultGroup, nil)
	mockProvider.On("GetResourceGroup", mock.Anything, targetName, mock.Anything).Return(targetGroup, nil)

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
	controller.tombstoneGroupCostController(targetName)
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
		mockProvider.On("GetResourceGroup", mock.Anything, groupName, mock.Anything).Return(group, nil)
		mockProvider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).Return((*rmpb.ResourceGroup)(nil), errors.New("default lookup failed"))

		_, err = controller.tryGetResourceGroupController(ctx, groupName, false)
		re.NoError(err)
		populateAllMetrics(groupName)

		controller.tombstoneGroupCostController(groupName)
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
		validDefault := &rmpb.ResourceGroup{
			Name: defaultResourceGroupName,
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000}},
			},
		}
		mockProvider.On("GetResourceGroup", mock.Anything, groupName, mock.Anything).Return(group, nil)
		mockProvider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).Return(validDefault, nil)

		defaultGC, err := controller.tryGetResourceGroupController(ctx, defaultResourceGroupName, false)
		re.NoError(err)
		// Corrupt the cached default group's metadata so newGroupCostController fails.
		defaultGC.modifyMeta(&rmpb.ResourceGroup{
			Name:       defaultResourceGroupName,
			Mode:       rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{},
		})

		_, err = controller.tryGetResourceGroupController(ctx, groupName, false)
		re.NoError(err)
		populateAllMetrics(groupName)

		controller.tombstoneGroupCostController(groupName)
		_, ok := controller.loadGroupController(groupName)
		re.False(ok)
		assertAllMetricsDeleted(re, groupName)
	})
}

func TestGetResourceGroup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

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

	t.Run("transient-rm-unavailability-uses-degraded-and-recovers", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		realGroup := newResourceGroup("test-group", 1000000, 0)
		mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).
			Return((*rmpb.ResourceGroup)(nil), wrapGetResourceGroupErr("test-group", status.Error(codes.Unavailable, "resource manager unavailable"))).
			Once()
		mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).
			Return(realGroup, nil).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.Equal(degradedResourceGroup, gc.getMeta())

		gc, err = controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.Equal(realGroup, gc.getMeta())
		mockProvider.AssertNumberOfCalls(t, "GetResourceGroup", 2)
	})

	t.Run("resource-group-not-found-returns-original-error", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		notFoundErr := wrapGetResourceGroupErr("test-group",
			status.Error(codes.Unknown, "[PD:resourcemanager:ErrGroupNotExists]the test-group resource group does not exist"))
		mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).
			Return((*rmpb.ResourceGroup)(nil), notFoundErr).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.Error(err)
		re.Same(notFoundErr, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "GetResourceGroup", 1)
	})

	t.Run("caller-cancellation-returns-context-canceled", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).
			Return((*rmpb.ResourceGroup)(nil), wrapGetResourceGroupErr("test-group", context.Canceled)).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.ErrorIs(err, context.Canceled)
		re.Equal(context.Canceled, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "GetResourceGroup", 1)
	})

	t.Run("caller-deadline-returns-context-deadline-exceeded", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).
			Return((*rmpb.ResourceGroup)(nil), wrapGetResourceGroupErr("test-group", context.DeadlineExceeded)).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.ErrorIs(err, context.DeadlineExceeded)
		re.Equal(context.DeadlineExceeded, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "GetResourceGroup", 1)
	})

	t.Run("server-grpc-status-without-degraded-settings-preserves-original-error", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			code codes.Code
		}{
			{name: "canceled", code: codes.Canceled},
			{name: "deadline-exceeded", code: codes.DeadlineExceeded},
		} {
			t.Run(tc.name, func(t *testing.T) {
				re := require.New(t)
				activeCtx, cancel := context.WithCancel(context.Background())
				t.Cleanup(cancel)

				mockProvider := newMockResourceGroupProvider()
				controller := newController(t, mockProvider)

				serverErr := status.Error(tc.code, "resource manager returned an error")
				wrappedErr := &errs.ErrClientGetResourceGroup{
					ResourceGroupName: "test-group",
					Cause:             serverErr.Error(),
					Err:               serverErr,
				}
				mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).
					Return((*rmpb.ResourceGroup)(nil), wrappedErr).
					Once()

				gc, err := controller.tryGetResourceGroupController(activeCtx, "test-group", false)
				re.Nil(gc)
				re.Same(wrappedErr, err)
				re.Same(serverErr, wrappedErr.Err)
				re.Equal(tc.code, status.Code(err))
				mockProvider.AssertNumberOfCalls(t, "GetResourceGroup", 1)
			})
		}
	})

	t.Run("grpc-deadline-exceeded-uses-degraded-group", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).
			Return((*rmpb.ResourceGroup)(nil), wrapGetResourceGroupErr("test-group", status.Error(codes.DeadlineExceeded, "rpc deadline exceeded"))).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.NoError(err)
		re.Equal(degradedResourceGroup, gc.getMeta())
		mockProvider.AssertNumberOfCalls(t, "GetResourceGroup", 1)
	})

	t.Run("generic-non-retryable-error-returns-original-error", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider, WithDegradedRUSettings(degradedRUSettings))

		permissionErr := wrapGetResourceGroupErr("test-group", status.Error(codes.PermissionDenied, "permission denied"))
		mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).
			Return((*rmpb.ResourceGroup)(nil), permissionErr).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.Error(err)
		re.Same(permissionErr, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "GetResourceGroup", 1)
	})

	t.Run("without-degraded-settings-propagates-transient-error", func(t *testing.T) {
		re := require.New(t)
		mockProvider := newMockResourceGroupProvider()
		controller := newController(t, mockProvider)

		unavailableErr := wrapGetResourceGroupErr("test-group", status.Error(codes.Unavailable, "resource manager unavailable"))
		mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).
			Return((*rmpb.ResourceGroup)(nil), unavailableErr).
			Once()

		gc, err := controller.tryGetResourceGroupController(ctx, "test-group", false)
		re.Error(err)
		re.Same(unavailableErr, err)
		re.Nil(gc)
		mockProvider.AssertNumberOfCalls(t, "GetResourceGroup", 1)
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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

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
		mockProvider.On("GetResourceGroup", mock.Anything, "test-group", mock.Anything).Return(testResourceGroup, nil)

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
	mockProvider.On("Get", mock.Anything, mock.Anything, mock.Anything).Return(&meta_storagepb.GetResponse{
		Header: &meta_storagepb.ResponseHeader{Revision: 1},
		Kvs: []*meta_storagepb.KeyValue{
			{Value: configBytes},
		},
	}, nil)
	mockProvider.On("LoadResourceGroups", mock.Anything).Return([]*rmpb.ResourceGroup{}, int64(0), nil)
	mockProvider.On("Watch", mock.Anything, mock.Anything, mock.Anything).Return(make(chan *metastorage.WatchResponse), nil)

	gc, err := NewResourceGroupController(context.Background(), 1, mockProvider, nil, 42)
	re.NoError(err)
	// The initial load should set ruVersion from the policy.
	re.Equal(int32(3), gc.GetRUVersion())
}

func TestRUVersionWatchViaControllerConfig(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockProvider := &MockResourceGroupProvider{}
	mockProvider.On("Get", mock.Anything, mock.Anything, mock.Anything).Return(&meta_storagepb.GetResponse{
		Header: &meta_storagepb.ResponseHeader{Revision: 1},
	}, nil)
	mockProvider.On("LoadResourceGroups", mock.Anything).Return([]*rmpb.ResourceGroup{}, int64(0), nil)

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
			mockProvider.On("GetResourceGroup", mock.Anything, groupName, mock.Anything).
				Return(group, nil)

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

	t.Run("eviction-does-not-stall-during-slow-lookup-rpc", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		mockProvider := newMockResourceGroupProvider()
		controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
		re.NoError(err)

		groupName := "evict-during-slow-lookup"
		slowGroupName := "slow-lookup-group"
		mockProvider.On("GetResourceGroup", mock.Anything, groupName, mock.Anything).
			Return(newGroup(groupName), nil)

		gc, err := controller.tryGetResourceGroupController(ctx, groupName, false)
		re.NoError(err)

		lookupStarted := make(chan struct{})
		releaseLookup := make(chan struct{})
		release := sync.OnceFunc(func() { close(releaseLookup) })
		t.Cleanup(release)

		mockProvider.On("GetResourceGroup", mock.Anything, slowGroupName, mock.Anything).Run(func(mock.Arguments) {
			close(lookupStarted)
			<-releaseLookup
		}).Return(newGroup(slowGroupName), nil).Once()

		lookupDone := make(chan error, 1)
		go func() {
			_, err := controller.tryGetResourceGroupController(ctx, slowGroupName, false)
			lookupDone <- err
		}()

		select {
		case <-lookupStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("lookup RPC did not start")
		}

		// tryGetResourceGroupController must not hold groupSeriesMu across GetResourceGroup,
		// so evictGroupController must still complete without stalling.
		evictDone := make(chan struct{})
		go func() {
			controller.evictGroupController(groupName, gc)
			close(evictDone)
		}()
		select {
		case <-evictDone:
		case <-time.After(time.Second):
			t.Fatal("evictGroupController stalled during slow lookup RPC")
		}

		_, ok := controller.loadGroupController(groupName)
		re.False(ok)
		re.False(metrics.ResourceGroupStatusGauge.DeleteLabelValues(groupName, groupName))

		release()
		select {
		case err := <-lookupDone:
			re.NoError(err)
		case <-time.After(5 * time.Second):
			t.Fatal("lookup RPC did not finish")
		}
		if slowGC, ok := controller.loadGroupController(slowGroupName); ok {
			controller.evictGroupController(slowGroupName, slowGC)
		}
	})

	t.Run("tombstone-swap-serialized-with-lookup", func(t *testing.T) {
		re := require.New(t)
		ctx := t.Context()

		mockProvider := newMockResourceGroupProvider()
		controller, err := NewResourceGroupController(ctx, 1, mockProvider, nil, constants.NullKeyspaceID)
		re.NoError(err)
		controller.loopCtx = ctx

		defaultGroup := newGroup(defaultResourceGroupName)
		groupName := "tombstone-status-serialized"
		group := newGroup(groupName)
		mockProvider.On("GetResourceGroup", mock.Anything, defaultResourceGroupName, mock.Anything).
			Return(defaultGroup, nil)
		mockProvider.On("GetResourceGroup", mock.Anything, groupName, mock.Anything).
			Return(group, nil)

		oldGC, err := controller.tryGetResourceGroupController(ctx, groupName, false)
		re.NoError(err)
		t.Cleanup(func() {
			if gc, ok := controller.loadGroupController(groupName); ok {
				controller.evictGroupController(groupName, gc)
			}
			if gc, ok := controller.loadGroupController(defaultResourceGroupName); ok {
				controller.evictGroupController(defaultResourceGroupName, gc)
			}
		})

		controller.groupSeriesMu.RLock()
		release := sync.OnceFunc(controller.groupSeriesMu.RUnlock)
		t.Cleanup(release)
		swapped := make(chan struct{})
		go func() {
			controller.tombstoneGroupCostController(groupName)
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
		provider.On("GetResourceGroup", mock.Anything, name, mock.Anything).
			Return(testResourceGroup(name, 1, 1000), nil)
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

	t.Run("concurrent-first-lookups-share-cached-controller", func(t *testing.T) {
		re := require.New(t)
		c, name := setup(t)
		c.groupSeriesMu.Lock()
		release := sync.OnceFunc(c.groupSeriesMu.Unlock)
		t.Cleanup(release)
		type result struct {
			gc  *groupCostController
			err error
		}
		const callers = 2
		looked := make(chan result, callers)
		for range callers {
			go func() {
				gc, err := c.tryGetResourceGroupController(t.Context(), name, false)
				if err == nil {
					gc.addRUConsumption(&rmpb.Consumption{RRU: 1})
				}
				looked <- result{gc, err}
			}()
		}
		// A lookup reaches groupSeriesMu only after missing the cache twice, so once all
		// callers are parked there, all but one must lose the LoadOrStore.
		re.Eventually(func() bool {
			buf := make([]byte, 1<<20)
			parked := 0
			for stack := range strings.SplitSeq(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
				if strings.Contains(stack, "sync.(*RWMutex).RLock") &&
					strings.Contains(stack, "tryGetResourceGroupController") {
					parked++
				}
			}
			return parked == callers
		}, 5*time.Second, 5*time.Millisecond)
		release()
		results := make([]result, 0, callers)
		for range callers {
			results = append(results, <-looked)
		}
		cachedGC := requireCachedGroup(t, c, name)
		for _, r := range results {
			re.NoError(r.err)
			re.Same(cachedGC, r.gc)
		}
		re.Equal(float64(callers), cachedGC.run.requestUnitTokens.getDemandTotalRU())
		cachedGC.mu.Lock()
		defer cachedGC.mu.Unlock()
		re.Equal(float64(callers), cachedGC.mu.consumption.RRU)
	})

	t.Run("concurrent-first-lookup-rejects-tombstone-when-disallowed", func(t *testing.T) {
		re := require.New(t)
		c, name := setup(t)
		c.groupSeriesMu.Lock()
		release := sync.OnceFunc(c.groupSeriesMu.Unlock)
		t.Cleanup(release)
		type result struct {
			gc  *groupCostController
			err error
		}
		disallowRes := make(chan result, 1)
		allowRes := make(chan result, 1)
		go func() {
			gc, err := c.tryGetResourceGroupController(t.Context(), name, false)
			disallowRes <- result{gc, err}
		}()
		go func() {
			gc, err := c.tryGetResourceGroupController(t.Context(), name, true)
			allowRes <- result{gc, err}
		}()
		re.Eventually(func() bool {
			buf := make([]byte, 1<<20)
			parked := 0
			for stack := range strings.SplitSeq(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
				if strings.Contains(stack, "sync.(*RWMutex).RLock") &&
					strings.Contains(stack, "tryGetResourceGroupController") {
					parked++
				}
			}
			return parked == 2
		}, 5*time.Second, 5*time.Millisecond)
		defaultGroup := &rmpb.ResourceGroup{
			Name: defaultResourceGroupName,
			Mode: rmpb.GroupMode_RUMode,
			RUSettings: &rmpb.GroupRequestUnitSettings{
				RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000}},
			},
		}
		tombstone, err := newGroupCostController(defaultGroup, c.clientUniqueID, c.ruConfig, c.lowTokenNotifyChan, c.tokenBucketUpdateChan)
		re.NoError(err)
		tombstone.metrics = initMetrics(name, name)
		tombstone.tombstone.Store(true)
		c.groupsController.Store(name, tombstone)
		release()

		disallowed := <-disallowRes
		re.Nil(disallowed.gc)
		re.ErrorContains(disallowed.err, "does not exist")
		allowed := <-allowRes
		re.NoError(allowed.err)
		re.Same(tombstone, allowed.gc)
		re.Equal(defaultResourceGroupName, allowed.gc.getMeta().GetName())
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
		provider.On("GetResourceGroup", mock.Anything, name, mock.Anything).
			Return(testResourceGroup(name, 1, 1000000), nil)
		provider.On("AcquireTokenBuckets", mock.Anything, mock.Anything).Return([]*rmpb.TokenBucketResponse{}, nil)
		c, err := NewResourceGroupController(t.Context(), 1, provider, nil, constants.NullKeyspaceID)
		re.NoError(err)
		gc, err := c.tryGetResourceGroupController(t.Context(), name, false)
		re.NoError(err)
		t.Cleanup(func() { deleteResourceGroupMetrics(gc, name) })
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
