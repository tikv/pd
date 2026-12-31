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

package schedule

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/endpoint"
)

type slowNodeSchedulerStorage struct {
	storage.Storage
	enabled atomic.Bool
}

func (s *slowNodeSchedulerStorage) InitSchedulerConfig(ctx context.Context, name string, update func(string, int64) ([]byte, error)) (endpoint.SchedulerConfigRevision, error) {
	if !s.enabled.Load() {
		return endpoint.SchedulerConfigRevision{}, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	return s.UpdateSchedulerConfig(ctx, name, update)
}

func TestDriveSlowNodeSchedulerUsesScheduleList(t *testing.T) {
	for _, mode := range []string{"monolith", "mcs"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				schedulers.Register()
				opts := mockconfig.NewTestOptions()
				opts.SetStoreConfig(&sc.StoreConfig{Storage: sc.Storage{Engine: sc.RaftstoreV2}})
				cluster := mockcluster.NewCluster(t.Context(), opts)
				watched := &slowNodeSchedulerStorage{Storage: cluster.GetStorage()}
				if mode == "mcs" {
					cluster.Storage = watched
				}
				c := NewCoordinator(t.Context(), cluster, nil)
				defer func() {
					c.Stop()
					c.wg.Wait()
					c.GetSchedulersController().Wait()
				}()
				c.wg.Add(1)
				go c.driveSlowNodeScheduler()
				synctest.Wait()

				name := types.EvictSlowTrendScheduler.String()
				check := func(enabled bool) {
					synctest.Sleep(time.Minute)
					synctest.Wait()
					exists, err := c.schedulers.IsSchedulerExisted(name)
					if enabled {
						re.NoError(err)
					} else {
						re.ErrorIs(err, errs.ErrSchedulerNotFound)
					}
					re.Equal(enabled, exists)
					value, err := cluster.GetStorage().LoadSchedulerConfig(name)
					re.NoError(err)
					re.Equal(enabled, value != "")
				}
				if mode == "mcs" {
					check(false)
					watched.enabled.Store(true)
				}
				check(true)
			})
		})
	}
}

var restoredEvictions = []struct {
	typ                 types.CheckerSchedulerType
	active, unavailable string
	metric              string
	gaugeCount          int
	marked              func(*core.StoreInfo) bool
}{
	{
		types.EvictSlowStoreScheduler,
		`{"disabled":false,"evict-stores":[1],"evict-group-stores":[],"paused-network-slow-stores":[1],"evicted-network-slow-stores":[1],"batch":7,"recovery-duration":900,"enable-group-eviction":true,"enable-network-slow-store":true}`,
		`{"disabled":false,"evict-stores":[1],"evict-group-stores":[2,3],"paused-network-slow-stores":[1,2,3],"evicted-network-slow-stores":[1,2,3],"batch":7,"recovery-duration":900,"enable-group-eviction":true,"enable-network-slow-store":true}`,
		"pd_scheduler_evicted_slow_store_status", 3,
		(*core.StoreInfo).EvictedAsSlowStore,
	},
	{types.EvictSlowTrendScheduler, `{"evict-by-trend-stores":[1],"recovery-duration":900}`,
		`{"evict-by-trend-stores":[2,1,3],"recovery-duration":900}`,
		"pd_scheduler_store_slow_trend_evicted_status", 1, (*core.StoreInfo).IsEvictedAsSlowTrend},
	{types.EvictStoppingStoreScheduler, `{"disabled":false,"evicted-stores":[1],"batch":7}`,
		`{"disabled":false,"evicted-stores":[1,2,3],"batch":7}`,
		"pd_scheduler_evicted_stopping_store_status", 1, (*core.StoreInfo).EvictedAsStoppingStore},
}

func TestCoordinatorEvictionHandoff(t *testing.T) {
	for _, tt := range restoredEvictions {
		t.Run(tt.typ.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				schedulers.Register()
				opts := mockconfig.NewTestOptions()
				opts.SetSchedulers(sc.SchedulerConfigs{{Type: types.SchedulerTypeCompatibleMap[tt.typ]}})
				cluster := mockcluster.NewCluster(t.Context(), opts)
				cluster.AddLeaderStore(1, 0)
				cluster.AddLeaderStore(3, 0)
				cluster.PutStore(cluster.GetStore(3).Clone(core.SetStoreState(metapb.StoreState_Tombstone)))
				store, name := cluster.GetStorage(), tt.typ.String()
				re.NoError(store.SaveSchedulerConfig(name, []byte(tt.unavailable)))
				schedulers.ResetSchedulerMetrics()
				t.Cleanup(schedulers.ResetSchedulerMetrics)
				for stage, run := range []bool{true, false, true, false, true} {
					c := NewCoordinator(t.Context(), cluster, nil)
					t.Cleanup(func() {
						c.Stop()
						c.GetSchedulersController().Wait()
					})
					c.InitSchedulers(run)
					re.Equal(run, tt.marked(cluster.GetStore(1)))
					re.False(tt.marked(cluster.GetStore(3)))
					if tt.typ == types.EvictSlowStoreScheduler {
						re.Equal(!run, cluster.GetStore(1).AllowLeaderTransferIn())
					}
					count, err := promtestutil.GatherAndCount(prometheus.DefaultGatherer, tt.metric)
					re.NoError(err)
					if run {
						re.Equal(tt.gaugeCount, count)
					} else {
						re.Zero(count)
					}
					if stage == 3 {
						re.NoError(c.GetSchedulersController().RemoveSchedulerHandler(name))
						saved, err := store.LoadSchedulerConfig(name)
						re.NoError(err)
						re.Empty(saved)
						re.NoError(store.SaveSchedulerConfig(name, []byte(tt.active)))
						opts.AddSchedulerCfg(tt.typ, nil)
					}
					c.Stop()
					c.GetSchedulersController().Wait()
					re.False(tt.marked(cluster.GetStore(1)))
					re.True(cluster.GetStore(1).AllowLeaderTransferIn())
					count, err = promtestutil.GatherAndCount(prometheus.DefaultGatherer, tt.metric)
					re.NoError(err)
					re.Zero(count)
					saved, err := store.LoadSchedulerConfig(name)
					re.NoError(err)
					re.JSONEq(tt.active, saved)
				}
			})
		})
	}
}
