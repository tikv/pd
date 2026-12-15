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
	"testing"
	"testing/synctest"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
)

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
		`{"evict-stores":[1],"evict-group-stores":[2,3],"paused-network-slow-stores":[1,2,3],"evicted-network-slow-stores":[1,2,3],"batch":7,"recovery-duration":900,"enable-group-eviction":true,"enable-network-slow-store":true}`,
		"pd_scheduler_evicted_slow_store_status", 3,
		(*core.StoreInfo).EvictedAsSlowStore,
	},
	{types.EvictSlowTrendScheduler, `{"evict-by-trend-stores":[1],"recovery-duration":900}`,
		`{"evict-by-trend-stores":[2,1,3],"recovery-duration":900}`,
		"pd_scheduler_store_slow_trend_evicted_status", 1, (*core.StoreInfo).IsEvictedAsSlowTrend},
	{types.EvictStoppingStoreScheduler, `{"disabled":false,"evicted-stores":[1],"batch":7}`,
		`{"evicted-stores":[1,2,3],"batch":7}`,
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
				for _, run := range []bool{true, false, true} {
					c := NewCoordinator(t.Context(), cluster, nil)
					t.Cleanup(func() {
						c.Stop()
						c.GetSchedulersController().Wait()
					})
					c.InitSchedulers(run)
					re.True(tt.marked(cluster.GetStore(1)))
					re.False(tt.marked(cluster.GetStore(3)))
					if tt.typ == types.EvictSlowStoreScheduler {
						re.False(cluster.GetStore(1).AllowLeaderTransferIn())
					}
					count, err := promtestutil.GatherAndCount(prometheus.DefaultGatherer, tt.metric)
					re.NoError(err)
					re.Equal(tt.gaugeCount, count)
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
