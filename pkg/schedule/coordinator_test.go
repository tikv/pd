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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
)

func TestStalePluginUnloadKeepsReplacement(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	cluster := mockcluster.NewCluster(ctx, mockconfig.NewTestOptions())
	op := operator.NewController(ctx, cluster.GetBasicCluster(), cluster.GetSchedulerConfig(), nil)
	schedulers.Register()
	controller := schedulers.NewController(ctx, cluster, cluster.GetStorage(), op)
	c := &Coordinator{ctx: ctx, schedulers: controller}
	t.Cleanup(func() { cancel(); c.wg.Wait(); controller.Wait() })
	newScheduler := func() schedulers.Scheduler {
		s, err := schedulers.CreateScheduler(types.ShuffleLeaderScheduler, op, cluster.GetStorage(), schedulers.ConfigSliceDecoder(types.ShuffleLeaderScheduler, []string{"", ""}))
		re.NoError(err)
		return s
	}
	a := newScheduler()
	ctrlA, err := controller.AddSchedulerWithController(a)
	re.NoError(err)
	name := a.GetName()
	ch := make(chan string)
	c.wg.Add(1)
	go c.waitPluginUnload("plugin", ctrlA, ch)
	re.NoError(controller.RemoveScheduler(name))
	re.Nil(controller.GetScheduler(name))
	config, err := cluster.GetStorage().LoadSchedulerConfig(name)
	re.NoError(err)
	re.Empty(config)
	b := newScheduler()
	re.NoError(controller.AddScheduler(b))
	ctrlB := controller.GetScheduler(name)
	re.NotNil(ctrlB)
	config, err = cluster.GetStorage().LoadSchedulerConfig(name)
	re.NoError(err)
	re.NotEmpty(config)
	ch <- PluginUnload
	select {
	case ch <- "unknown":
	case <-time.After(5 * time.Second):
		t.Fatal("watcher stopped receiving after stale unload")
	}
	re.Same(ctrlB, controller.GetScheduler(name))
	got, err := cluster.GetStorage().LoadSchedulerConfig(name)
	re.NoError(err)
	re.Equal(config, got)
	re.NoError(ctrlB.Ctx().Err())
}
