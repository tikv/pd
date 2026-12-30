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

package schedulers

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/codec"
	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/keyutil"
	"github.com/tikv/pd/pkg/versioninfo"
)

func TestRandomMergeSchedule(t *testing.T) {
	re := require.New(t)
	checkRandomMergeSchedule(re, false /* disable placement rules */)
	checkRandomMergeSchedule(re, true /* enable placement rules */)
}

func checkRandomMergeSchedule(re *require.Assertions, enablePlacementRules bool) {
	cancel, _, tc, oc := prepareSchedulersTest(true /* need to run stream*/)
	defer cancel()
	tc.SetClusterVersion(versioninfo.MinSupportedVersion(versioninfo.Version4_0))
	tc.SetEnablePlacementRules(enablePlacementRules)
	tc.SetMaxReplicasWithLabel(enablePlacementRules, 3)
	tc.SetMergeScheduleLimit(1)

	mb, err := CreateScheduler(types.RandomMergeScheduler, oc, storage.NewStorageWithMemoryBackend(), ConfigSliceDecoder(types.RandomMergeScheduler, []string{"", ""}))
	re.NoError(err)

	tc.AddRegionStore(1, 4)
	tc.AddLeaderRegion(1, 1)
	tc.AddLeaderRegion(2, 1)
	tc.AddLeaderRegion(3, 1)
	tc.AddLeaderRegion(4, 1)

	re.True(mb.IsScheduleAllowed(tc))
	ops, _ := mb.Schedule(tc, false)
	re.Empty(ops) // regions are not fully replicated

	tc.SetMaxReplicasWithLabel(enablePlacementRules, 1)
	ops, _ = mb.Schedule(tc, false)
	re.Len(ops, 2)
	re.NotZero(ops[0].Kind() & operator.OpMerge)
	re.NotZero(ops[1].Kind() & operator.OpMerge)

	oc.AddWaitingOperator(ops...)
	re.False(mb.IsScheduleAllowed(tc))
}

func TestRandomMergeIAData(t *testing.T) {
	re := require.New(t)
	cancel, _, tc, oc := prepareSchedulersTest(true)
	defer cancel()
	tc.SetEnablePlacementRules(false)
	tc.SetMaxReplicasWithLabel(false, 1)
	tc.SetEnableOneWayMerge(true)
	tc.SetEnableCrossTableMerge(true)
	tc.AddRegionStore(1, 2)
	start := codec.EncodeBytes(codec.GenerateRowKey(100, 1))
	middle := codec.EncodeBytes(codec.GenerateRowKey(100, 2))
	end := codec.EncodeBytes(codec.GenerateRowKey(100, 3))
	tc.AddLeaderRegionWithRange(1, string(start), string(middle), 1)
	tc.AddLeaderRegionWithRange(2, string(middle), string(end), 1)
	scheduler, err := CreateScheduler(types.RandomMergeScheduler, oc, storage.NewStorageWithMemoryBackend(), ConfigSliceDecoder(types.RandomMergeScheduler, []string{"", ""}))
	re.NoError(err)
	scheduler.(*randomMergeScheduler).conf.Ranges = []keyutil.KeyRange{{StartKey: start, EndKey: middle}}
	tc.PutRegion(tc.GetRegion(1).Clone(core.SetApproximateIAKvSize(1)))
	ops, _ := scheduler.Schedule(tc, false)
	re.Empty(ops)
	tc.PutRegion(tc.GetRegion(2).Clone(core.SetApproximateIAKvSize(1)))
	ops, _ = scheduler.Schedule(tc, false)
	re.Len(ops, 2)

	middle = codec.EncodeBytes(codec.GenerateTableKey(101))
	end = codec.EncodeBytes(codec.GenerateRowKey(101, 1))
	source := tc.GetRegion(1).Clone(core.WithEndKey(middle))
	target := tc.GetRegion(2).Clone(core.WithStartKey(middle), core.WithEndKey(end))
	tc.PutRegion(source)
	tc.PutRegion(target)
	scheduler.(*randomMergeScheduler).conf.Ranges = []keyutil.KeyRange{{StartKey: start, EndKey: middle}}
	ops, _ = scheduler.Schedule(tc, false)
	re.Empty(ops)
	tc.PutRegion(source.Clone(core.SetApproximateIAKvSize(0)))
	tc.PutRegion(target.Clone(core.SetApproximateIAKvSize(0)))
	ops, _ = scheduler.Schedule(tc, false)
	re.Len(ops, 2)
}
