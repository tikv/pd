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

package pd

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/pdpb"
)

func TestPBToGCStatePreservesKeyspaceLevelGC(t *testing.T) {
	requestStart := time.Unix(100, 0)
	for _, testCase := range []struct {
		name              string
		isKeyspaceLevelGC bool
		excludeBarriers   bool
	}{
		{name: "keyspace-level-with-barriers", isKeyspaceLevelGC: true},
		{
			name:              "keyspace-level-without-barriers",
			isKeyspaceLevelGC: true,
			excludeBarriers:   true,
		},
		{name: "unified-with-barriers", isKeyspaceLevelGC: false},
		{
			name:              "unified-without-barriers",
			isKeyspaceLevelGC: false,
			excludeBarriers:   true,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			pbState := &pdpb.GCState{
				KeyspaceScope:     wrapKeyspaceScope(42),
				IsKeyspaceLevelGc: testCase.isKeyspaceLevelGC,
				TxnSafePoint:      100,
				GcSafePoint:       90,
				GcBarriers: []*pdpb.GCBarrierInfo{
					{BarrierId: "backup", BarrierTs: 95, TtlSeconds: 60},
				},
			}

			state := pbToGCState(
				pbState,
				requestStart,
				testCase.excludeBarriers,
			)
			require.Equal(t, testCase.isKeyspaceLevelGC,
				state.IsKeyspaceLevelGC)
			require.Equal(t, uint32(42), state.KeyspaceID)
			require.Equal(t, uint64(100), state.TxnSafePoint)
			require.Equal(t, uint64(90), state.GCSafePoint)
			require.Equal(t, !testCase.excludeBarriers,
				state.HasGCBarriers())
		})
	}
}

func TestPBToGCStateWithGlobalBarriersPreservesKeyspaceLevelGC(t *testing.T) {
	requestStart := time.Unix(100, 0)
	state := pbToGCStateWithGlobalGCBarriers(
		&pdpb.GCState{
			KeyspaceScope:     wrapKeyspaceScope(42),
			IsKeyspaceLevelGc: true,
			TxnSafePoint:      100,
			GcSafePoint:       90,
		},
		&pdpb.GlobalGCBarriersInfo{
			Barriers: []*pdpb.GlobalGCBarrierInfo{
				{BarrierId: "snapshot", BarrierTs: 95, TtlSeconds: 60},
			},
		},
		requestStart,
		true,
	)

	require.True(t, state.IsKeyspaceLevelGC)
	require.False(t, state.HasGCBarriers())
	require.True(t, state.HasGlobalGCBarriers())
	barriers, err := state.GetGlobalGCBarriers()
	require.NoError(t, err)
	require.Len(t, barriers, 1)
	require.Equal(t, "snapshot", barriers[0].BarrierID)
}

func TestPBToGCStateWithGlobalGCBarriers(t *testing.T) {
	reqStartTime := time.Now()
	base := &pdpb.GCState{
		TxnSafePoint: 10,
		GcSafePoint:  9,
	}

	absent := pbToGCStateWithGlobalGCBarriers(
		base,
		nil,
		reqStartTime,
		true,
	)
	require.False(t, absent.HasGlobalGCBarriers())
	_, err := absent.GetGlobalGCBarriers()
	require.Error(t, err)

	empty := pbToGCStateWithGlobalGCBarriers(
		base,
		&pdpb.GlobalGCBarriersInfo{},
		reqStartTime,
		true,
	)
	require.True(t, empty.HasGlobalGCBarriers())
	barriers, err := empty.GetGlobalGCBarriers()
	require.NoError(t, err)
	require.Empty(t, barriers)

	nonEmpty := pbToGCStateWithGlobalGCBarriers(
		base,
		&pdpb.GlobalGCBarriersInfo{
			Barriers: []*pdpb.GlobalGCBarrierInfo{
				{
					BarrierId:  "backup",
					BarrierTs:  20,
					TtlSeconds: 60,
				},
			},
		},
		reqStartTime,
		true,
	)
	require.True(t, nonEmpty.HasGlobalGCBarriers())
	barriers, err = nonEmpty.GetGlobalGCBarriers()
	require.NoError(t, err)
	require.Equal(t, "backup", barriers[0].BarrierID)
	require.Equal(t, uint64(20), barriers[0].BarrierTS)
	require.Equal(t, time.Minute, barriers[0].TTL)
}
