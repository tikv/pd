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

package config

import (
	"math"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/utils/configutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
)

func TestAffinityRegionSizeConfig(t *testing.T) {
	defaultMerge, defaultSplit, keyRatio := uint64(256), uint64(1064), int64(10000)
	if kerneltype.IsNextGen() {
		defaultMerge, defaultSplit, keyRatio = 1024, 4136, 100000
	}
	require.Equal(t, keyRatio, AffinityRegionSizeToKeysRatio())

	for _, tc := range []struct {
		name                 string
		toml                 string
		mergeSize, splitSize uint64
	}{
		{"default", "", defaultMerge, defaultSplit},
		{"disabled", "max-affinity-merge-region-size = 0", 0, 0},
		{"small merge size", "max-affinity-merge-region-size = 10", 10, 80},
		{"explicit classic default", "max-affinity-merge-region-size = 256", 256, 1064},
		{"large merge size", "max-affinity-merge-region-size = 1600", 1600, 6440},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg ScheduleConfig
			meta, err := toml.Decode(tc.toml, &cfg)
			require.NoError(t, err)
			require.NoError(t, cfg.Adjust(configutil.NewConfigMetadata(&meta), false))
			require.Equal(t, tc.mergeSize, cfg.GetMaxAffinityMergeRegionSize())
			splitSize := AffinityRegionSplitSize(cfg.GetMaxAffinityMergeRegionSize())
			require.Equal(t, tc.splitSize, splitSize)
			maxSize, maxKeys := AffinityRegionLimits(splitSize)
			require.Equal(t, int64(tc.splitSize), maxSize)
			require.Equal(t, int64(tc.splitSize)*keyRatio, maxKeys)
		})
	}

	for _, tc := range []struct {
		name                 string
		mergeSize, splitSize uint64
	}{
		{"last size before split overflow", math.MaxUint64/4 - 10, math.MaxUint64 - 3},
		{"first size with split overflow", math.MaxUint64/4 - 9, math.MaxUint64},
		{"maximum int64", math.MaxInt64, math.MaxUint64},
		{"maximum uint64", math.MaxUint64, math.MaxUint64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			splitSize := AffinityRegionSplitSize(tc.mergeSize)
			require.Equal(t, tc.splitSize, splitSize)
			maxSize, maxKeys := AffinityRegionLimits(splitSize)
			require.Equal(t, int64(math.MaxInt64), maxSize)
			require.Equal(t, int64(math.MaxInt64), maxKeys)
		})
	}
	t.Run("first size with key overflow", func(t *testing.T) {
		size := math.MaxInt64/keyRatio + 1
		maxSize, maxKeys := AffinityRegionLimits(uint64(size))
		require.Equal(t, size, maxSize)
		require.Equal(t, int64(math.MaxInt64), maxKeys)
	})
}
