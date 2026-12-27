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

package keypath

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExtractStoreIDFromWeightPath(t *testing.T) {
	re := require.New(t)

	id, isLeader, err := ExtractStoreIDFromWeightPath(StoreLeaderWeightPath(101))
	re.NoError(err)
	re.Equal(uint64(101), id)
	re.True(isLeader)

	id, isLeader, err = ExtractStoreIDFromWeightPath(StoreRegionWeightPath(7))
	re.NoError(err)
	re.Equal(uint64(7), id)
	re.False(isLeader)

	for _, path := range []string{
		StoreWeightPathPrefix(),
		StoreWeightPathPrefix() + "7",
		StoreWeightPathPrefix() + "7/other",
		StoreWeightPathPrefix() + "x/leader",
	} {
		_, _, err = ExtractStoreIDFromWeightPath(path)
		re.Error(err, path)
	}
}
