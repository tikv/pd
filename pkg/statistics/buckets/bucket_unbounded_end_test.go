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

package buckets

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func unboundedTestItem(keys []string, degrees []int) *BucketTreeItem {
	item := &BucketTreeItem{startKey: []byte(keys[0]), endKey: []byte(keys[len(keys)-1])}
	for i, degree := range degrees {
		item.stats = append(item.stats, &BucketStat{
			StartKey:  []byte(keys[i]),
			EndKey:    []byte(keys[i+1]),
			HotDegree: degree,
			Loads:     []uint64{},
		})
	}
	return item
}

func TestInheritUnboundedEndKeys(t *testing.T) {
	type bucketCase struct {
		oldKeys, newKeys []string
		oldDegrees, want []int
	}
	tests := []bucketCase{
		{[]string{"", "k", ""}, []string{"", "k", ""}, []int{5, 0}, []int{5, 0}},
		{[]string{"", "k", ""}, []string{"", "k", ""}, []int{0, 5}, []int{0, 5}},
		{[]string{"k", ""}, []string{"k", "m", "t", ""}, []int{5}, []int{5, 5, 5}},
		{[]string{"", "k", ""}, []string{"m", "t", ""}, []int{5, 4}, []int{4, 4}},
		{[]string{"", "k", "z"}, []string{"k", "m", "z"}, []int{5, 3}, []int{3, 3}},
		{[]string{"", "k"}, []string{"k", ""}, []int{5}, []int{0}},
	}
	for i, tc := range tests {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			old := unboundedTestItem(tc.oldKeys, tc.oldDegrees)
			item := unboundedTestItem(tc.newKeys, make([]int, len(tc.newKeys)-1))
			item.inherit([]*BucketTreeItem{old})
			got := make([]int, len(item.stats))
			for j, stat := range item.stats {
				got[j] = stat.HotDegree
			}
			require.Equal(t, tc.want, got)
		})
	}
}

func TestCloneBucketUnboundedEndKeys(t *testing.T) {
	origin := unboundedTestItem([]string{"", "k", "m", ""}, []int{1, 2, 3})
	tests := []struct {
		start, end string
		want       [][2]string
	}{
		{"", "k", [][2]string{{"", "k"}}},
		{"", "l", [][2]string{{"", "k"}, {"k", "l"}}},
		{"m", "", [][2]string{{"m", ""}}},
		{"", "", [][2]string{{"", "k"}, {"k", "m"}, {"m", ""}}},
		{"k", "m", [][2]string{{"k", "m"}}},
		{"n", "z", [][2]string{{"n", "z"}}},
	}
	for i, tc := range tests {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			cloned := origin.cloneBucketItemByRange([]byte(tc.start), []byte(tc.end))
			got := make([][2]string, 0, len(cloned.stats))
			for _, stat := range cloned.stats {
				got = append(got, [2]string{string(stat.StartKey), string(stat.EndKey)})
			}
			require.Equal(t, tc.want, got)
		})
	}
}
