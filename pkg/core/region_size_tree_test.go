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

package core

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestRegionSizeTreeMetrics(t *testing.T) {
	regions := NewRegionsInfo()
	tree := newRegionSizeTree(context.Background(), regions)
	regions.sizeTree.Store(tree)
	t.Cleanup(regions.StopRegionSizeTree)

	tree.notify(1, 2)
	tree.pendingMu.Lock()
	tree.pendingSince = time.Now().Add(-time.Second)
	tree.pendingMu.Unlock()
	tree.ready.Store(true)
	regions.CollectRegionSizeTreeMetrics()
	require.Equal(t, 1.0, testutil.ToFloat64(regionSizeTreeReadyGauge))
	require.Equal(t, 2.0, testutil.ToFloat64(regionSizeTreePendingGauge))
	require.GreaterOrEqual(t,
		testutil.ToFloat64(regionSizeTreeOldestPendingDurationGauge), 1.0,
	)

	tree.drain()
	regions.CollectRegionSizeTreeMetrics()
	require.Zero(t, testutil.ToFloat64(regionSizeTreePendingGauge))
	require.Zero(t, testutil.ToFloat64(regionSizeTreeOldestPendingDurationGauge))

	regions.StopRegionSizeTree()
	regions.CollectRegionSizeTreeMetrics()
	require.Zero(t, testutil.ToFloat64(regionSizeTreeReadyGauge))
}

func TestRegionSizeTreeIsNotReadyAfterContextCanceled(t *testing.T) {
	regions := NewRegionsInfo()
	regions.PutRegion(newRegionSizeTreeTestRegion(1, "a", "z", 1, 10))
	ctx, cancel := context.WithCancel(context.Background())
	regions.StartRegionSizeTree(ctx)
	t.Cleanup(regions.StopRegionSizeTree)

	tree := regions.sizeTree.Load()
	require.NotNil(t, tree)
	require.Eventually(t, tree.isReady, 5*time.Second, 10*time.Millisecond)
	cancel()

	// Queries must stop using the index as soon as its parent lifecycle ends,
	// even before StopRegionSizeTree removes the pointer.
	require.False(t, tree.isReady())
	_, ready := regions.GetRegionSizeByRangeFromSizeTree([]byte("a"), []byte("z"))
	require.False(t, ready)
	tree.wg.Wait()
	require.False(t, tree.ready.Load())
}

func TestRegionSizeTreeRebuildsAndScansInBatches(t *testing.T) {
	regions := NewRegionsInfo()
	regionCount := ScanRegionLimit + 2
	for i := range regionCount {
		endKey := fmt.Sprintf("%04d", i+1)
		switch i {
		case 0:
			endKey = "0000m"
		case regionCount - 1:
			endKey = ""
		}
		regions.PutRegion(newRegionSizeTreeTestRegion(
			uint64(i+1), fmt.Sprintf("%04d", i), endKey, 1, 1,
		))
	}

	require.Nil(t, regions.sizeTree.Load())
	_, ready := regions.GetRegionSizeByRangeFromSizeTree([]byte("0000"), []byte("9999"))
	require.False(t, ready)
	regions.t.lockCount.Store(0)
	startRegionSizeTreeForTest(t, regions)
	// Rebuild scans 1000 Regions at a time and does not reload every ID.
	require.Equal(t, int64(2), regions.t.lockCount.Load())
	requireTotalRegionSizeEventually(t, regions, int64(regionCount))
	require.Equal(t, int64(regionCount), getRegionSizeFromReadyTree(t, regions,
		[]byte("0000"), []byte("9999"),
	))

	for _, keyRange := range []struct {
		name     string
		startKey []byte
		endKey   []byte
		want     int64
	}{
		{name: "prefix", endKey: []byte("1001"), want: ScanRegionLimit + 1},
		{name: "suffix", startKey: []byte("0001"), want: ScanRegionLimit + 1},
		{name: "start inside region", startKey: []byte("0000a"), endKey: []byte("0002"), want: 2},
		{name: "start in gap", startKey: []byte("0000z"), endKey: []byte("0002"), want: 1},
	} {
		t.Run(keyRange.name, func(t *testing.T) {
			rootSize := regions.GetRegionSizeByRange(keyRange.startKey, keyRange.endKey)
			require.Equal(t, keyRange.want, rootSize)
			require.Equal(t, rootSize, getRegionSizeFromReadyTree(
				t, regions, keyRange.startKey, keyRange.endKey,
			))
		})
	}
	regions.StopRegionSizeTree()
	require.Nil(t, regions.sizeTree.Load())

	t.Run("empty tree", func(t *testing.T) {
		empty := NewRegionsInfo()
		startRegionSizeTreeForTest(t, empty)
		startKey, endKey := []byte("0000"), []byte("0002")
		rootSize := empty.GetRegionSizeByRange(startKey, endKey)
		require.Zero(t, rootSize)
		require.Equal(t, rootSize, getRegionSizeFromReadyTree(t, empty, startKey, endKey))
	})
}

func TestRegionSizeTreeRebuildInterruption(t *testing.T) {
	for _, test := range []struct {
		name  string
		reset bool
	}{
		{name: "cancel"},
		{name: "reset", reset: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			regions := NewRegionsInfo()
			regionCount := ScanRegionLimit + 1
			populateContiguousRegionsForTest(regions, regionCount)
			tree := newStoppedRegionSizeTreeForTest(t, regions)

			rebuildDone := make(chan bool, 1)
			defer func() {
				tree.cancel()
				<-rebuildDone
			}()
			var rootLockCount int64
			withRegionSizeTreeReadLock(tree, func() {
				regions.t.lockCount.Store(0)
				go func() {
					defer close(rebuildDone)
					rebuildDone <- tree.rebuild()
				}()
				require.Eventually(t, func() bool {
					return regions.t.lockCount.Load() > 0
				}, 5*time.Second, 10*time.Millisecond)

				// Interrupt while the first batch cannot acquire the size-tree
				// write lock. Even if that batch is applied, it is incomplete.
				if test.reset {
					regions.ResetRegionCache()
					regions.PutRegion(newRegionSizeTreeTestRegion(uint64(regionCount+1), "a", "z", 2, 40))
					require.False(t, tree.isReady())
				} else {
					tree.cancel()
				}
				rootLockCount = regions.t.lockCount.Load()
			})

			require.False(t, <-rebuildDone)
			require.Equal(t, rootLockCount, regions.t.lockCount.Load())
			tree.markReadyIfCurrent()
			require.False(t, tree.isReady())
			require.Less(t, regionSizeTreeLengthForTest(tree), regionCount)

			if test.reset {
				tree.drain()
				require.Equal(t, int64(40), getRegionSizeFromReadyTree(t, regions, nil, nil))
				require.Equal(t, 1, regionSizeTreeLengthForTest(tree))
			}
		})
	}
}

func TestRegionSizeTreePendingReconcileCanBeInterrupted(t *testing.T) {
	tests := []struct {
		name      string
		interrupt func(*regionSizeTree)
	}{
		{
			name: "cancel",
			interrupt: func(tree *regionSizeTree) {
				tree.cancel()
			},
		},
		{
			name: "reset",
			interrupt: func(tree *regionSizeTree) {
				tree.requestReset()
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			regions := NewRegionsInfo()
			regionCount := 2 * ScanRegionLimit
			pending := make(map[uint64]struct{}, regionCount)
			for i := range regionCount {
				regionID := uint64(i + 1)
				regions.PutRegion(newRegionSizeTreeTestRegion(
					regionID, fmt.Sprintf("%05d", i), fmt.Sprintf("%05d", i+1), 1, 1,
				))
				pending[regionID] = struct{}{}
			}

			tree := newRegionSizeTree(context.Background(), regions)
			reconcileDone := make(chan bool, 1)
			defer func() {
				tree.cancel()
				<-reconcileDone
			}()
			withRegionSizeTreeReadLock(tree, func() {
				regions.t.lockCount.Store(0)
				go func() {
					defer close(reconcileDone)
					reconcileDone <- tree.reconcilePending(pending)
				}()
				require.Eventually(t, func() bool {
					return regions.t.lockCount.Load() > 0
				}, 5*time.Second, 10*time.Millisecond)

				// Interrupt the first group before it can commit under the
				// size-tree write lock.
				test.interrupt(tree)
			})
			require.False(t, <-reconcileDone)
			require.Equal(t, ScanRegionLimit, regionSizeTreeLengthForTest(tree))
			require.Equal(t, int64((ScanRegionLimit+batchSearchSize-1)/batchSearchSize),
				regions.t.lockCount.Load())
		})
	}
}

func TestRegionSizeTreeReadLockIsolation(t *testing.T) {
	requireCompletes := func(t *testing.T, operation func(), message string) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			operation()
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal(message)
		}
	}

	t.Run("put_region", func(t *testing.T) {
		regions := NewRegionsInfo()
		tree := startRegionSizeTreeForTest(t, regions)
		regions.PutRegion(newRegionSizeTreeTestRegion(1, "a", "z", 1, 10))
		requireTotalRegionSizeEventually(t, regions, 10)

		// The synchronous root and subtree updates must finish while a
		// long-running query holds the size-tree read lock.
		withRegionSizeTreeReadLock(tree, func() {
			requireCompletes(t, func() {
				regions.PutRegion(newRegionSizeTreeTestRegion(1, "a", "z", 1, 20))
			}, "subtree update waited for the size-tree query")
			require.Equal(t, int64(20), regions.GetRegionSizeByRange(nil, nil))
			require.Equal(t, int64(20), regions.GetStoreLeaderRegionSize(1))
		})
		requireTotalRegionSizeEventually(t, regions, 20)
	})

	t.Run("reset_and_post_reset_put", func(t *testing.T) {
		regions := NewRegionsInfo()
		regions.PutRegion(newRegionSizeTreeTestRegion(1, "a", "m", 1, 10))
		regions.PutRegion(newRegionSizeTreeTestRegion(2, "m", "z", 1, 20))
		tree := newStoppedRegionSizeTreeForTest(t, regions, 1, 2)
		tree.markReadyIfCurrent()
		requireTotalRegionSizeEventually(t, regions, 30)

		startKey, endKey := []byte("a"), []byte("z")
		withRegionSizeTreeReadLock(tree, func() {
			require.True(t, tree.isReady())
			requireCompletes(t, regions.ResetRegionCache, "reset waited for the size-tree query")

			// A query that passed its first readiness check can still read the
			// old tree, but its final readiness check must reject that result.
			require.False(t, tree.isReady())
			require.Equal(t, int64(30), tree.getRegionSizeByRangeLocked(startKey, endKey))
			require.False(t, tree.isReady())
			// Let a second reader check readiness before the worker can queue
			// for the write lock and prevent new readers from entering.
			var ready bool
			requireCompletes(t, func() {
				_, ready = regions.GetRegionSizeByRangeFromSizeTree(startKey, endKey)
			}, "query waited for the size-tree worker")
			require.False(t, ready)

			tree.start()
			requireCompletes(t, func() {
				regions.PutRegion(newRegionSizeTreeTestRegion(3, "a", "z", 2, 40))
			}, "post-reset update waited for the size-tree query")
		})
		require.Eventually(t, func() bool {
			size, ready := regions.GetRegionSizeByRangeFromSizeTree(nil, nil)
			return regionSizeTreeLengthForTest(tree) == 1 && ready && size == 40
		}, 5*time.Second, 10*time.Millisecond)
	})
}

func TestRegionSizeTreeSplitMerge(t *testing.T) {
	for _, rightFirst := range []bool{false, true} {
		regions := NewRegionsInfo()
		startRegionSizeTreeForTest(t, regions)
		original := newRegionSizeTreeTestRegion(1, "a", "z", 1, 100)
		regions.PutRegion(original)
		requireTotalRegionSizeEventually(t, regions, 100)

		left := newRegionSizeTreeTestRegion(1, "a", "m", 2, 40)
		right := newRegionSizeTreeTestRegion(2, "m", "z", 2, 60)
		if rightFirst {
			regions.PutRegion(right)
			regions.PutRegion(left)
		} else {
			regions.PutRegion(left)
			regions.PutRegion(right)
		}
		require.Eventually(t, func() bool {
			tree := regions.sizeTree.Load()
			size, ready := regions.GetRegionSizeByRangeFromSizeTree(nil, nil)
			return tree != nil && regionSizeTreeLengthForTest(tree) == 2 &&
				ready && size == 100
		}, 5*time.Second, 10*time.Millisecond)

		merged := newRegionSizeTreeTestRegion(3, "a", "z", 3, 120)
		regions.PutRegion(merged)
		require.Eventually(t, func() bool {
			tree := regions.sizeTree.Load()
			size, ready := regions.GetRegionSizeByRangeFromSizeTree(nil, nil)
			return tree != nil && regionSizeTreeLengthForTest(tree) == 1 &&
				ready && size == 120
		}, 5*time.Second, 10*time.Millisecond)

		regions.StopRegionSizeTree()
	}
}

func TestRegionSizeTreeRemoveStaleRegionAfterSplit(t *testing.T) {
	re := require.New(t)
	a, m, z := []byte("a"), []byte("m"), []byte("z")
	regions := NewRegionsInfo()
	original := NewTestRegionInfo(1, 1, a, z, SetApproximateSize(100), SetRegionVersion(1))
	regions.PutRegion(original)
	startRegionSizeTreeForTest(t, regions)
	oldR := regions.GetRegion(original.GetID())

	// Root updates to the post-split range while the subtree still holds original [a, z).
	right := NewTestRegionInfo(original.GetID(), 1, m, z, SetApproximateSize(60), SetRegionVersion(2))
	left := NewTestRegionInfo(2, 1, a, m, SetApproximateSize(40), SetRegionVersion(2))
	_, err := regions.CheckAndPutRootTree(ContextTODO(), right)
	re.NoError(err)
	_, err = regions.CheckAndPutRootTree(ContextTODO(), left)
	re.NoError(err)

	regions.RemoveRegionIfExist(oldR.GetID())
	regions.CheckAndPutSubTree(left)
	re.Nil(regions.GetRegion(right.GetID()))
	re.Equal(1, regions.GetStoreLeaderCount(1))
	re.Equal(int64(40), regions.GetStoreLeaderRegionSize(1))
	re.Equal(int64(40), regions.GetRegionSizeByRange(a, z))
	re.Zero(regions.GetRegionSizeByRange(m, z))
	requireTotalRegionSizeEventually(t, regions, 40)
	re.Equal(int64(40), getRegionSizeFromReadyTree(t, regions, a, z))
	re.Zero(getRegionSizeFromReadyTree(t, regions, m, z))

	// Stale pre-split snapshot passed to RemoveRegion removes only from root/sizeTree,
	// and subsequent heartbeats for the same ID converge cleanly.
	regions.PutRegion(right)
	regions.RemoveRegion(oldR)
	re.Nil(regions.GetRegion(right.GetID()))
	requireTotalRegionSizeEventually(t, regions, 40)
	regions.PutRegion(right)
	re.Same(right, regions.GetRegion(right.GetID()))
	re.Equal(2, regions.GetStoreLeaderCount(1))
	re.Equal(int64(100), regions.GetStoreLeaderRegionSize(1))
	re.Equal(int64(100), regions.GetRegionSizeByRange(a, z))
	re.Equal(int64(60), regions.GetRegionSizeByRange(m, z))
	requireTotalRegionSizeEventually(t, regions, 100)
	re.Equal(int64(100), getRegionSizeFromReadyTree(t, regions, a, z))
	re.Equal(int64(60), getRegionSizeFromReadyTree(t, regions, m, z))
}

func TestRegionSizeTreePendingCoalescing(t *testing.T) {
	t.Run("delayed_merge_children", func(t *testing.T) {
		re := require.New(t)
		regions := NewRegionsInfo()
		merged := newRegionSizeTreeTestRegion(3, "a", "z", 3, 120)
		regions.PutRegion(merged)
		tree := newStoppedRegionSizeTreeForTest(t, regions, merged.GetID())

		tree.notify(1, 2)
		tree.pendingMu.Lock()
		pendingCount := len(tree.pending)
		tree.pendingMu.Unlock()
		re.Equal(2, pendingCount)
		tree.drain()

		re.Equal(1, regionSizeTreeLengthForTest(tree))
		re.Equal(int64(120), regionSizeTreeSizeForTest(tree))
	})

	t.Run("remove_and_same_id_replace", func(t *testing.T) {
		re := require.New(t)
		regions := NewRegionsInfo()
		original := newRegionSizeTreeTestRegion(1, "a", "z", 1, 10)
		regions.PutRegion(original)
		tree := newStoppedRegionSizeTreeForTest(t, regions, original.GetID())

		regions.RemoveRegionIfExist(original.GetID())
		replacement := newRegionSizeTreeTestRegion(1, "a", "z", 2, 40)
		regions.PutRegion(replacement)
		tree.pendingMu.Lock()
		pendingCount := len(tree.pending)
		_, pending := tree.pending[replacement.GetID()]
		tree.pendingMu.Unlock()
		re.Equal(1, pendingCount)
		re.True(pending)
		tree.drain()

		re.Equal(1, regionSizeTreeLengthForTest(tree))
		re.Equal(int64(40), regionSizeTreeSizeForTest(tree))
	})

	tests := []struct {
		name      string
		putRegion func(*RegionsInfo, *RegionInfo) ([]*RegionInfo, error)
	}{
		{
			name: "check-and-put-region",
			putRegion: func(regions *RegionsInfo, region *RegionInfo) ([]*RegionInfo, error) {
				return regions.CheckAndPutRegion(region), nil
			},
		},
		{
			name: "atomic-check-and-put-region",
			putRegion: func(regions *RegionsInfo, region *RegionInfo) ([]*RegionInfo, error) {
				return regions.AtomicCheckAndPutRegion(ContextTODO(), region)
			},
		},
		{
			name: "check-and-put-root-tree",
			putRegion: func(regions *RegionsInfo, region *RegionInfo) ([]*RegionInfo, error) {
				return regions.CheckAndPutRootTree(ContextTODO(), region)
			},
		},
		{
			name: "set-region",
			putRegion: func(regions *RegionsInfo, region *RegionInfo) ([]*RegionInfo, error) {
				_, overlaps, _ := regions.SetRegion(region)
				return overlaps, nil
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			re := require.New(t)
			regions := NewRegionsInfo()
			original := newRegionSizeTreeTestRegion(1, "a", "z", 1, 10)
			regions.PutRegion(original)
			tree := newStoppedRegionSizeTreeForTest(t, regions, original.GetID())

			replacement := newRegionSizeTreeTestRegion(2, "a", "z", 2, 20)
			overlaps, err := test.putRegion(regions, replacement)
			re.NoError(err)
			re.Len(overlaps, 1)
			re.Equal(original.GetID(), overlaps[0].GetID())
			regions.RemoveRegion(replacement)

			re.Nil(regions.GetRegion(original.GetID()))
			re.Nil(regions.GetRegion(replacement.GetID()))
			tree.drain()
			re.Zero(regionSizeTreeLengthForTest(tree))
			re.Zero(regionSizeTreeSizeForTest(tree))
		})
	}
}

func populateContiguousRegionsForTest(regions *RegionsInfo, regionCount int) {
	for i := range regionCount {
		endKey := fmt.Sprintf("%04d", i+1)
		if i == regionCount-1 {
			endKey = ""
		}
		regions.PutRegion(newRegionSizeTreeTestRegion(
			uint64(i+1), fmt.Sprintf("%04d", i), endKey, 1, 1,
		))
	}
}

// Install an index without starting its worker so notifications can accumulate.
func newStoppedRegionSizeTreeForTest(t *testing.T, regions *RegionsInfo, initialIDs ...uint64) *regionSizeTree {
	tree := newRegionSizeTree(t.Context(), regions)
	tree.reconcileIDs(initialIDs)
	regions.sizeTree.Store(tree)
	t.Cleanup(regions.StopRegionSizeTree)
	return tree
}

func withRegionSizeTreeReadLock(tree *regionSizeTree, run func()) {
	tree.mu.RLock()
	defer tree.mu.RUnlock()
	run()
}

func startRegionSizeTreeForTest(t *testing.T, regions *RegionsInfo) *regionSizeTree {
	ctx, cancel := context.WithCancel(context.Background())
	regions.StartRegionSizeTree(ctx)
	t.Cleanup(func() {
		regions.StopRegionSizeTree()
		cancel()
	})
	tree := regions.sizeTree.Load()
	require.NotNil(t, tree)
	require.Eventually(t, tree.isReady, 5*time.Second, 10*time.Millisecond)
	return tree
}

func requireTotalRegionSizeEventually(t *testing.T, regions *RegionsInfo, expected int64) {
	require.Eventually(t, func() bool {
		size, ready := regions.GetRegionSizeByRangeFromSizeTree(nil, nil)
		return ready && size == expected
	}, 5*time.Second, 10*time.Millisecond)
}

func getRegionSizeFromReadyTree(t *testing.T, regions *RegionsInfo, startKey, endKey []byte) int64 {
	size, ready := regions.GetRegionSizeByRangeFromSizeTree(startKey, endKey)
	require.True(t, ready)
	return size
}

func regionSizeTreeLengthForTest(tree *regionSizeTree) int {
	tree.mu.RLock()
	defer tree.mu.RUnlock()
	return tree.tree.Len()
}

func regionSizeTreeSizeForTest(tree *regionSizeTree) int64 {
	tree.mu.RLock()
	defer tree.mu.RUnlock()
	return tree.getRegionSizeByRangeLocked(nil, nil)
}

func newRegionSizeTreeTestRegion(id uint64, startKey, endKey string, version uint64, size int64) *RegionInfo {
	return NewTestRegionInfo(id, 1, []byte(startKey), []byte(endKey), SetApproximateSize(size), SetRegionVersion(version))
}
