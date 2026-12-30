// Copyright 2025 TiKV Project Authors.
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

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
)

type transactionalDeleteGuardStorage struct {
	storage.Storage
}

func (transactionalDeleteGuardStorage) DeleteResourceGroupSetting(uint32, string) error {
	return errors.New("direct setting delete should use a transaction")
}

func (transactionalDeleteGuardStorage) DeleteResourceGroupStates(uint32, string) error {
	return errors.New("direct state delete should use a transaction")
}

func newTestResourceGroup(name string, priority uint32, fillRate uint64, burstLimit int64) *rmpb.ResourceGroup {
	return &rmpb.ResourceGroup{
		Name:     name,
		Mode:     rmpb.GroupMode_RUMode,
		Priority: priority,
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

func mustMarshalResourceGroup(t *testing.T, group *rmpb.ResourceGroup) string {
	t.Helper()
	data, err := proto.Marshal(group)
	require.NoError(t, err)
	return string(data)
}

func mustLoadGroupKey(t *testing.T, store kv.BaseReadWrite, key string) string {
	t.Helper()
	value, err := store.Load(key)
	require.NoError(t, err)
	return value
}

func mustReadGroupSettings(t *testing.T, store storage.Storage, name string) groupSettings {
	t.Helper()
	settings, err := resolveResourceGroupSettings(t.Context(), store, 100, name, ResourceGroupWriteRoleLegacyAll, true)
	require.NoError(t, err)
	require.NotNil(t, settings.group)
	return settings
}

func TestInitDefaultResourceGroup(t *testing.T) {
	re := require.New(t)

	krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
	re.NotNil(krgm)
	re.Equal(uint32(1), krgm.keyspaceID)
	re.Empty(krgm.groups)

	// No default resource group initially.
	_, exists := krgm.groups[DefaultResourceGroupName]
	re.False(exists)

	// Initialize the default resource group.
	krgm.initDefaultResourceGroup()

	// Verify the default resource group is created.
	defaultGroup, exists := krgm.groups[DefaultResourceGroupName]
	re.True(exists)
	re.Equal(DefaultResourceGroupName, defaultGroup.Name)
	re.Equal(rmpb.GroupMode_RUMode, defaultGroup.Mode)
	re.Equal(uint32(middlePriority), defaultGroup.Priority)

	// Verify the default resource group has unlimited rate and burst limit.
	re.Equal(float64(UnlimitedRate), defaultGroup.getFillRate())
	re.Equal(int64(UnlimitedBurstLimit), defaultGroup.getBurstLimit())
}

type groupTxnStorage struct {
	storage.Storage
	beforeCommit func() error
	afterCommit  func(int64) error
	attempts     int
}

func (s *groupTxnStorage) RunInTxnWithRevision(ctx context.Context, f func(kv.Txn) error) (int64, error) {
	s.attempts++
	before, after := s.beforeCommit, s.afterCommit
	s.beforeCommit, s.afterCommit = nil, nil
	revision, err := s.Storage.RunInTxnWithRevision(ctx, func(txn kv.Txn) error {
		if err := f(txn); err != nil || before == nil {
			return err
		}
		return before()
	})
	if err == nil && after != nil {
		err = after(revision)
	}
	return revision, err
}

func TestAddResourceGroup(t *testing.T) {
	re := require.New(t)

	krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())

	// Test adding invalid resource group (empty name).
	group := &rmpb.ResourceGroup{
		Name: "",
		Mode: rmpb.GroupMode_RUMode,
	}
	err := krgm.addResourceGroup(group)
	re.Error(err)
	// Test adding invalid resource group (too long name).
	group = &rmpb.ResourceGroup{
		Name: "test_the_resource_group_name_is_too_long",
		Mode: rmpb.GroupMode_RUMode,
	}
	err = krgm.addResourceGroup(group)
	re.Error(err)

	// Test adding a valid resource group.
	group = &rmpb.ResourceGroup{
		Name:     "test_group",
		Mode:     rmpb.GroupMode_RUMode,
		Priority: 5,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   100,
					BurstLimit: 200,
				},
			},
		},
	}
	err = krgm.addResourceGroup(group)
	re.NoError(err)

	// Verify the group was added.
	addedGroup, exists := krgm.groups["test_group"]
	re.True(exists)
	re.Equal(group.GetName(), addedGroup.Name)
	re.Equal(group.GetMode(), addedGroup.Mode)
	re.Equal(group.GetPriority(), addedGroup.Priority)
	re.Equal(
		float64(group.GetRUSettings().GetRU().GetSettings().GetFillRate()),
		addedGroup.getFillRate(),
	)
	re.Equal(group.GetRUSettings().GetRU().GetSettings().GetBurstLimit(), addedGroup.RUSettings.RU.getBurstLimitSetting())
}

func grantTestRU(group *ResourceGroup, amount float64) float64 {
	return group.RequestRU(time.Now(), amount, 1000, 1, nil, nil).GetGrantedTokens().GetTokens()
}

func TestAddPublication(t *testing.T) {
	const name = DefaultResourceGroupName
	re := require.New(t)
	svc, store := newCSETestService(t)
	krgm := svc.manager.getOrCreateKeyspaceResourceGroupManager(100, false)
	re.NoError(krgm.addResourceGroup(newTestResourceGroup(name, 5, 300, 600)))
	live := krgm.getMutableResourceGroup(name)
	re.Equal(7.0, grantTestRU(live, 7))
	added := newTestResourceGroup(name, 5, 0, 600)
	added.RUSettings.RU.Tokens = 40
	replace := func(afterCommit func(int64) error) {
		t.Helper()
		store.afterCommit = afterCommit
		re.NoError(krgm.addResourceGroup(added))
		live = krgm.getServingGroup(keyspaceIDValue(100), "100")
		re.Equal(40.0, live.getRUToken())
		re.Equal(7.0, grantTestRU(live, 7))
		re.Equal(float64(defaultRefillRate), live.getFillRate())
	}

	// A numeric Get cannot publish Add on the serving bucket.
	live.overrideFillRate(100)
	replace(func(int64) error {
		before := live.GetGroupStates()
		re.Equal(uint64(300), getCSETestGroup(t, svc, "100").RUSettings.RU.Settings.FillRate)
		re.Equal(before, live.GetGroupStates())
		re.Equal(100.0, live.getFillRate())
		return nil
	})
	// The settings watch can arrive before Add installs the initial balance.
	replace(func(rev int64) error {
		re.NoError(krgm.upsertResourceGroupFromRaw(name, mustMarshalResourceGroup(t, added), rev, 0))
		re.Zero(live.getFillRate())
		grant := requestTestTokens(t, svc, name, 0)
		re.NotNil(grant)
		re.Zero(grant.Tokens)
		return nil
	})
	store.afterCommit = func(rev int64) error {
		newer := newTestResourceGroup(name, 5, 700, 600)
		return krgm.upsertResourceGroupFromRaw(name, mustMarshalResourceGroup(t, newer), rev+1, 0)
	}
	re.NoError(krgm.addResourceGroup(added))
	re.Equal(700.0, krgm.getMutableResourceGroup(name).getFillRate())
}

func TestResourceGroupRejectsUnsupportedModes(t *testing.T) {
	for _, mode := range []rmpb.GroupMode{
		rmpb.GroupMode_Unknown,
		rmpb.GroupMode_RawMode,
		rmpb.GroupMode(-1),
		rmpb.GroupMode(3),
	} {
		for _, operation := range []struct {
			name     string
			existing bool
			apply    func(*keyspaceResourceGroupManager, *rmpb.ResourceGroup) error
		}{
			{name: "add", apply: (*keyspaceResourceGroupManager).addResourceGroup},
			{name: "load", apply: func(krgm *keyspaceResourceGroupManager, group *rmpb.ResourceGroup) error {
				return krgm.addResourceGroupFromRaw(group.Name, mustMarshalResourceGroup(t, group), 0)
			}},
			{name: "watch_insert", apply: func(krgm *keyspaceResourceGroupManager, group *rmpb.ResourceGroup) error {
				return krgm.upsertResourceGroupFromRaw(group.Name, mustMarshalResourceGroup(t, group), 1, 0)
			}},
			{name: "watch_update", existing: true, apply: func(krgm *keyspaceResourceGroupManager, group *rmpb.ResourceGroup) error {
				return krgm.upsertResourceGroupFromRaw(group.Name, mustMarshalResourceGroup(t, group), 3, 0)
			}},
			{name: "modify", existing: true, apply: (*keyspaceResourceGroupManager).modifyResourceGroup},
		} {
			t.Run(fmt.Sprintf("mode_%d/%s", mode, operation.name), func(t *testing.T) {
				re := require.New(t)
				store := storage.NewStorageWithMemoryBackend()
				krgm := newKeyspaceResourceGroupManager(1, store)
				group := newTestResourceGroup("test_group", 5, 100, 200)
				var original *ResourceGroup
				if operation.existing {
					re.NoError(krgm.addResourceGroup(group))
					original = krgm.groups[group.Name].Clone(true)
				}
				settingsPath := keypath.KeyspaceResourceGroupSettingPath(1, group.Name)
				originalSettings, err := store.Load(settingsPath)
				re.NoError(err)
				statesPath := keypath.KeyspaceResourceGroupStatePath(1, group.Name)
				originalStates, err := store.Load(statesPath)
				re.NoError(err)

				group.Mode = mode
				group.Priority = 9
				err = operation.apply(krgm, group)
				re.ErrorIs(err, errs.ErrInvalidGroup)
				if original != nil {
					re.Equal(original, krgm.groups[group.Name].Clone(true))
				} else {
					re.Empty(krgm.groups)
				}
				settings, err := store.Load(settingsPath)
				re.NoError(err)
				re.Equal(originalSettings, settings)
				states, err := store.Load(statesPath)
				re.NoError(err)
				re.Equal(originalStates, states)
			})
		}
	}
}

func TestModifyResourceGroup(t *testing.T) {
	re := require.New(t)

	krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())

	// Add a resource group first.
	group := &rmpb.ResourceGroup{
		Name:     "test_group",
		Mode:     rmpb.GroupMode_RUMode,
		Priority: 5,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   100,
					BurstLimit: 200,
				},
			},
		},
	}
	err := krgm.addResourceGroup(group)
	re.NoError(err)

	// Modify the resource group.
	modifiedGroup := &rmpb.ResourceGroup{
		Name:     "test_group",
		Mode:     rmpb.GroupMode_RUMode,
		Priority: 10,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   200,
					BurstLimit: 300,
				},
			},
		},
	}
	err = krgm.modifyResourceGroup(modifiedGroup)
	re.NoError(err)

	// Verify the group was modified.
	updatedGroup, exists := krgm.groups["test_group"]
	re.True(exists)
	re.Equal(modifiedGroup.GetName(), updatedGroup.Name)
	re.Equal(modifiedGroup.GetPriority(), updatedGroup.Priority)
	re.Equal(
		float64(modifiedGroup.GetRUSettings().GetRU().GetSettings().GetFillRate()),
		updatedGroup.getFillRate(),
	)
	re.Equal(modifiedGroup.GetRUSettings().GetRU().GetSettings().GetBurstLimit(), updatedGroup.RUSettings.RU.getBurstLimitSetting())

	// Try to modify a non-existent group.
	nonExistentGroup := &rmpb.ResourceGroup{
		Name: "non_existent",
		Mode: rmpb.GroupMode_RUMode,
	}
	err = krgm.modifyResourceGroup(nonExistentGroup)
	re.Error(err)
}

func TestModifyInitializedFillRate(t *testing.T) {
	re := require.New(t)
	for _, bootstrap := range []bool{false, true} {
		store := &groupTxnStorage{Storage: storage.NewStorageWithMemoryBackend()}
		krgm := newKeyspaceResourceGroupManager(100, store)
		key := keypath.KeyspaceResourceGroupSettingPath(100, "g")
		re.NoError(krgm.addResourceGroup(&rmpb.ResourceGroup{Name: "g", Mode: rmpb.GroupMode_RUMode}))
		re.Nil(krgm.getMutableResourceGroup("g").RequestRU(time.Now(), 10, 1000, 1, nil, nil))
		re.NoError(krgm.modifyResourceGroup(newTestResourceGroup("g", 5, 0, 200)))
		if bootstrap { // Embedded PD bootstraps without settings revisions.
			krgm = newKeyspaceResourceGroupManager(100, store)
			re.NoError(krgm.addResourceGroupFromRaw("g", mustLoadGroupKey(t, store, key), 0))
		}
		live := krgm.getMutableResourceGroup("g")
		if bootstrap {
			re.Equal(10.0, grantTestRU(live, 10))
		} else {
			// First use can race with publication of the partial edit.
			store.afterCommit = func(int64) error {
				re.Equal(10.0, grantTestRU(live, 10))
				return nil
			}
		}
		patch := newTestResourceGroup("g", 7, 0, 200)
		patch.RUSettings.RU.Settings = nil
		re.NoError(krgm.modifyResourceGroup(patch))
		re.Equal(7.0, live.getPriority())
		re.Equal(float64(defaultRefillRate), live.getFillRate())
		re.Equal(10.0, grantTestRU(live, 10))
		re.NoError(krgm.modifyResourceGroup(newTestResourceGroup("g", 7, 0, 200)))
		re.Zero(live.getFillRate())
		re.Zero(grantTestRU(live, 10))
		re.Zero(mustReadGroupSettings(t, store, "g").group.RUSettings.RU.Settings.FillRate)
	}
}

func TestPartialModifyReservedDefault(t *testing.T) {
	const name = DefaultResourceGroupName
	for _, persisted := range []bool{false, true} {
		t.Run(fmt.Sprintf("persisted=%t", persisted), func(t *testing.T) {
			re := require.New(t)
			store := storage.NewStorageWithMemoryBackend()
			krgm := newKeyspaceResourceGroupManager(constant.NullKeyspaceID, store)
			krgm.ensureReservedDefaultGroupInCache()
			if persisted {
				// Another writer saved the default, but its watch event has not arrived.
				re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, name,
					newDefaultResourceGroup().IntoProtoResourceGroup(constant.NullKeyspaceID)))
			}

			patch := &rmpb.ResourceGroup{
				Name:       name,
				Mode:       rmpb.GroupMode_RUMode,
				Priority:   12,
				RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Tokens: 5}},
			}
			re.NoError(krgm.modifyResourceGroup(patch))
			check := func() {
				live := krgm.getMutableResourceGroup(name)
				re.Equal(12.0, live.getPriority())
				re.Equal(5.0, live.getRUToken())
				re.NotNil(live.RUSettings.RU.Settings)
				re.Equal(float64(UnlimitedRate), live.getFillRate())
				re.Equal(int64(UnlimitedBurstLimit), live.getBurstLimit())
			}
			check()

			// The watch event of the same revision is skipped, so it cannot repair the cache.
			raw := mustLoadGroupKey(t, store, keypath.KeyspaceResourceGroupSettingPath(constant.NullKeyspaceID, name))
			re.NoError(krgm.upsertResourceGroupFromRaw(name, raw, krgm.settingsRevisions[name], 0))
			check()
			re.Equal(10.0, grantTestRU(krgm.getMutableResourceGroup(name), 10))
		})
	}
}

func TestWatchZeroFillRate(t *testing.T) {
	re := require.New(t)
	store := storage.NewStorageWithMemoryBackend()
	pd := newKeyspaceResourceGroupManager(100, store, ResourceGroupWriteRolePDMetaOnly)
	rm := newKeyspaceResourceGroupManager(100, store)
	key := keypath.KeyspaceResourceGroupSettingPath(100, "g")
	watch := func() {
		re.NoError(rm.upsertResourceGroupFromRaw("g", mustLoadGroupKey(t, store, key), pd.settingsRevisions["g"], 0))
	}
	re.NoError(pd.addResourceGroup(newTestResourceGroup("g", 5, 0, 200)))
	watch()
	live := rm.getMutableResourceGroup("g")
	re.Equal(10.0, grantTestRU(live, 10))
	re.Equal(float64(defaultRefillRate), live.getFillRate())

	// The serving RM sees only complete settings, never PD's original patch.
	for _, rate := range []uint64{0, defaultRefillRate, 0} {
		re.NoError(pd.modifyResourceGroup(newTestResourceGroup("g", 7, rate, 200)))
		watch()
		re.Equal(float64(rate), live.getFillRate())
	}
	re.Zero(grantTestRU(live, 10))
}

func TestConcurrentModifyTokenDeltas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		store := &groupTxnStorage{Storage: storage.NewStorageWithMemoryBackend()}
		krgm := newKeyspaceResourceGroupManager(100, store, ResourceGroupWriteRolePDMetaOnly)
		group := newTestResourceGroup("g", 5, 300, 600)
		group.RUSettings.RU.Tokens = 10
		re.NoError(krgm.addResourceGroup(group))
		release := make(chan struct{})
		store.afterCommit = func(int64) error {
			<-release
			return nil
		}
		done := make(chan error, 2)
		modify := func(delta float64) {
			patch := newTestResourceGroup("g", 5, 300, 600)
			patch.RUSettings.RU.Tokens = delta
			done <- krgm.modifyResourceGroup(patch)
		}
		go modify(11)
		synctest.Wait() // First delta committed but not yet published.
		go modify(7)
		synctest.Wait()
		close(release)
		re.NoError(<-done)
		re.NoError(<-done)
		re.Equal(28.0, krgm.getMutableResourceGroup("g").getRUToken())

		// A cold load relies on the settings balance in metadata-only mode.
		re.Equal(28.0, mustReadGroupSettings(t, store, "g").group.RUSettings.RU.Tokens)
	})
}

func TestModifyDefaultDuringCSELookup(t *testing.T) {
	const name = DefaultResourceGroupName
	for order, wantRate := range map[string]float64{
		"modify_first": 700, "lookup_before_response": 700, "newer_watch": 900, "save_failed": 300,
	} {
		t.Run(order, func(t *testing.T) {
			re := require.New(t)
			svc, store := newCSETestService(t)
			re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, "100", newTestResourceGroup("100", 5, 300, 0)))
			krgm := svc.manager.getOrCreateKeyspaceResourceGroupManager(100, false)
			krgm.ensureReservedDefaultGroupInCache()
			live := krgm.getMutableResourceGroup(name)
			live.SetStatesIntoResourceGroup(&GroupStates{RU: &GroupTokenBucketState{Tokens: 13}})
			// Pause migration between the settings commit and cache publication.
			resolved, err := resolveResourceGroupSettings(t.Context(), store, 100, "100", krgm.writeRole, false)
			re.NoError(err)
			store.beforeCommit = func() error {
				re.True(krgm.TryLock(), "storage I/O must not block accounting")
				krgm.Unlock()
				live.UpdateRUConsumption(&rmpb.Consumption{RRU: 7})
				if order == "save_failed" {
					return context.DeadlineExceeded
				}
				return nil
			}
			store.afterCommit = func(rev int64) error {
				switch order {
				case "lookup_before_response":
					getCSETestGroup(t, svc, "100")
				case "newer_watch":
					newer := newTestResourceGroup(name, 9, 900, 0)
					return krgm.upsertResourceGroupFromRaw(name, mustMarshalResourceGroup(t, newer), rev+1, 0)
				}
				return nil
			}
			patch := newTestResourceGroup(name, 7, 700, 0)
			patch.RUSettings.RU.Tokens = 11
			err = krgm.modifyResourceGroup(patch)
			if order == "save_failed" {
				re.ErrorIs(err, context.DeadlineExceeded)
				re.Nil(krgm.getServingGroup(keyspaceIDValue(100), "100"))
				re.Equal(13.0, live.getRUToken())
			} else {
				re.NoError(err)
				re.Same(live, krgm.getServingGroup(keyspaceIDValue(100), "100"))
				re.Equal(24.0, live.getRUToken())
			}
			re.Same(live, krgm.cacheResolvedGroup("100", resolved))
			re.Equal(wantRate, live.getFillRate())
			re.Equal(7.0, live.RUConsumption.GetRRU())
		})
	}
}

func TestModifyResourceGroupRevisionConflict(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	for name, concurrent := range map[string]uint64{"partial": 700, "zero": 0, "explicit": 700} {
		store := &groupTxnStorage{Storage: storage.NewStorageWithEtcdBackend(client)}
		krgm := newKeyspaceResourceGroupManager(100, store)
		re.NoError(krgm.addResourceGroup(newTestResourceGroup(name, 5, 0, 0)))
		live := krgm.getMutableResourceGroup(name)
		live.RequestRU(time.Now(), 0, 1000, 1, nil, nil)
		re.Equal(float64(defaultRefillRate), live.getFillRate())
		// Even a same-value write of zero invalidates the first snapshot.
		store.beforeCommit = func() error {
			return store.SaveResourceGroupSetting(100, name, newTestResourceGroup(name, 5, concurrent, 0))
		}
		patch := newTestResourceGroup(name, 5, 500, 0)
		patch.RUSettings.RU.Tokens = 11
		want := concurrent
		if name == "explicit" {
			want = 500
		} else {
			patch.RUSettings.RU.Settings = nil
		}
		re.NoError(krgm.modifyResourceGroup(patch))
		re.Equal(3, store.attempts, "Add and two Modify attempts")
		stored := mustReadGroupSettings(t, store, name)
		re.Equal(want, stored.group.RUSettings.RU.Settings.FillRate)
		re.Equal(stored.revision, krgm.settingsRevisions[name])
		re.Equal(float64(want), live.getFillRate())
		re.Equal(11.0, live.getRUToken())
	}
}

func TestModifyResourceGroupRecreated(t *testing.T) {
	re := require.New(t)
	store := &groupTxnStorage{Storage: storage.NewStorageWithMemoryBackend()}
	krgm := newKeyspaceResourceGroupManager(100, store)
	patch := newTestResourceGroup("g", 5, 300, 0)
	re.NoError(krgm.addResourceGroup(patch))
	store.afterCommit = func(int64) error {
		re.NoError(krgm.deleteResourceGroup("g"))
		return krgm.addResourceGroup(newTestResourceGroup("g", 5, 900, 0))
	}
	patch.RUSettings.RU.Tokens = 11
	re.NoError(krgm.modifyResourceGroup(patch))
	re.Zero(krgm.getMutableResourceGroup("g").getRUToken())
}

func TestDeleteResourceGroupBehavior(t *testing.T) {
	t.Run("removes_group_and_tracker_from_cache", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		group := newTestResourceGroup("test_group", 5, 100, 200)
		re.NoError(krgm.addResourceGroup(group))
		krgm.groupRUTrackers[group.GetName()] = newGroupRUTracker()

		re.NotNil(krgm.getResourceGroup(group.GetName(), false))
		re.NoError(krgm.deleteResourceGroup(group.GetName()))
		re.Nil(krgm.getResourceGroup(group.GetName(), false))
		_, ok := krgm.groupRUTrackers[group.GetName()]
		re.False(ok)

		krgm.initDefaultResourceGroup()
		re.Error(krgm.deleteResourceGroup(DefaultResourceGroupName))
		re.NotNil(krgm.getResourceGroup(DefaultResourceGroupName, false))
	})

	t.Run("uses_transactional_delete", func(t *testing.T) {
		re := require.New(t)

		memStorage := transactionalDeleteGuardStorage{Storage: storage.NewStorageWithMemoryBackend()}
		krgm := newKeyspaceResourceGroupManager(1, memStorage)
		group := newTestResourceGroup("test_group", 5, 100, 200)

		re.NoError(krgm.addResourceGroup(group))
		re.NoError(krgm.deleteResourceGroup(group.GetName()))
		re.Nil(krgm.getResourceGroup(group.GetName(), false))

		settingsValue, err := memStorage.Load(keypath.KeyspaceResourceGroupSettingPath(1, group.GetName()))
		re.NoError(err)
		re.Empty(settingsValue)

		statesValue, err := memStorage.Load(keypath.KeyspaceResourceGroupStatePath(1, group.GetName()))
		re.NoError(err)
		re.Empty(statesValue)
	})

	t.Run("clears_persisted_states_in_metadata_only_role", func(t *testing.T) {
		re := require.New(t)

		memStorage := storage.NewStorageWithMemoryBackend()
		krgm := newKeyspaceResourceGroupManager(1, memStorage, ResourceGroupWriteRolePDMetaOnly)
		group := newTestResourceGroup("test_group", 5, 100, 200)
		re.NoError(krgm.addResourceGroup(group))

		now := time.Now()
		re.NoError(memStorage.SaveResourceGroupStates(1, group.Name, &GroupStates{
			RU: &GroupTokenBucketState{
				Tokens:     321,
				LastUpdate: &now,
			},
			RUConsumption: &rmpb.Consumption{RRU: 11, WRU: 22},
		}))

		stateCount := 0
		re.NoError(memStorage.LoadResourceGroupStates(func(keyspaceID uint32, name, _ string) {
			if keyspaceID == 1 && name == group.Name {
				stateCount++
			}
		}))
		re.Equal(1, stateCount)

		re.NoError(krgm.deleteResourceGroup(group.Name))

		stateCount = 0
		re.NoError(memStorage.LoadResourceGroupStates(func(keyspaceID uint32, name, _ string) {
			if keyspaceID == 1 && name == group.Name {
				stateCount++
			}
		}))
		re.Zero(stateCount)
	})

	t.Run("cache_only_helper_removes_group_and_tracker", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		group := newTestResourceGroup("test_group", 5, 100, 200)
		re.NoError(krgm.addResourceGroup(group))
		krgm.groupRUTrackers[group.Name] = newGroupRUTracker()

		krgm.deleteResourceGroupFromCache(group.Name, 3)
		re.Nil(krgm.getMutableResourceGroup(group.Name))
		_, ok := krgm.groupRUTrackers[group.Name]
		re.False(ok)
	})
}

func TestGetResourceGroup(t *testing.T) {
	re := require.New(t)

	krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())

	// Add a resource group.
	group := &rmpb.ResourceGroup{
		Name:     "test_group",
		Mode:     rmpb.GroupMode_RUMode,
		Priority: 5,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   100,
					BurstLimit: 200,
				},
			},
		},
	}
	err := krgm.addResourceGroup(group)
	re.NoError(err)

	// Get the resource group without stats.
	retrievedGroup := krgm.getResourceGroup(group.GetName(), false)
	re.NotNil(retrievedGroup)
	re.Equal(group.GetName(), retrievedGroup.Name)
	re.Equal(group.GetMode(), retrievedGroup.Mode)
	re.Equal(group.GetPriority(), retrievedGroup.Priority)

	// Get a non-existent group.
	nonExistentGroup := krgm.getResourceGroup("non_existent", false)
	re.Nil(nonExistentGroup)
}

func TestGetResourceGroupList(t *testing.T) {
	re := require.New(t)

	krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())

	// Add some resource groups.
	for i := 1; i <= 3; i++ {
		name := "group" + string(rune('0'+i))
		group := &rmpb.ResourceGroup{
			Name:     name,
			Mode:     rmpb.GroupMode_RUMode,
			Priority: uint32(i),
		}
		err := krgm.addResourceGroup(group)
		re.NoError(err)
	}

	// Get all resource groups.
	groups, ready := krgm.getResourceGroupList(false, false)
	re.False(ready)
	re.Len(groups, 3)

	// Verify groups are sorted by name.
	re.Equal("group1", groups[0].Name)
	re.Equal("group2", groups[1].Name)
	re.Equal("group3", groups[2].Name)

	krgm.initDefaultResourceGroup()
	groups, ready = krgm.getResourceGroupList(false, true)
	re.True(ready)
	re.Len(groups, 4)
	groups, _ = krgm.getResourceGroupList(false, false)
	re.Len(groups, 3)

	krgm.deleteResourceGroupFromCache(DefaultResourceGroupName, 100)
	_, ready = krgm.getResourceGroupList(false, true)
	re.False(ready)
}

func TestResourceGroupFromRawBehavior(t *testing.T) {
	t.Run("adds_valid_group_from_raw", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		group := newTestResourceGroup("test_group", 5, 100, 200)

		re.NoError(krgm.addResourceGroupFromRaw(group.GetName(), mustMarshalResourceGroup(t, group), 0))

		addedGroup, exists := krgm.groups[group.GetName()]
		re.True(exists)
		re.Equal(group.GetName(), addedGroup.Name)
		re.Equal(group.GetMode(), addedGroup.Mode)
		re.Equal(group.GetPriority(), addedGroup.Priority)
	})

	t.Run("rejects_invalid_bytes_when_adding", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		err := krgm.addResourceGroupFromRaw("test_group", "invalid_data", 0)
		re.Error(err)
	})

	t.Run("rejects_invalid_proto_when_adding", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		group := newTestResourceGroup("invalid_priority_group", maxPriority+1, 100, 200)
		err := krgm.addResourceGroupFromRaw(group.GetName(), mustMarshalResourceGroup(t, group), 0)
		re.ErrorIs(err, errs.ErrInvalidGroup)
		re.Nil(krgm.getMutableResourceGroup(group.GetName()))
	})

	t.Run("upserts_existing_group_preserving_runtime_fields", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		group := newTestResourceGroup("test_group", 5, 100, 200)
		re.NoError(krgm.addResourceGroup(group))

		mutableGroup := krgm.getMutableResourceGroup(group.Name)
		re.NotNil(mutableGroup)
		mutableGroup.RUSettings.RU.Tokens = 123.45
		mutableGroup.RUConsumption = &rmpb.Consumption{RRU: 12, WRU: 34}

		updatedGroup := newTestResourceGroup(group.Name, 9, 500, 600)
		re.NoError(krgm.upsertResourceGroupFromRaw(group.Name, mustMarshalResourceGroup(t, updatedGroup), 3, 0))

		current := krgm.getMutableResourceGroup(group.Name)
		re.NotNil(current)
		re.Equal(uint32(9), current.Priority)
		re.Equal(float64(500), current.getFillRate())
		re.Equal(int64(600), current.getBurstLimit())
		re.InDelta(123.45, current.RUSettings.RU.Tokens, 0.001)
		re.Equal(float64(12), current.RUConsumption.RRU)
		re.Equal(float64(34), current.RUConsumption.WRU)
	})

	t.Run("inserts_new_group_on_upsert", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		group := newTestResourceGroup("new_group", 3, 111, 222)
		re.NoError(krgm.upsertResourceGroupFromRaw(group.GetName(), mustMarshalResourceGroup(t, group), 1, 0))
		re.NotNil(krgm.getMutableResourceGroup(group.GetName()))
	})

	t.Run("rejects_invalid_bytes_when_upserting", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		err := krgm.upsertResourceGroupFromRaw("test_group", "invalid_data", 1, 0)
		re.Error(err)
	})

	t.Run("rejects_mismatched_payload_name_when_upserting", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		group := newTestResourceGroup("payload_name", 1, 100, 200)
		err := krgm.upsertResourceGroupFromRaw("key_name", mustMarshalResourceGroup(t, group), 1, 0)
		re.Error(err)
		re.Nil(krgm.getMutableResourceGroup("key_name"))
		re.Nil(krgm.getMutableResourceGroup(group.GetName()))
	})

	t.Run("rejects_invalid_new_group_when_upserting", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		group := newTestResourceGroup("invalid_priority_group", maxPriority+1, 100, 200)
		err := krgm.upsertResourceGroupFromRaw(group.GetName(), mustMarshalResourceGroup(t, group), 1, 0)
		re.ErrorIs(err, errs.ErrInvalidGroup)
		re.Nil(krgm.getMutableResourceGroup(group.GetName()))
	})
}

func TestSetRawStatesIntoResourceGroup(t *testing.T) {
	re := require.New(t)

	krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())

	// Add a resource group first.
	group := &rmpb.ResourceGroup{
		Name:     "test_group",
		Mode:     rmpb.GroupMode_RUMode,
		Priority: 5,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   100,
					BurstLimit: 200,
				},
			},
		},
	}
	err := krgm.addResourceGroup(group)
	re.NoError(err)

	// Create group states.
	tokens := 150.0
	lastUpdate := time.Now()
	states := &GroupStates{
		RU: &GroupTokenBucketState{
			Tokens:     tokens,
			LastUpdate: &lastUpdate,
		},
		RUConsumption: &rmpb.Consumption{
			RRU: 50,
			WRU: 30,
		},
	}

	// Marshal to JSON.
	data, err := json.Marshal(states)
	re.NoError(err)

	// Set raw states.
	err = krgm.applyGroupStates(group.GetName(), string(data), 0)
	re.NoError(err)

	// Verify states were updated.
	updatedGroup := krgm.groups[group.GetName()]
	re.InDelta(tokens, updatedGroup.RUSettings.RU.Tokens, 0.001)
	re.Equal(states.RUConsumption.RRU, updatedGroup.RUConsumption.RRU)
	re.Equal(states.RUConsumption.WRU, updatedGroup.RUConsumption.WRU)

	// Test with invalid raw value.
	err = krgm.applyGroupStates(group.GetName(), "invalid_data", 0)
	re.Error(err)
}

func TestPersistResourceGroupRunningState(t *testing.T) {
	re := require.New(t)

	storage := storage.NewStorageWithMemoryBackend()
	krgm := newKeyspaceResourceGroupManager(1, storage)

	// Add a resource group
	group := &rmpb.ResourceGroup{
		Name:     "test_group",
		Mode:     rmpb.GroupMode_RUMode,
		Priority: 5,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   100,
					BurstLimit: 200,
				},
			},
		},
	}
	err := krgm.addResourceGroup(group)
	re.NoError(err)

	// Check the states before persist.
	err = storage.LoadResourceGroupStates(func(keyspaceID uint32, name, rawValue string) {
		re.Equal(uint32(1), keyspaceID)
		re.Equal(group.GetName(), name)
		states := &GroupStates{}
		err := json.Unmarshal([]byte(rawValue), states)
		re.NoError(err)
		re.Equal(0.0, states.RU.Tokens)
	})
	re.NoError(err)

	mutableGroup := krgm.getMutableResourceGroup(group.GetName())
	mutableGroup.RUSettings.RU.Tokens = 100.0
	// Persist the running state.
	krgm.persistResourceGroupRunningState()

	// Verify state was persisted.
	err = storage.LoadResourceGroupStates(func(keyspaceID uint32, name, rawValue string) {
		re.Equal(uint32(1), keyspaceID)
		re.Equal(group.GetName(), name)
		states := &GroupStates{}
		err := json.Unmarshal([]byte(rawValue), states)
		re.NoError(err)
		re.Equal(mutableGroup.RUSettings.RU.Tokens, states.RU.Tokens)
	})
	re.NoError(err)
}

func TestRUTracker(t *testing.T) {
	const floatDelta = 0.1
	re := require.New(t)

	rt := newRUTracker(time.Second)
	now := time.Now()
	rt.sample(0, now, 100)
	re.Zero(rt.getRUPerSec())
	now = now.Add(time.Second)
	rt.sample(0, now, 100)
	re.Equal(100.0, rt.getRUPerSec())
	now = now.Add(time.Second)
	rt.sample(0, now, 100)
	re.InDelta(100.0, rt.getRUPerSec(), floatDelta)
	now = now.Add(time.Second)
	rt.sample(0, now, 200)
	re.InDelta(150.0, rt.getRUPerSec(), floatDelta)
	// EMA should eventually converge to 10000 RU/s.
	const targetRUPerSec = 10000.0
	testutil.Eventually(re, func() bool {
		now = now.Add(time.Second)
		rt.sample(0, now, targetRUPerSec)
		return math.Abs(rt.getRUPerSec()-targetRUPerSec) < floatDelta
	})
}

func TestGroupRUTracker(t *testing.T) {
	const floatDelta = 0.1
	re := require.New(t)

	grt := newGroupRUTracker()
	re.NotNil(grt)
	re.NotNil(grt.ruTrackers)
	re.Empty(grt.ruTrackers)

	now := time.Now()
	totalRUPerSec := 0.0
	for i := range 10 {
		clientUniqueID := uint64(i)
		grt.sample(clientUniqueID, now, 100)
		grt.sample(clientUniqueID, now.Add(time.Second), 100)
		ruPerSec := grt.getOrCreateRUTracker(clientUniqueID).getRUPerSec()
		re.InDelta(100.0, ruPerSec, floatDelta)
		totalRUPerSec += ruPerSec
	}

	re.Len(grt.ruTrackers, 10)
	re.InDelta(totalRUPerSec, grt.getRUPerSec(), floatDelta)

	staleClientUniqueIDs := grt.cleanupStaleRUTrackers()
	re.Empty(staleClientUniqueIDs)
	re.Len(grt.ruTrackers, 10)
	// Manually set the last sample time to be stale.
	for i := range 10 {
		grt.getOrCreateRUTracker(uint64(i)).lastSampleTime = time.Now().Add(-slotExpireTimeout - time.Second)
	}
	staleClientUniqueIDs = grt.cleanupStaleRUTrackers()
	re.Len(staleClientUniqueIDs, 10)
	re.Empty(grt.ruTrackers)
}

func TestPersistAndReloadIntegrity(t *testing.T) {
	re := require.New(t)
	storage := storage.NewStorageWithMemoryBackend()
	keyspaceID := uint32(101)
	groupName := "persist_test_group"

	// Add resource group to storage
	krgm := newKeyspaceResourceGroupManager(keyspaceID, storage)
	groupProto := &rmpb.ResourceGroup{
		Name:     groupName,
		Mode:     rmpb.GroupMode_RUMode,
		Priority: 10,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{FillRate: 500},
			},
		},
	}
	err := krgm.addResourceGroup(groupProto)
	re.NoError(err)

	// Modify the resource group to set initial state
	mutableGroup := krgm.getMutableResourceGroup(groupName)
	re.NotNil(mutableGroup)
	mutableGroup.RUSettings.RU.Tokens = 12345.67
	mutableGroup.RUConsumption = &rmpb.Consumption{RRU: 100, WRU: 200}

	// Persist the resource group running state
	krgm.persistResourceGroupRunningState()

	// Load the resource group settings and states from storage
	foundSettings := false
	err = storage.LoadResourceGroupSettings(func(kid uint32, name string, rawValue string) {
		if kid == keyspaceID && name == groupName {
			foundSettings = true
			groupSetting := &rmpb.ResourceGroup{}
			err = proto.Unmarshal([]byte(rawValue), groupSetting)
			re.NoError(err)
			re.NotNil(groupSetting.KeyspaceId)
			re.Equal(keyspaceID, groupSetting.KeyspaceId.GetValue())
			re.Equal(uint64(500), groupSetting.RUSettings.RU.Settings.FillRate)
		}
	})
	re.NoError(err)
	re.True(foundSettings)

	foundStates := false
	err = storage.LoadResourceGroupStates(func(kid uint32, name string, rawValue string) {
		if kid == keyspaceID && name == groupName {
			foundStates = true
			loadedStates := &GroupStates{}
			err = json.Unmarshal([]byte(rawValue), loadedStates)
			re.NoError(err)
			re.NotNil(loadedStates.RU)
			re.InDelta(12345.67, loadedStates.RU.Tokens, 0.001)
			re.NotNil(loadedStates.RUConsumption)
			re.Equal(float64(100), loadedStates.RUConsumption.RRU)
		}
	})
	re.NoError(err)
	re.True(foundStates)

	// Reload the keyspace resource group manager
	reloadedManager := newKeyspaceResourceGroupManager(keyspaceID, storage)
	err = storage.LoadResourceGroupSettings(func(kid uint32, name string, rawValue string) {
		if kid == keyspaceID {
			re.NoError(reloadedManager.addResourceGroupFromRaw(name, rawValue, 0))
		}
	})
	re.NoError(err)
	err = storage.LoadResourceGroupStates(func(kid uint32, name string, rawValue string) {
		if kid == keyspaceID {
			re.NoError(reloadedManager.applyGroupStates(name, rawValue, 0))
		}
	})
	re.NoError(err)

	reloadedGroup := reloadedManager.getResourceGroup(groupName, true)
	re.NotNil(reloadedGroup)
	re.Equal(groupName, reloadedGroup.Name)
	re.InDelta(12345.67, reloadedGroup.RUSettings.RU.Tokens, 0.001)
	re.Equal(float64(100), reloadedGroup.RUConsumption.RRU)
	re.Equal(float64(200), reloadedGroup.RUConsumption.WRU)
	re.Equal(uint32(10), reloadedGroup.Priority)
}

func TestGetPriorityQueues(t *testing.T) {
	re := require.New(t)

	krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
	re.Empty(krgm.getPriorityQueues())

	// Add some resource groups with different priorities.
	groups := map[uint32]*rmpb.ResourceGroup{
		1: {
			Name:     "group_with_priority_1",
			Mode:     rmpb.GroupMode_RUMode,
			Priority: 1,
		},
		2: {
			Name:     "group_with_priority_2",
			Mode:     rmpb.GroupMode_RUMode,
			Priority: 2,
		},
		3: {
			Name:     "group_with_priority_3",
			Mode:     rmpb.GroupMode_RUMode,
			Priority: 3,
		},
	}
	for _, group := range groups {
		err := krgm.addResourceGroup(group)
		re.NoError(err)
	}
	// Verify the priority queues.
	priorityQueues := krgm.getPriorityQueues()
	re.Len(priorityQueues, 3)
	// Check if the priority queues are sorted in descending order.
	for i := range len(priorityQueues) - 1 {
		re.Greater(priorityQueues[i][0].Priority, priorityQueues[i+1][0].Priority)
	}
	// Check if the priority queues are correct.
	for _, queue := range priorityQueues {
		group := queue[0]
		re.Equal(groups[group.Priority].Name, group.Name)
	}

	// The top group must stay first regardless of when its priority changes.
	re.NoError(krgm.addResourceGroup(newTestResourceGroup("low", 0, 100, 0)))
	re.NoError(krgm.addResourceGroup(newTestResourceGroup("mid", 2, 100, 0)))
	top := priorityQueues[0][0]
	done := make(chan error, 1)
	go func() { done <- top.PatchSettings(newTestResourceGroup(top.Name, maxPriority, 100, 0)) }()
	queues := krgm.getPriorityQueues()
	re.NoError(<-done)
	re.Len(queues, 4)
	re.Same(top, queues[0][0])
	re.Len(queues[1], 2)
	re.Equal("low", queues[3][0].Name)
}

func TestOverrideFillRate(t *testing.T) {
	re := require.New(t)

	testCases := []struct {
		originalFillRate float64
		overrideFillRate float64
		expectedFillRate float64
	}{
		{
			originalFillRate: -1,
			overrideFillRate: -1,
			expectedFillRate: -1,
		},
		{
			originalFillRate: -1,
			overrideFillRate: 0,
			expectedFillRate: 0,
		},
		{
			originalFillRate: -1,
			overrideFillRate: 100,
			expectedFillRate: 100,
		},
		{
			originalFillRate: 0,
			overrideFillRate: -1,
			expectedFillRate: -1,
		},
		{
			originalFillRate: 0,
			overrideFillRate: 0,
			expectedFillRate: 0,
		},
		{
			originalFillRate: 0,
			overrideFillRate: 100,
			expectedFillRate: 100,
		},
		{
			originalFillRate: 100,
			overrideFillRate: -1,
			expectedFillRate: -1,
		},
		{
			originalFillRate: 100,
			overrideFillRate: 0,
			expectedFillRate: 0,
		},
		{
			originalFillRate: 100,
			overrideFillRate: 96,
			expectedFillRate: 100,
		},
		{
			originalFillRate: 100,
			overrideFillRate: 95,
			expectedFillRate: 100,
		},
		{
			originalFillRate: 100,
			overrideFillRate: 94,
			expectedFillRate: 94,
		},
		{
			originalFillRate: 100,
			overrideFillRate: 104,
			expectedFillRate: 100,
		},
		{
			originalFillRate: 100,
			overrideFillRate: 105,
			expectedFillRate: 100,
		},
		{
			originalFillRate: 100,
			overrideFillRate: 106,
			expectedFillRate: 106,
		},
	}
	krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
	groupName := "test_group"
	group := &rmpb.ResourceGroup{
		Name: groupName,
		Mode: rmpb.GroupMode_RUMode,
	}
	err := krgm.addResourceGroup(group)
	re.NoError(err)
	for idx, tc := range testCases {
		group := krgm.getMutableResourceGroup(groupName)
		group.RUSettings.RU.overrideFillRate = tc.originalFillRate
		group.overrideFillRate(tc.overrideFillRate)
		re.Equal(tc.expectedFillRate, group.RUSettings.RU.overrideFillRate, "case %d", idx)
	}
}

func TestConciliateFillRate(t *testing.T) {
	re := require.New(t)

	testCases := []struct {
		name                           string
		serviceLimit                   float64
		priorityList                   []uint32
		fillRateSettingList            []uint64
		burstLimitSettingList          []int64 // If not provided, the burst limit is set to the same as the fill rate.
		ruDemandList                   []float64
		expectedOverrideFillRateList   []float64
		expectedOverrideBurstLimitList []int64
	}{
		{
			name:                "One priority with sufficient service limit",
			serviceLimit:        100,
			priorityList:        []uint32{1, 1, 1},
			fillRateSettingList: []uint64{10, 20, 30},
			ruDemandList:        []float64{10, 20, 30},
			// Total demand: 60 < service limit 100, so all groups get their original settings
			expectedOverrideFillRateList:   []float64{-1, -1, -1}, // -1 means use original fill rate settings
			expectedOverrideBurstLimitList: []int64{-1, -1, -1},   // -1 means use original burst limit settings
		},
		{
			name:                "One priority with insufficient service limit",
			serviceLimit:        50,
			priorityList:        []uint32{1, 1, 1},
			fillRateSettingList: []uint64{20, 30, 50},
			ruDemandList:        []float64{20, 30, 50},
			// Total demand: 100 > service limit 50, normalized demand: 20/20=1, 30/30=1, 50/50=1
			// Proportional allocation: 50*20/100=10, 50*30/100=15, 50*50/100=25
			expectedOverrideFillRateList:   []float64{10, 15, 25},
			expectedOverrideBurstLimitList: []int64{10, 15, 25}, // All groups are non-burstable, so burst limit is set to the same as fill rate
		},
		{
			name:                "Multiple priorities with sufficient service limit",
			serviceLimit:        200,
			priorityList:        []uint32{3, 3, 2, 2, 1},
			fillRateSettingList: []uint64{20, 30, 25, 35, 40},
			ruDemandList:        []float64{10, 15, 20, 30, 40},
			// Total demand: 115 < service limit 200, so all groups get their original settings
			expectedOverrideFillRateList:   []float64{-1, -1, -1, -1, -1},
			expectedOverrideBurstLimitList: []int64{-1, -1, -1, -1, -1},
		},
		{
			name:                "Multiple priorities with insufficient service limit - higher groups get partial",
			serviceLimit:        80,
			priorityList:        []uint32{3, 3, 2, 1, 1},
			fillRateSettingList: []uint64{30, 20, 30, 20, 10},
			ruDemandList:        []float64{30, 20, 30, 20, 10},
			// Priority 3: demand 50, gets full allocation (remaining: 30)
			// Priority 2: demand 30, gets full allocation (remaining: 0)
			// Priority 1: demand 30, gets 0 (no remaining service limit)
			expectedOverrideFillRateList:   []float64{-1, -1, 30, 0, 0},
			expectedOverrideBurstLimitList: []int64{-1, -1, 30, 0, 0},
		},
		{
			name:                "Multiple priorities with insufficient service limit - higher groups get all",
			serviceLimit:        100,
			priorityList:        []uint32{5, 5, 3, 2, 1},
			fillRateSettingList: []uint64{60, 60, 30, 20, 10},
			ruDemandList:        []float64{60, 60, 30, 20, 10},
			// Priority 5: demand 120 > service limit 100, proportional allocation: 100*(60/120)=50, 100*(60/120)=50
			// Lower priorities get 0 (no remaining service limit)
			expectedOverrideFillRateList:   []float64{50, 50, 0, 0, 0},
			expectedOverrideBurstLimitList: []int64{50, 50, 0, 0, 0},
		},
		{
			name:                "Zero service limit",
			serviceLimit:        0,
			priorityList:        []uint32{3, 2, 1},
			fillRateSettingList: []uint64{10, 20, 30},
			ruDemandList:        []float64{10, 20, 30},
			// Service limit is 0, so no conciliation is performed, all groups keep original settings
			expectedOverrideFillRateList:   []float64{-1, -1, -1},
			expectedOverrideBurstLimitList: []int64{-1, -1, -1},
		},
		{
			name:                "Zero demand from all groups",
			serviceLimit:        100,
			priorityList:        []uint32{3, 2, 1},
			fillRateSettingList: []uint64{10, 20, 30},
			ruDemandList:        []float64{0, 0, 0},
			// No demand from any group, so all groups keep their original settings
			expectedOverrideFillRateList:   []float64{-1, -1, -1},
			expectedOverrideBurstLimitList: []int64{-1, -1, -1},
		},
		{
			name:                "Partial throttling across priorities - priority 3 gets full, priority 2 gets partial, priority 1 gets none",
			serviceLimit:        120,
			priorityList:        []uint32{3, 3, 2, 2, 1},
			fillRateSettingList: []uint64{40, 30, 30, 30, 20},
			ruDemandList:        []float64{40, 30, 30, 30, 20},
			// Priority 3: demand 70, gets full allocation (remaining: 50)
			// Priority 2: demand 60 > remaining 50, proportional allocation: 50*(30/60)=25, 50*(30/60)=25
			// Priority 1: demand 20, gets 0 (no remaining service limit)
			expectedOverrideFillRateList:   []float64{-1, -1, 25, 25, 0}, // Priority 3 gets full, priority 2 gets partial, priority 1 gets none
			expectedOverrideBurstLimitList: []int64{-1, -1, 25, 25, 0},
		},
		{
			name:                  "Burst demand with insufficient service limit for all",
			serviceLimit:          70,
			priorityList:          []uint32{2, 2, 1},
			fillRateSettingList:   []uint64{20, 30, 40},
			burstLimitSettingList: []int64{20, 35, 70},
			ruDemandList:          []float64{25, 50, 65},
			// Priority 2: basic 20+30=50, busrt 0+20=20, total 70
			// 	 - All groups get their basic demand satisfied (remaining: 70-20-30=20)
			//   - group 0 is non-burstable, so it gets no extra burst supply. (remaining: 20)
			//   - group 1 is burstable, but 35 < 30+20, so it still gets the 35 burst supply. (remaining: 20-(35-30)=15)
			// Priority 1: demand 65 > remaining 15, gets 15 basic and 0 burst
			expectedOverrideFillRateList:   []float64{-1, -1, 15},
			expectedOverrideBurstLimitList: []int64{20, 35, 15},
		},
		{
			name:                  "Mixed burst scenarios - some with burst, some without",
			serviceLimit:          100,
			priorityList:          []uint32{2, 2, 1, 1},
			fillRateSettingList:   []uint64{30, 40, 20, 30},
			burstLimitSettingList: []int64{30, -1, 20, 30},
			ruDemandList:          []float64{35, 45, 22, 20},
			// Priority 2: basic 30+40=70, burst 0+5=5, total 75 < service limit 100, so gets full allocation (remaining: 25)
			// Priority 1: basic 20+30=50, burst 2+0=2, total 52 > service limit 25, so gets basic demand proportionally
			expectedOverrideFillRateList:   []float64{-1, -1, 10, 15},
			expectedOverrideBurstLimitList: []int64{-1, 100, 10, 15},
		},
		{
			name:                  "Unlimited burst limit with service limit constraint",
			serviceLimit:          100,
			priorityList:          []uint32{2, 1, 1},
			fillRateSettingList:   []uint64{20, 30, 40},
			burstLimitSettingList: []int64{-1, -1, -1},
			ruDemandList:          []float64{30, 50, 60}, // Basic: 20,30,40=90; Burst: 10,20,20=50; Total: 140
			// Priority 2: demand 30, gets full allocation (remaining: 70)
			// Priority 1: demand 110 > remaining 70, basic demand 70 = remaining 70, proportional allocation: 70*(30/70)=30, 70*(40/70)=40
			expectedOverrideFillRateList:   []float64{-1, 30, 40},
			expectedOverrideBurstLimitList: []int64{100, 30, 40},
		},
		{
			name:                  "Partial burst demand satisfied with unlimited burst limit",
			serviceLimit:          60,
			priorityList:          []uint32{2, 2, 1},
			fillRateSettingList:   []uint64{20, 30, 40},
			burstLimitSettingList: []int64{-1, -1, -1},
			ruDemandList:          []float64{35, 40, 55}, // Basic: 20,30,40=90; Burst: 15,10,15=40; Total: 130
			// Priority 2: demand 75 > service limit 60, basic demand 50 < service limit 60, basic satisfied, burst gets: 60-50=10
			// Burst allocation: 10*(15/25)=6, 10*(10/25)=4, so burst limits: 20+6=26, 30+4=34
			// Priority 1: gets 0 (no remaining service limit)
			expectedOverrideFillRateList:   []float64{-1, -1, 0},
			expectedOverrideBurstLimitList: []int64{26, 34, 0}, // 20+10*15/(15+10), 30+10*10/(15+10), 0
		},
		{
			name:                  "Default group with unlimited burst limit",
			serviceLimit:          100,
			priorityList:          []uint32{1},
			fillRateSettingList:   []uint64{UnlimitedRate},
			burstLimitSettingList: []int64{UnlimitedBurstLimit},
			ruDemandList:          []float64{1000},
			// Default group with unlimited settings, basic demand = min(1000, unlimitedRate) = 1000
			// Basic demand 1000 > service limit 100, so gets proportional allocation: 100*(1000/1000)=100
			expectedOverrideFillRateList:   []float64{100},
			expectedOverrideBurstLimitList: []int64{100},
		},
		{
			name:                           "Proportional allocation with normalization check - case 1",
			serviceLimit:                   100,
			priorityList:                   []uint32{1, 1, 1},
			fillRateSettingList:            []uint64{100, 100, 100},
			ruDemandList:                   []float64{40, 80, 10},
			expectedOverrideFillRateList:   []float64{40, 50, 10},
			expectedOverrideBurstLimitList: []int64{40, 50, 10},
		},
		{
			name:                           "Proportional allocation with normalization check - case 2",
			serviceLimit:                   90,
			priorityList:                   []uint32{1, 1, 1},
			fillRateSettingList:            []uint64{100, 100, 100},
			ruDemandList:                   []float64{50, 60, 70},
			expectedOverrideFillRateList:   []float64{30, 30, 30},
			expectedOverrideBurstLimitList: []int64{30, 30, 30},
		},
	}
	genGroupName := func(caseIdx, i int) string {
		return fmt.Sprintf("case_%d_group_%d", caseIdx, i)
	}
	for idx, tc := range testCases {
		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		// Set the service limit.
		krgm.setServiceLimit(tc.serviceLimit)
		// Add the resource groups.
		for i, priority := range tc.priorityList {
			fillRate := tc.fillRateSettingList[i]
			burstLimit := int64(fillRate)
			if len(tc.burstLimitSettingList) > 0 {
				burstLimit = tc.burstLimitSettingList[i]
			}
			group := &rmpb.ResourceGroup{
				Name:     genGroupName(idx, i),
				Mode:     rmpb.GroupMode_RUMode,
				Priority: priority,
				RUSettings: &rmpb.GroupRequestUnitSettings{
					RU: &rmpb.TokenBucket{
						Settings: &rmpb.TokenLimitSettings{
							FillRate:   fillRate,
							BurstLimit: burstLimit,
						},
					},
				},
			}
			err := krgm.addResourceGroup(group)
			re.NoError(err, "case %s, group %d", tc.name, i)
		}
		// Mock the RU demand of each resource group.
		now := time.Now()
		for i, ruDemand := range tc.ruDemandList {
			grt := krgm.getOrCreateGroupRUTracker(genGroupName(idx, i))
			// Warm up the RU tracker.
			grt.sample(0, now, 0)
			// Sample the RU demand.
			now = now.Add(time.Second)
			grt.sample(0, now, ruDemand)
		}
		// Conciliate the fill rate.
		krgm.conciliateFillRates()
		// Verify the override fill rate and burst limit of each resource group.
		for i, expectedOverrideFillRate := range tc.expectedOverrideFillRateList {
			group := krgm.getMutableResourceGroup(genGroupName(idx, i))
			re.Equal(
				expectedOverrideFillRate,
				group.getOverrideFillRate(),
				"check fill rate of case %s, group %d", tc.name, i,
			)
			var expectedOverrideBurstLimit int64
			if len(tc.expectedOverrideBurstLimitList) == 0 {
				expectedOverrideBurstLimit = -1
			} else {
				expectedOverrideBurstLimit = tc.expectedOverrideBurstLimitList[i]
			}
			re.Equal(
				expectedOverrideBurstLimit,
				group.getOverrideBurstLimit(),
				"check burst limit of case %s, group %d", tc.name, i,
			)
		}
		// Test the cleanup overrides.
		krgm.setServiceLimit(0)
		for i := range tc.priorityList {
			group := krgm.getMutableResourceGroup(genGroupName(idx, i))
			re.Equal(float64(-1), group.getOverrideFillRate(), "check fill rate of case %s, group %d", tc.name, i)
			re.Equal(int64(-1), group.getOverrideBurstLimit(), "check burst limit of case %s, group %d", tc.name, i)
		}
	}
}

func TestRUTrackerPreservesPositiveFractionalDemand(t *testing.T) {
	re := require.New(t)
	rt := newRUTracker(defaultRUTrackerTimeConstant)
	now := time.Now()
	rt.sample(0, now, 0)
	rt.sample(0, now.Add(5*time.Second), 0)
	re.True(rt.isInitialized())
	re.Zero(rt.getRUPerSec())
	rt.sample(0, now.Add(10*time.Second), 1)
	re.InDelta(0.1, rt.getRUPerSec(), 1e-12)
	// Preserve the existing cleanup of negligible demand on a zero sample.
	rt.sample(0, now.Add(15*time.Second), 0)
	re.Zero(rt.getRUPerSec())
	re.True(rt.isInitialized())
}

func TestConciliateFractionalDemand(t *testing.T) {
	for _, clients := range []uint64{1, 2} {
		t.Run(fmt.Sprintf("clients-%d", clients), func(t *testing.T) {
			re := require.New(t)
			krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
			krgm.setServiceLimit(50)
			now := time.Now()
			for _, name := range []string{"cold", "hot"} {
				re.NoError(krgm.addResourceGroup(newTestResourceGroup(name, 8, 100, 100)))
				grt := krgm.getOrCreateGroupRUTracker(name)
				grt.sample(1, now, 0)
				grt.sample(1, now.Add(5*time.Second), 0)
				tokens := 1.0
				if name == "hot" {
					tokens = 800
				}
				grt.sample(1, now.Add(10*time.Second), tokens)
			}
			krgm.conciliateFillRates()
			cold := krgm.getMutableResourceGroup("cold")
			re.InDelta(0.1, cold.getOverrideFillRate(), 1e-12)
			re.Zero(cold.getOverrideBurstLimit())
			re.InDelta(50.0, cold.getOverrideFillRate()+krgm.getMutableResourceGroup("hot").getOverrideFillRate(), 1e-12)
			// Consume the allocated rate over time, beyond the initial borrowing allowance.
			// A zero burst capacity must not prevent replenishment from repaying loans.
			for round := range 20 {
				at := now.Add(time.Duration(10+5*round) * time.Second)
				for clientID := uint64(1); clientID <= clients; clientID++ {
					requested := 0.5 / float64(clients)
					result := cold.RequestRU(at, requested, 5000, clientID,
						krgm.getGroupRUTracker("cold"), krgm.getServiceLimiter())
					re.NotNil(result)
					re.InDelta(requested, result.GrantedTokens.Tokens, 1e-12, "round %d", round)
				}
				re.InDelta(-0.5, cold.RUSettings.RU.Tokens, 1e-12)
			}
			var sum float64
			for _, slot := range cold.RUSettings.RU.tokenSlots {
				sum += slot.fillRate
			}
			re.InDelta(0.1, sum, 1e-12)
		})
	}
}
