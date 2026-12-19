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

func TestInitDefaultResourceGroupConcurrentUpdate(t *testing.T) {
	re := require.New(t)
	store := &groupTxnStorage{Storage: storage.NewStorageWithMemoryBackend()}
	krgm := newKeyspaceResourceGroupManager(100, store)
	updated := newTestResourceGroup(DefaultResourceGroupName, 5, 700, 0)
	var watched *ResourceGroup
	store.afterCommit = func(revision int64) error {
		// The shared metrics loop can still reconcile this keyspace while the
		// transaction response is in flight. The watcher can also win publication.
		re.True(krgm.TryRLock(), "storage blocked reconciliation")
		krgm.RUnlock()
		krgm.conciliateFillRates()
		re.NoError(store.SaveResourceGroupSetting(100, updated.Name, updated))
		re.NoError(krgm.upsertResourceGroupFromRaw(updated.Name, mustMarshalResourceGroup(t, updated), revision+1))
		watched = krgm.getMutableResourceGroup(updated.Name)
		watched.UpdateRUConsumption(&rmpb.Consumption{RRU: 5})
		return nil
	}
	krgm.initDefaultResourceGroup()
	re.NotNil(watched)
	re.Same(watched, krgm.getMutableResourceGroup(updated.Name))
	re.Equal(700.0, watched.getFillRate())
	re.Equal(5.0, watched.Clone(true).RUConsumption.GetRRU())
}

func TestInitDefaultResourceGroupPreservesState(t *testing.T) {
	re := require.New(t)
	store := storage.NewStorageWithMemoryBackend()
	key := keypath.KeyspaceResourceGroupStatePath(100, DefaultResourceGroupName)
	state := &GroupStates{RUConsumption: &rmpb.Consumption{RRU: 17}}
	re.NoError(store.SaveResourceGroupStates(100, DefaultResourceGroupName, state))
	krgm := newKeyspaceResourceGroupManager(100, store)
	krgm.initDefaultResourceGroup()
	re.Equal(17.0, krgm.getResourceGroup(DefaultResourceGroupName, true).RUConsumption.GetRRU())
	krgm.persistResourceGroupRunningState()
	var persisted GroupStates
	re.NoError(json.Unmarshal([]byte(mustLoadGroupKey(t, store, key)), &persisted))
	re.Equal(17.0, persisted.RUConsumption.GetRRU())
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

func TestAddDuringCSELookup(t *testing.T) {
	for _, order := range []string{"overwrite", "newer_settings", "new_bucket", "grant_before_response"} {
		t.Run(order, func(t *testing.T) {
			re := require.New(t)
			store := &groupTxnStorage{Storage: storage.NewStorageWithMemoryBackend()}
			krgm := newKeyspaceResourceGroupManager(100, store)
			name := DefaultResourceGroupName
			if order == "new_bucket" {
				name = "100"
			} else {
				old := newTestResourceGroup(name, 5, 300, 600)
				old.RUSettings.RU.Tokens = 10
				re.NoError(krgm.addResourceGroup(old))
			}
			added := newTestResourceGroup(name, 5, 700, 600)
			added.RUSettings.RU.Tokens = 40
			want := 40.0
			store.afterCommit = func(revision int64) error {
				resolved, err := resolveResourceGroupSettings(t.Context(), store, 100, "100", krgm.writeRole)
				re.NoError(err)
				re.Equal(revision, resolved.revision)
				live := krgm.cacheResolvedGroup("100", resolved)
				switch order {
				case "newer_settings":
					newer := newTestResourceGroup(name, 7, 900, 600)
					return krgm.upsertResourceGroupFromRaw(name, mustMarshalResourceGroup(t, newer), revision+1)
				case "grant_before_response":
					// A grant after publication must not be undone by a delayed Add.
					re.Equal(7.0, live.RequestRU(time.Now(), 7, 1000, 1, nil, nil).GetGrantedTokens().GetTokens())
					want = live.getRUToken()
				}
				live.UpdateRUConsumption(&rmpb.Consumption{RRU: 7})
				return nil
			}
			re.NoError(krgm.addResourceGroup(added))
			live := krgm.getResourceGroup(name, true)
			if order == "newer_settings" {
				re.Equal(900.0, live.getFillRate())
				return
			}
			re.Equal(want, live.getRUToken())
			re.Equal(7.0, live.RUConsumption.GetRRU())
		})
	}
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
				return krgm.addResourceGroupFromRaw(group.Name, mustMarshalResourceGroup(t, group))
			}},
			{name: "watch_insert", apply: func(krgm *keyspaceResourceGroupManager, group *rmpb.ResourceGroup) error {
				return krgm.upsertResourceGroupFromRaw(group.Name, mustMarshalResourceGroup(t, group), 1)
			}},
			{name: "watch_update", existing: true, apply: func(krgm *keyspaceResourceGroupManager, group *rmpb.ResourceGroup) error {
				return krgm.upsertResourceGroupFromRaw(group.Name, mustMarshalResourceGroup(t, group), 3)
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
	krgm := newKeyspaceResourceGroupManager(100, storage.NewStorageWithMemoryBackend())
	re.NoError(krgm.addResourceGroup(newTestResourceGroup("g", 5, 0, 200)))
	live := krgm.getMutableResourceGroup("g")
	now := time.Now()
	grant := func() float64 {
		return live.RequestRU(now, 10, 1000, 1, nil, nil).GetGrantedTokens().GetTokens()
	}
	re.Equal(10.0, grant())
	patch := newTestResourceGroup("g", 7, 0, 0)
	patch.RUSettings.RU.Settings = nil
	re.NoError(krgm.modifyResourceGroup(patch))
	re.Equal(7.0, live.getPriority())
	re.Equal(10.0, grant())
	re.Equal(float64(defaultRefillRate), live.getFillRate())

	live.overrideFillRate(0)
	re.NoError(krgm.modifyResourceGroup(newTestResourceGroup("g", 7, 500, 200)))
	re.Equal(500.0, live.getFillRate(true))
	re.Zero(live.getFillRate())
}

func TestConcurrentModifyTokenDeltas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		store := &groupTxnStorage{Storage: storage.NewStorageWithMemoryBackend()}
		krgm := newKeyspaceResourceGroupManager(100, store, ResourceGroupWriteRolePDMetaOnly)
		group := newTestResourceGroup("g", 5, 300, 600)
		group.RUSettings.RU.Tokens = 10
		re.NoError(krgm.addResourceGroup(group))
		committed, release := make(chan struct{}), make(chan struct{})
		store.afterCommit = func(int64) error {
			close(committed)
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
		<-committed
		go modify(7)
		synctest.Wait()
		close(release)
		re.NoError(<-done)
		re.NoError(<-done)
		re.Equal(28.0, krgm.getMutableResourceGroup("g").getRUToken())

		// Without a state checkpoint, a cold load relies on the settings balance.
		raw := mustLoadGroupKey(t, store, keypath.KeyspaceResourceGroupSettingPath(100, "g"))
		cold := newKeyspaceResourceGroupManager(100, store)
		re.NoError(cold.addResourceGroupFromRaw("g", raw))
		re.Equal(28.0, cold.getMutableResourceGroup("g").getRUToken())
	})
}

func TestModifyDefaultDuringCSELookup(t *testing.T) {
	for _, order := range []string{"modify_first", "publish_during_save", "lookup_before_response", "save_failed"} {
		t.Run(order, func(t *testing.T) {
			re := require.New(t)
			store := &groupTxnStorage{Storage: storage.NewStorageWithMemoryBackend()}
			legacy := newTestResourceGroup("100", 5, 300, 0)
			re.NoError(store.SaveResourceGroupSetting(constant.NullKeyspaceID, legacy.Name, legacy))
			krgm := newKeyspaceResourceGroupManager(100, store)
			krgm.ensureReservedDefaultGroupInCache()
			id := keyspaceIDValue(100)
			current := krgm.getMutableResourceGroup(DefaultResourceGroupName)
			current.SetStatesIntoResourceGroup(&GroupStates{RU: &GroupTokenBucketState{Tokens: 13}})
			current.UpdateRUConsumption(&rmpb.Consumption{RRU: 5})

			// The migration has committed, but hasn't published its result yet.
			resolved, err := resolveResourceGroupSettings(t.Context(), store, 100, legacy.Name, krgm.writeRole)
			re.NoError(err)
			re.Equal(uint64(300), resolved.group.GetRUSettings().GetRU().GetSettings().GetFillRate())
			store.beforeCommit = func() error {
				re.True(krgm.TryLock(), "Modify held the keyspace lock during storage I/O")
				krgm.Unlock()
				current.UpdateRUConsumption(&rmpb.Consumption{RRU: 2})
				switch order {
				case "publish_during_save":
					re.Same(current, krgm.cacheResolvedGroup(legacy.Name, resolved))
				case "save_failed":
					return context.DeadlineExceeded
				}
				return nil
			}
			patch := newTestResourceGroup(DefaultResourceGroupName, 7, 700, 0)
			patch.RUSettings.RU.Tokens = 11
			if order == "lookup_before_response" {
				store.afterCommit = func(committed int64) error {
					// A numeric lookup reads the Modify's persisted balance before
					// its caller has applied the delta to the synthetic default.
					latest, err := resolveResourceGroupSettings(t.Context(), store, 100, legacy.Name, krgm.writeRole)
					re.NoError(err)
					re.Equal(committed, latest.revision)
					re.Same(current, krgm.cacheResolvedGroup(legacy.Name, latest))
					return nil
				}
			}
			err = krgm.modifyResourceGroup(patch)
			if order == "save_failed" {
				re.ErrorIs(err, context.DeadlineExceeded)
				re.Nil(krgm.getTokenResourceGroup(id, legacy.Name))
				re.Equal(float64(UnlimitedRate), current.getFillRate())
				re.Same(current, krgm.cacheResolvedGroup(legacy.Name, resolved))
				re.Equal(300.0, current.getFillRate())
				re.Equal(13.0, current.getRUToken())
				return
			}
			re.NoError(err)
			if order == "modify_first" {
				re.Same(current, krgm.getTokenResourceGroup(id, legacy.Name))
				re.Same(current, krgm.cacheResolvedGroup(legacy.Name, resolved))
			}
			re.Equal(700.0, current.getFillRate())
			re.Equal(24.0, current.getRUToken())
			re.Equal(7.0, current.Clone(true).RUConsumption.GetRRU())
			raw := mustLoadGroupKey(t, store, keypath.KeyspaceResourceGroupSettingPath(100, patch.Name))
			stored, err := parseResourceGroupFromRaw(100, patch.Name, raw)
			re.NoError(err)
			re.Equal(uint64(700), stored.GetRUSettings().GetRU().GetSettings().GetFillRate())
		})
	}
}

func TestModifyResourceGroupDelayedResponse(t *testing.T) {
	re := require.New(t)
	store := &groupTxnStorage{Storage: storage.NewStorageWithMemoryBackend()}
	krgm := newKeyspaceResourceGroupManager(100, store)
	original := newTestResourceGroup("g", 5, 300, 0)
	original.RUSettings.RU.Tokens = 13
	re.NoError(krgm.addResourceGroup(original))
	current := krgm.getMutableResourceGroup(original.Name)
	store.afterCommit = func(revision int64) error {
		// The watcher has already applied a newer write when Modify returns.
		newer := newTestResourceGroup(original.Name, 9, 900, 0)
		newer.RUSettings.RU.Tokens = 80
		re.NoError(store.SaveResourceGroupSetting(100, newer.Name, newer))
		return krgm.upsertResourceGroupFromRaw(newer.Name, mustMarshalResourceGroup(t, newer), revision+1)
	}
	patch := newTestResourceGroup(original.Name, 7, 700, 0)
	patch.RUSettings.RU.Tokens = 11
	re.NoError(krgm.modifyResourceGroup(patch))
	re.Equal(900.0, current.getFillRate())
	re.Equal(24.0, current.getRUToken())
	re.Equal(2, store.attempts, "no reconciliation read after Add and Modify")
}

func TestModifyResourceGroupRevisionConflict(t *testing.T) {
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	for _, partial := range []bool{true, false} {
		t.Run(fmt.Sprintf("partial=%t", partial), func(t *testing.T) {
			re := require.New(t)
			store := &groupTxnStorage{Storage: storage.NewStorageWithEtcdBackend(client)}
			krgm := newKeyspaceResourceGroupManager(100, store)
			original := newTestResourceGroup("g", 5, 300, 0)
			re.NoError(krgm.addResourceGroup(original))
			// A second writer commits after the first has read 300. Its watch
			// event hasn't arrived when the first writer retries.
			other := newKeyspaceResourceGroupManager(100, store.Storage)
			re.NoError(other.addResourceGroupFromRaw(original.Name, mustMarshalResourceGroup(t, original)))
			store.beforeCommit = func() error {
				return other.modifyResourceGroup(newTestResourceGroup("g", 5, 700, 0))
			}
			patch := newTestResourceGroup("g", 5, 500, 0)
			patch.RUSettings.RU.Tokens = 11
			want := uint64(500)
			if partial {
				patch.RUSettings.RU.Settings = nil
				want = 700
			}
			re.NoError(krgm.modifyResourceGroup(patch))
			re.Equal(3, store.attempts, "Add and two Modify attempts")
			current := krgm.getMutableResourceGroup("g")
			re.Equal(float64(want), current.getFillRate())
			re.Equal(11.0, current.getRUToken())
			raw, err := client.Get(t.Context(), keypath.KeyspaceResourceGroupSettingPath(100, "g"))
			re.NoError(err)
			re.Len(raw.Kvs, 1)
			stored, err := parseResourceGroupFromRaw(100, "g", string(raw.Kvs[0].Value))
			re.NoError(err)
			re.Equal(want, stored.GetRUSettings().GetRU().GetSettings().GetFillRate())
			re.Equal(raw.Kvs[0].ModRevision, krgm.settingsRevisions["g"])
			re.NoError(krgm.upsertResourceGroupFromRaw("g", string(raw.Kvs[0].Value), raw.Kvs[0].ModRevision))
			re.Equal(11.0, current.getRUToken())
		})
	}
}

func TestModifyResourceGroupConflictBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		store := &groupTxnStorage{Storage: storage.NewStorageWithMemoryBackend()}
		krgm := newKeyspaceResourceGroupManager(100, store)
		group := newTestResourceGroup("g", 5, 300, 0)
		re.NoError(krgm.addResourceGroup(group))
		// The conflict arrives just before the deadline. The backoff must
		// stop at the deadline without starting another transaction.
		store.beforeCommit = func() error {
			time.Sleep(etcdutil.DefaultRequestTimeout - time.Microsecond)
			return errs.ErrEtcdTxnConflict.FastGenByArgs()
		}
		start := time.Now()
		re.ErrorIs(krgm.modifyResourceGroup(newTestResourceGroup("g", 5, 700, 0)), context.DeadlineExceeded)
		re.Equal(etcdutil.DefaultRequestTimeout, time.Since(start))
		re.Equal(2, store.attempts, "Add and one Modify attempt")
		re.Equal(300.0, krgm.getMutableResourceGroup(group.Name).getFillRate())
	})
}

func TestModifyResourceGroupWatchBeforeResponse(t *testing.T) {
	for _, order := range []string{"same_revision", "other_group", "recreated"} {
		t.Run(order, func(t *testing.T) {
			re := require.New(t)
			store := &groupTxnStorage{Storage: storage.NewStorageWithMemoryBackend()}
			krgm := newKeyspaceResourceGroupManager(100, store)
			empty := &rmpb.ResourceGroup{Name: "g", Mode: rmpb.GroupMode_RUMode}
			re.NoError(krgm.addResourceGroup(empty))
			store.afterCommit = func(revision int64) error {
				switch order {
				case "same_revision":
					raw := mustLoadGroupKey(t, store, keypath.KeyspaceResourceGroupSettingPath(100, "g"))
					return krgm.upsertResourceGroupFromRaw("g", raw, revision)
				case "other_group":
					other := newTestResourceGroup("other", 5, 300, 0)
					return krgm.upsertResourceGroupFromRaw(other.Name, mustMarshalResourceGroup(t, other), revision+1)
				default:
					re.NoError(krgm.deleteResourceGroup("g"))
					return krgm.addResourceGroup(newTestResourceGroup("g", 5, 900, 0))
				}
			}
			patch := newTestResourceGroup("g", 5, 0, 0)
			patch.RUSettings.RU = &rmpb.TokenBucket{Tokens: 11}
			re.NoError(krgm.modifyResourceGroup(patch))
			current := krgm.getMutableResourceGroup("g")
			if order == "recreated" {
				re.Equal(900.0, current.getFillRate())
				re.Zero(current.getRUToken())
				return
			}
			re.Equal(2, store.attempts)
			re.Equal(11.0, current.getRUToken())
		})
	}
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

		re.NoError(krgm.addResourceGroupFromRaw(group.GetName(), mustMarshalResourceGroup(t, group)))

		addedGroup, exists := krgm.groups[group.GetName()]
		re.True(exists)
		re.Equal(group.GetName(), addedGroup.Name)
		re.Equal(group.GetMode(), addedGroup.Mode)
		re.Equal(group.GetPriority(), addedGroup.Priority)
	})

	t.Run("rejects_invalid_bytes_when_adding", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		err := krgm.addResourceGroupFromRaw("test_group", "invalid_data")
		re.Error(err)
	})

	t.Run("rejects_invalid_proto_when_adding", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		group := newTestResourceGroup("invalid_priority_group", maxPriority+1, 100, 200)
		err := krgm.addResourceGroupFromRaw(group.GetName(), mustMarshalResourceGroup(t, group))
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
		re.NoError(krgm.upsertResourceGroupFromRaw(group.Name, mustMarshalResourceGroup(t, updatedGroup), 3))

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
		re.NoError(krgm.upsertResourceGroupFromRaw(group.GetName(), mustMarshalResourceGroup(t, group), 1))
		re.NotNil(krgm.getMutableResourceGroup(group.GetName()))
	})

	t.Run("rejects_invalid_bytes_when_upserting", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		err := krgm.upsertResourceGroupFromRaw("test_group", "invalid_data", 1)
		re.Error(err)
	})

	t.Run("rejects_mismatched_payload_name_when_upserting", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		group := newTestResourceGroup("payload_name", 1, 100, 200)
		err := krgm.upsertResourceGroupFromRaw("key_name", mustMarshalResourceGroup(t, group), 1)
		re.Error(err)
		re.Nil(krgm.getMutableResourceGroup("key_name"))
		re.Nil(krgm.getMutableResourceGroup(group.GetName()))
	})

	t.Run("rejects_invalid_new_group_when_upserting", func(t *testing.T) {
		re := require.New(t)

		krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
		group := newTestResourceGroup("invalid_priority_group", maxPriority+1, 100, 200)
		err := krgm.upsertResourceGroupFromRaw(group.GetName(), mustMarshalResourceGroup(t, group), 1)
		re.ErrorIs(err, errs.ErrInvalidGroup)
		re.Nil(krgm.getMutableResourceGroup(group.GetName()))
	})
}

func TestRequestRUAfterConfiguringEmptyBucket(t *testing.T) {
	for _, source := range []string{"modify", "watch"} {
		t.Run(source, func(t *testing.T) {
			re := require.New(t)
			krgm := newKeyspaceResourceGroupManager(100, storage.NewStorageWithMemoryBackend())
			empty := &rmpb.ResourceGroup{Name: DefaultResourceGroupName, Mode: rmpb.GroupMode_RUMode}
			re.NoError(krgm.storage.SaveResourceGroupSetting(krgm.keyspaceID, empty.Name, empty))
			re.NoError(krgm.addResourceGroupFromRaw(empty.Name, mustMarshalResourceGroup(t, empty)))
			group := krgm.getMutableResourceGroup(empty.Name)
			re.Nil(group.RequestRU(time.Now(), 10, 1000, 1, nil, nil))

			updated := newTestResourceGroup(empty.Name, 5, 700, 1400)
			if source == "modify" {
				re.NoError(krgm.modifyResourceGroup(updated))
			} else {
				re.NoError(krgm.upsertResourceGroupFromRaw(updated.Name, mustMarshalResourceGroup(t, updated), 2))
			}
			granted := group.RequestRU(time.Now(), 10, 1000, 1, nil, nil)
			re.Equal(10.0, granted.GetGrantedTokens().GetTokens())
			re.Equal(700.0, group.getFillRate())
			re.Equal(int64(1400), group.getBurstLimit())
		})
	}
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
			re.NoError(reloadedManager.addResourceGroupFromRaw(name, rawValue))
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

	for _, group := range []*rmpb.ResourceGroup{
		newTestResourceGroup("low", 0, 100, 0),
		newTestResourceGroup("mid1", middlePriority, 100, 0),
		newTestResourceGroup("mid2", middlePriority, 100, 0),
		newTestResourceGroup("high", maxPriority, 100, 0),
	} {
		re.NoError(krgm.addResourceGroup(group))
	}

	queues := krgm.getPriorityQueues()
	expected := [][]string{{"high"}, {"mid1", "mid2"}, {"low"}}
	re.Len(queues, len(expected))
	for i, queue := range queues {
		names := make([]string, 0, len(queue))
		for _, group := range queue {
			names = append(names, group.Name)
		}
		re.ElementsMatch(expected[i], names)
	}
}

func TestGetPriorityQueuesConcurrentPatch(t *testing.T) {
	re := require.New(t)
	krgm := newKeyspaceResourceGroupManager(1, storage.NewStorageWithMemoryBackend())
	re.NoError(krgm.addResourceGroup(newTestResourceGroup("fixed", middlePriority, 100, 0)))
	re.NoError(krgm.addResourceGroup(newTestResourceGroup("moving", 0, 100, 0)))
	moving := krgm.getMutableResourceGroup("moving")

	done := make(chan error, 1)
	go func() {
		done <- moving.PatchSettings(newTestResourceGroup("moving", maxPriority, 100, 0))
	}()
	queues := krgm.getPriorityQueues()
	re.NoError(<-done)

	// Either priority is valid for this pass, but each group must appear exactly once.
	re.Len(queues, 2)
	re.Len(queues[0], 1)
	re.Len(queues[1], 1)
	re.ElementsMatch([]string{"fixed", "moving"}, []string{queues[0][0].Name, queues[1][0].Name})
	re.Same(moving, krgm.getPriorityQueues()[0][0])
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
