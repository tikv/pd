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

package server

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/pingcap/errors"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

type countingServiceLimitLoadStorage struct {
	storage.Storage
	loadServiceLimitsCount int
}

func (s *countingServiceLimitLoadStorage) LoadServiceLimits(f func(keyspaceID uint32, serviceLimit float64)) error {
	s.loadServiceLimitsCount++
	return s.Storage.LoadServiceLimits(f)
}

type pausedMetadataWriteStorage struct {
	storage.Storage
	beforeWrite func()
}

func (s *pausedMetadataWriteStorage) SaveResourceGroupSetting(keyspaceID uint32, name string, group proto.Message) error {
	s.beforeWrite()
	return s.Storage.SaveResourceGroupSetting(keyspaceID, name, group)
}

func (s *pausedMetadataWriteStorage) RunInTxn(ctx context.Context, f func(kv.Txn) error) error {
	s.beforeWrite()
	return s.Storage.RunInTxn(ctx, f)
}

func (s *pausedMetadataWriteStorage) RunInTxnWithRevision(ctx context.Context, f func(kv.Txn) error) (int64, error) {
	s.beforeWrite()
	return s.Storage.RunInTxnWithRevision(ctx, f)
}

func (s *pausedMetadataWriteStorage) SaveControllerConfig(config any) error {
	s.beforeWrite()
	return s.Storage.SaveControllerConfig(config)
}

func (s *pausedMetadataWriteStorage) SaveServiceLimit(keyspaceID uint32, serviceLimit float64) error {
	s.beforeWrite()
	return s.Storage.SaveServiceLimit(keyspaceID, serviceLimit)
}

type drainingMetadataStorage struct {
	storage.Storage
	previousExited <-chan struct{}
}

func (s *drainingMetadataStorage) LoadControllerConfig() (string, error) {
	select {
	case <-s.previousExited:
		return s.Storage.LoadControllerConfig()
	default:
		return "", errors.New("previous term is still running during initialization")
	}
}

func newMetadataWatcherTestManager(store storage.Storage) *Manager {
	return &Manager{
		storage:          store,
		krgms:            make(map[uint32]*keyspaceResourceGroupManager),
		controllerConfig: &ControllerConfig{},
	}
}

func applyMetadataWatchPut(m *Manager, key, value string) error {
	var revision, createRevision int64
	var changed bool
	commitRevision, err := m.storage.RunInTxnWithRevision(context.Background(), func(txn kv.Txn) error {
		var previous string
		var err error
		previous, revision, createRevision, err = kv.LoadWithRevisions(txn, key)
		if err != nil || (previous == value && revision != 0) {
			return err
		}
		changed = true
		return txn.Save(key, value)
	})
	if err != nil {
		return err
	}
	if changed {
		revision = commitRevision
	}
	if createRevision == 0 {
		createRevision = commitRevision
	}
	return m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte(key), Value: []byte(value), ModRevision: revision, CreateRevision: createRevision})
}

func newMetadataWatcherResourceGroup(name string, priority uint32, fillRate uint64, burstLimit int64) *rmpb.ResourceGroup {
	group := newTestResourceGroup(name, priority, fillRate, burstLimit)
	group.KeyspaceId = keyspaceIDValue(10)
	return group
}

func TestParseResourceGroupWatchPath(t *testing.T) {
	re := require.New(t)

	testCases := []struct {
		path   string
		ok     bool
		target resourceGroupWatchTarget
	}{
		{
			path: "resource_group/controller",
			ok:   true,
			target: resourceGroupWatchTarget{
				entryType: resourceGroupWatchEntryController,
			},
		},
		{
			path: "resource_group/settings/default",
			ok:   true,
			target: resourceGroupWatchTarget{
				entryType:  resourceGroupWatchEntrySettings,
				keyspaceID: constant.NullKeyspaceID,
				groupName:  DefaultResourceGroupName,
			},
		},
		{
			path: "resource_group/states/default",
			ok:   true,
			target: resourceGroupWatchTarget{
				entryType:  resourceGroupWatchEntryStates,
				keyspaceID: constant.NullKeyspaceID,
				groupName:  DefaultResourceGroupName,
			},
		},
		{
			path: "resource_group/keyspace/settings/42/group-a",
			ok:   true,
			target: resourceGroupWatchTarget{
				entryType:  resourceGroupWatchEntrySettings,
				keyspaceID: 42,
				groupName:  "group-a",
			},
		},
		{
			path: "resource_group/keyspace/states/7/group-b",
			ok:   true,
			target: resourceGroupWatchTarget{
				entryType:  resourceGroupWatchEntryStates,
				keyspaceID: 7,
				groupName:  "group-b",
			},
		},
		{
			path: "resource_group/keyspace/service_limits/7",
			ok:   true,
			target: resourceGroupWatchTarget{
				entryType:  resourceGroupWatchEntryServiceLimit,
				keyspaceID: 7,
			},
		},
		{
			path: "settings/default",
			ok:   false,
		},
		{
			path: "resource_group/settings/",
			ok:   false,
		},
		{
			path: "resource_group/keyspace/settings/abc/group",
			ok:   false,
		},
		{
			path: "resource_group/keyspace/states/1/",
			ok:   false,
		},
	}

	for _, tc := range testCases {
		target, ok := parseResourceGroupWatchPath(tc.path)
		re.Equal(tc.ok, ok, tc.path)
		if tc.ok {
			re.Equal(tc.target, target, tc.path)
		}
	}
}

func TestMetadataWatcherHandlePut(t *testing.T) {
	t.Run("zero_fill_rate_replay_preserves_runtime_default", func(t *testing.T) {
		re := require.New(t)
		m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
		group := newMetadataWatcherResourceGroup("test_group", 5, 0, 20000000)
		group.RUSettings.RU.Tokens = 200000
		key := "resource_group/keyspace/settings/10/test_group"
		settings := mustMarshalResourceGroup(t, group)
		re.NoError(applyMetadataWatchPut(m, key, settings))
		krgm := m.getKeyspaceResourceGroupManager(10)
		live := krgm.getMutableResourceGroup(group.Name)
		now := time.Now()
		request := func(tokens float64) float64 {
			grant, _ := live.RequestRU(now, tokens, 10000, 1, krgm.getOrCreateGroupRUTracker(group.Name), krgm.serviceLimiter)
			re.NotNil(grant)
			return grant.GrantedTokens.Tokens
		}
		re.Equal(10000., request(10000))
		re.NoError(applyMetadataWatchPut(m, key, settings))
		re.Equal(10000., request(10000), "replaying the configured zero must retain the initialized default")
		re.Equal(float64(defaultRefillRate), live.getFillRate())
		re.Equal(181000., request(181000))
		balance := live.getRUToken()
		re.Negative(balance)
		group.RUSettings.RU.Settings.FillRate = defaultRefillRate
		re.NoError(applyMetadataWatchPut(m, key, mustMarshalResourceGroup(t, group)))
		re.Equal(balance-request(1), live.getRUToken(), "persisting normalized limits must not forgive the loan")

		// A real configured change still applies, including a later change back to zero.
		group.RUSettings.RU.Settings.FillRate = 2000
		re.NoError(applyMetadataWatchPut(m, key, mustMarshalResourceGroup(t, group)))
		re.Equal(2000., live.getFillRate())
		group.RUSettings.RU.Settings.FillRate = 0
		re.NoError(applyMetadataWatchPut(m, key, mustMarshalResourceGroup(t, group)))
		re.Zero(live.getFillRate())
	})
	t.Run("unchanged_settings_preserve_outstanding_loan", func(t *testing.T) {
		re := require.New(t)
		m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
		group := newMetadataWatcherResourceGroup("test_group", 5, 2000, 20000000)
		group.RUSettings.RU.Tokens = 200000
		key := "resource_group/keyspace/settings/10/test_group"
		settings := mustMarshalResourceGroup(t, group)
		re.NoError(applyMetadataWatchPut(m, key, settings))
		krgm := m.getKeyspaceResourceGroupManager(10)
		live := krgm.getMutableResourceGroup(group.Name)
		tracker := krgm.getOrCreateGroupRUTracker(group.Name)
		now := time.Now()
		for _, tokens := range []float64{190000, 11000} {
			grant, _ := live.RequestRU(now, tokens, 10000, 0, tracker, krgm.serviceLimiter)
			re.NotNil(grant)
			re.Equal(tokens, grant.GrantedTokens.Tokens)
		}
		debt := live.getRUToken()
		re.Negative(debt)
		re.NoError(applyMetadataWatchPut(m, key, settings))
		grant, _ := live.RequestRU(now, 1, 10000, 0, tracker, krgm.serviceLimiter)
		re.NotNil(grant)
		re.Equal(debt-grant.GrantedTokens.Tokens, live.getRUToken(), "replaying unchanged limits must not forgive the loan")
	})

	t.Run("recreated_settings_replace_live_generation", func(t *testing.T) {
		for _, role := range []ResourceGroupWriteRole{ResourceGroupWriteRoleLegacyAll, ResourceGroupWriteRoleRMTokenOnly, ResourceGroupWriteRolePDMetaOnly} {
			re := require.New(t)
			m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
			m.writeRole = role
			group := newMetadataWatcherResourceGroup("test_group", 5, 2000, 20000000)
			group.RUSettings.RU.Tokens = 200000
			kv := &mvccpb.KeyValue{
				Key:   []byte("resource_group/keyspace/settings/10/test_group"),
				Value: []byte(mustMarshalResourceGroup(t, group)), CreateRevision: 10,
			}
			re.NoError(m.handleMetadataWatchPut(kv))
			krgm := m.getKeyspaceResourceGroupManager(10)
			original := krgm.getMutableResourceGroup(group.Name)
			tracker := krgm.getOrCreateGroupRUTracker(group.Name)
			now := time.Now()
			initialGrant, _ := original.RequestRU(now, 10000, 10000, 1, tracker, krgm.serviceLimiter)
			re.NotNil(initialGrant)
			original.UpdateRUConsumption(&rmpb.Consumption{RRU: 100})
			balance := original.getRUToken()
			re.NoError(m.handleMetadataWatchPut(kv))
			re.Same(original, krgm.getMutableResourceGroup(group.Name))
			re.Same(tracker, krgm.getGroupRUTracker(group.Name))
			re.Equal(balance, original.getRUToken())
			re.Len(original.RUSettings.RU.tokenSlots, 1)

			// A snapshot can contain the same name after an unobserved delete/create.
			kv.CreateRevision = 20
			kv.ModRevision = 20
			group.RUSettings.RU.Tokens = 50000
			kv.Value = []byte(mustMarshalResourceGroup(t, group))
			re.NoError(m.handleMetadataWatchPut(kv))
			recreated := krgm.getMutableResourceGroup(group.Name)
			re.NotSame(original, recreated)
			re.Empty(recreated.RUSettings.RU.tokenSlots)
			re.NotSame(tracker, krgm.getOrCreateGroupRUTracker(group.Name))
			re.Zero(recreated.Clone(true).RUConsumption.GetRRU())
			snapshot, err := json.Marshal(&GroupStates{
				RU:            &GroupTokenBucketState{Tokens: 40000, LastUpdate: &now, Initialized: true},
				RUConsumption: &rmpb.Consumption{RRU: 3},
			})
			re.NoError(err)
			re.NoError(applyMetadataWatchPut(m, "resource_group/keyspace/states/10/test_group", string(snapshot)))
			re.Equal(40000., recreated.getRUToken())
			re.Equal(3., recreated.Clone(true).RUConsumption.GetRRU())
		}
	})

	t.Run("state_writers_preserve_grants_after_snapshot_replay", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			role ResourceGroupWriteRole
		}{
			{name: "legacy", role: ResourceGroupWriteRoleLegacyAll},
			{name: "standalone", role: ResourceGroupWriteRoleRMTokenOnly},
		} {
			t.Run(tc.name, func(t *testing.T) {
				re := require.New(t)
				m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
				m.writeRole = tc.role
				group := newMetadataWatcherResourceGroup("test_group", 5, 10000, 5000000)
				group.RUSettings.RU.Tokens = 100000
				settings := mustMarshalResourceGroup(t, group)
				re.NoError(applyMetadataWatchPut(m, "resource_group/keyspace/settings/10/test_group", settings))
				now := time.Now()
				snapshot, err := json.Marshal(&GroupStates{RU: &GroupTokenBucketState{
					Tokens: 100000, LastUpdate: &now, Initialized: true,
				}})
				re.NoError(err)
				re.NoError(applyMetadataWatchPut(m, "resource_group/keyspace/states/10/test_group", string(snapshot)))
				krgm := m.getKeyspaceResourceGroupManager(10)
				live := krgm.getMutableResourceGroup("test_group")
				re.Equal(100000., live.getRUToken(), "bootstrap must restore persisted tokens")
				grant, _ := live.RequestRU(now, 30000, 10000, 0, krgm.getOrCreateGroupRUTracker(group.Name), krgm.serviceLimiter)
				re.NotNil(grant)
				re.Equal(30000., grant.GrantedTokens.Tokens)
				remaining := live.getRUToken()
				re.Less(remaining, 100000.)
				re.NoError(applyMetadataWatchPut(m, "resource_group/keyspace/states/10/test_group", string(snapshot)))
				re.Equal(remaining, live.getRUToken(), "snapshot replay must not overwrite granted tokens")

				// A new manager still restores the latest persisted balance on restart.
				persisted, err := json.Marshal(live.GetGroupStates())
				re.NoError(err)
				restarted := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
				restarted.writeRole = tc.role
				re.NoError(applyMetadataWatchPut(restarted, "resource_group/keyspace/settings/10/test_group", settings))
				re.NoError(applyMetadataWatchPut(restarted, "resource_group/keyspace/states/10/test_group", string(persisted)))
				re.Equal(remaining, restarted.getKeyspaceResourceGroupManager(10).getResourceGroup(group.Name, false).getRUToken())
			})
		}
	})

	t.Run("metadata_readers_follow_initialized_snapshots", func(t *testing.T) {
		re := require.New(t)
		m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
		m.writeRole = ResourceGroupWriteRolePDMetaOnly
		group := newMetadataWatcherResourceGroup("test_group", 5, 10000, 5000000)
		re.NoError(applyMetadataWatchPut(m, "resource_group/keyspace/settings/10/test_group", mustMarshalResourceGroup(t, group)))
		now := time.Now()
		for _, tokens := range []float64{100000, 70000} {
			snapshot, err := json.Marshal(&GroupStates{RU: &GroupTokenBucketState{
				Tokens: tokens, LastUpdate: &now, Initialized: true,
			}})
			re.NoError(err)
			re.NoError(applyMetadataWatchPut(m, "resource_group/keyspace/states/10/test_group", string(snapshot)))
			re.Equal(tokens, m.getKeyspaceResourceGroupManager(10).getResourceGroup(group.Name, false).getRUToken())
		}
	})

	t.Run("loads_settings_states_controller_config_and_service_limit", func(t *testing.T) {
		re := require.New(t)

		m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
		group := newMetadataWatcherResourceGroup("test_group", 5, 100, 200)
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/settings/10/test_group"), Value: []byte(mustMarshalResourceGroup(t, group)), ModRevision: 1}))

		krgm := m.getKeyspaceResourceGroupManager(10)
		re.NotNil(krgm)
		cachedGroup := krgm.getResourceGroup("test_group", false)
		re.NotNil(cachedGroup)
		re.Equal(uint32(5), cachedGroup.Priority)
		re.Equal(float64(100), cachedGroup.getFillRate())

		now := time.Now()
		rawStates, err := json.Marshal(&GroupStates{
			RU: &GroupTokenBucketState{
				Tokens:     321,
				LastUpdate: &now,
			},
			RUConsumption: &rmpb.Consumption{RRU: 11, WRU: 22},
		})
		re.NoError(err)
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/states/10/test_group"), Value: []byte(string(rawStates)), ModRevision: 2}))

		cachedGroup = krgm.getResourceGroup("test_group", true)
		re.NotNil(cachedGroup)
		re.InDelta(321, cachedGroup.RUSettings.RU.Tokens, 0.001)
		re.Equal(float64(11), cachedGroup.RUConsumption.RRU)
		re.Equal(float64(22), cachedGroup.RUConsumption.WRU)

		krgm.getMutableResourceGroup("test_group").UpdateRUConsumption(&rmpb.Consumption{RRU: 1})
		for range 2 {
			re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/states/10/test_group"), Value: []byte(string(rawStates)), ModRevision: 2}))
			cachedGroup = krgm.getResourceGroup("test_group", true)
			re.Equal(12.0, cachedGroup.RUConsumption.RRU)
			re.Equal(22.0, cachedGroup.RUConsumption.WRU)
		}

		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/states/99/ghost"), Value: []byte(string(rawStates)), ModRevision: 3}))

		rawControllerConfig, err := json.Marshal(&ControllerConfig{
			RequestUnit: RequestUnitConfig{
				ReadBaseCost:  0.5,
				WriteBaseCost: 2.0,
			},
		})
		re.NoError(err)
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/controller"), Value: []byte(string(rawControllerConfig)), ModRevision: 4}))
		re.InDelta(0.5, m.GetControllerConfig().RequestUnit.ReadBaseCost, 0.00001)
		re.InDelta(2.0, m.GetControllerConfig().RequestUnit.WriteBaseCost, 0.00001)

		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/service_limits/10"), Value: []byte("123.5"), ModRevision: 5}))
		re.InDelta(123.5, m.GetKeyspaceServiceLimiter(10).ServiceLimit, 0.00001)
	})

	t.Run("initializes_default_group_for_watcher_created_keyspace", func(t *testing.T) {
		testCases := []struct {
			name     string
			key      string
			rawValue string
			check    func(*require.Assertions, *Manager)
		}{
			{
				name:     "settings_update",
				key:      "resource_group/keyspace/settings/10/test_group",
				rawValue: mustMarshalResourceGroup(t, newMetadataWatcherResourceGroup("test_group", 5, 100, 200)),
				check: func(re *require.Assertions, m *Manager) {
					krgm := m.getKeyspaceResourceGroupManager(10)
					re.NotNil(krgm)
					re.NotNil(krgm.getResourceGroup(DefaultResourceGroupName, false))
				},
			},
			{
				name:     "service_limit_update",
				key:      "resource_group/keyspace/service_limits/10",
				rawValue: "123.5",
				check: func(re *require.Assertions, m *Manager) {
					krgm := m.getKeyspaceResourceGroupManager(10)
					re.NotNil(krgm)
					re.NotNil(krgm.getResourceGroup(DefaultResourceGroupName, false))
					re.InDelta(123.5, m.GetKeyspaceServiceLimiter(10).ServiceLimit, 0.00001)
				},
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				re := require.New(t)
				m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())

				re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte(tc.key), Value: []byte(tc.rawValue), ModRevision: 1}))
				tc.check(re, m)
			})
		}
	})

	t.Run("applies_existing_service_limit_to_new_group", func(t *testing.T) {
		re := require.New(t)

		m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/service_limits/10"), Value: []byte("123.5"), ModRevision: 1}))

		group := newMetadataWatcherResourceGroup("burstable_group", 5, 100, -1)
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/settings/10/burstable_group"), Value: []byte(mustMarshalResourceGroup(t, group)), ModRevision: 2}))

		krgm := m.getKeyspaceResourceGroupManager(10)
		re.NotNil(krgm)
		current := krgm.getMutableResourceGroup(group.Name)
		re.NotNil(current)
		re.Equal(int64(123), current.getOverrideBurstLimit())
		re.Equal(int64(123), current.getBurstLimit())
	})

	t.Run("does_not_overwrite_storage_payload_when_default_group_arrives_first", func(t *testing.T) {
		re := require.New(t)

		memStorage := storage.NewStorageWithMemoryBackend()
		m := newMetadataWatcherTestManager(memStorage)
		defaultGroup := newMetadataWatcherResourceGroup(DefaultResourceGroupName, 1, 1000, -1)
		rawDefaultGroup := mustMarshalResourceGroup(t, defaultGroup)
		re.NoError(memStorage.Save(keypath.KeyspaceResourceGroupSettingPath(10, DefaultResourceGroupName), rawDefaultGroup))

		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/settings/10/default"), Value: []byte(rawDefaultGroup), ModRevision: 1}))

		stored, err := memStorage.Load(keypath.KeyspaceResourceGroupSettingPath(10, DefaultResourceGroupName))
		re.NoError(err)
		re.NotEmpty(stored)

		persisted := &rmpb.ResourceGroup{}
		re.NoError(proto.Unmarshal([]byte(stored), persisted))
		re.Equal(defaultGroup.Priority, persisted.Priority)
		re.Equal(
			defaultGroup.GetRUSettings().GetRU().GetSettings().GetFillRate(),
			persisted.GetRUSettings().GetRU().GetSettings().GetFillRate(),
		)
	})

	t.Run("service_limit_update_does_not_persist_reserved_default_group", func(t *testing.T) {
		re := require.New(t)

		memStorage := storage.NewStorageWithMemoryBackend()
		m := newMetadataWatcherTestManager(memStorage)

		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/service_limits/10"), Value: []byte("123.5"), ModRevision: 1}))

		storedSettings, err := memStorage.Load(keypath.KeyspaceResourceGroupSettingPath(10, DefaultResourceGroupName))
		re.NoError(err)
		re.Empty(storedSettings)

		storedStates, err := memStorage.Load(keypath.KeyspaceResourceGroupStatePath(10, DefaultResourceGroupName))
		re.NoError(err)
		re.Empty(storedStates)
	})
}

func TestMetadataWatcherSettingsUpdateDoesNotBlockOtherGroups(t *testing.T) {
	re := require.New(t)
	m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
	a := newMetadataWatcherResourceGroup("group_a", 5, 2000, 20000000)
	b := newMetadataWatcherResourceGroup("group_b", 5, 2000, 20000000)
	re.NoError(m.AddResourceGroup(a))
	re.NoError(m.AddResourceGroup(b))
	krgm := m.getKeyspaceResourceGroupManager(10)
	original := krgm.getMutableResourceGroup(a.Name)
	other := krgm.getMutableResourceGroup(b.Name)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	logger, props, err := log.InitLogger(&log.Config{Level: "info"}, zap.Hooks(func(entry zapcore.Entry) error {
		if entry.Message == "patch resource group settings" {
			close(entered)
			<-release
		}
		return nil
	}))
	re.NoError(err)
	t.Cleanup(log.ReplaceGlobals(logger, props))
	done := make(chan error, 1)
	raw := mustMarshalResourceGroup(t, a)
	go func() { done <- krgm.upsertResourceGroupFromRaw(a.Name, raw, 1, 0) }()
	t.Cleanup(unblock)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("settings update did not reach the logging boundary")
	}
	lookup := make(chan *ResourceGroup, 1)
	go func() { lookup <- krgm.getMutableResourceGroup(b.Name) }()
	select {
	case current := <-lookup:
		re.Same(other, current)
	case <-time.After(5 * time.Second):
		t.Fatal("settings update for group A blocked token lookup for group B")
	}
	// A local recreation must remain cached when the old update finishes.
	re.NoError(m.DeleteResourceGroup(10, a.Name))
	a.Priority = 9
	re.NoError(m.AddResourceGroup(a))
	replacement := krgm.getMutableResourceGroup(a.Name)
	re.NotSame(original, replacement)
	unblock()
	re.NoError(<-done)
	re.Same(replacement, krgm.getMutableResourceGroup(a.Name))
	re.Equal(uint32(9), replacement.Clone(false).Priority)
	re.Greater(replacement.GetGroupStates().SettingsCreateRevision, original.GetGroupStates().SettingsCreateRevision)
}

func TestMetadataWatcherLocalGroupGeneration(t *testing.T) {
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
	for _, name := range []string{"unobserved_creation", "observed_creation"} {
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			m := &Manager{storage: store, krgms: make(map[uint32]*keyspaceResourceGroupManager), controllerConfig: &ControllerConfig{}}
			group := newMetadataWatcherResourceGroup(name, 5, 2000, 20000000)
			group.RUSettings.RU.Tokens = 200000
			re.NoError(m.AddResourceGroup(group))
			krgm := m.getKeyspaceResourceGroupManager(10)
			original := krgm.getMutableResourceGroup(group.Name)
			tracker := krgm.getOrCreateGroupRUTracker(group.Name)
			now := time.Now()
			initialGrant, _ := original.RequestRU(now, 10000, 10000, 1, tracker, krgm.serviceLimiter)
			re.NotNil(initialGrant)
			balance := original.getRUToken()
			key := keypath.KeyspaceResourceGroupSettingPath(10, group.Name)
			resp, err := client.Get(t.Context(), key)
			re.NoError(err)
			re.Len(resp.Kvs, 1)
			if name == "observed_creation" {
				re.NoError(m.handleMetadataWatchPut(resp.Kvs[0]))
				re.Same(original, krgm.getMutableResourceGroup(group.Name))
				re.Equal(balance, original.getRUToken())
			}
			_, err = client.Delete(t.Context(), key)
			re.NoError(err)
			_, err = client.Put(t.Context(), key, mustMarshalResourceGroup(t, group))
			re.NoError(err)
			resp, err = client.Get(t.Context(), key)
			re.NoError(err)
			re.Len(resp.Kvs, 1)
			re.NoError(m.handleMetadataWatchPut(resp.Kvs[0]))
			re.NotSame(original, krgm.getMutableResourceGroup(group.Name))
			re.NotSame(tracker, krgm.getOrCreateGroupRUTracker(group.Name))
		})
	}
}

func TestMetadataWatcherStateGeneration(t *testing.T) {
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	store := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
	for _, scenario := range []string{"snapshot", "watch", "pd_reload"} {
		t.Run(scenario, func(t *testing.T) {
			re := require.New(t)
			newManager := func(role ResourceGroupWriteRole) *Manager {
				return &Manager{storage: store, krgms: make(map[uint32]*keyspaceResourceGroupManager), controllerConfig: &ControllerConfig{}, writeRole: role}
			}
			pd, rm := newManager(ResourceGroupWriteRolePDMetaOnly), newManager(ResourceGroupWriteRoleLegacyAll)
			group := newMetadataWatcherResourceGroup(scenario, 5, 2000, 20000000)
			group.RUSettings.RU.Tokens = 200000
			re.NoError(pd.AddResourceGroup(group))
			settingKey := keypath.KeyspaceResourceGroupSettingPath(10, group.Name)
			stateKey := keypath.KeyspaceResourceGroupStatePath(10, group.Name)
			initial, err := client.Get(t.Context(), settingKey)
			re.NoError(err)
			re.Len(initial.Kvs, 1)
			re.NoError(rm.handleMetadataWatchPut(initial.Kvs[0]))
			krgm := rm.getKeyspaceResourceGroupManager(10)
			original := krgm.getMutableResourceGroup(group.Name)
			original.UpdateRUConsumption(&rmpb.Consumption{RRU: 123})
			now := time.Now()
			initialGrant, _ := original.RequestRU(now, 10000, 10000, 1, krgm.getOrCreateGroupRUTracker(group.Name), krgm.serviceLimiter)
			re.NotNil(initialGrant)
			re.NoError(pd.DeleteResourceGroup(10, group.Name))
			group.RUSettings.RU.Tokens = 50000
			re.NoError(pd.AddResourceGroup(group))
			// The disconnected writer creates the stale state key after recreation.
			krgm.persistResourceGroupRunningState()
			current, err := client.Get(t.Context(), settingKey)
			re.NoError(err)
			re.Len(current.Kvs, 1)
			re.Greater(current.Kvs[0].CreateRevision, initial.Kvs[0].CreateRevision)
			state, err := client.Get(t.Context(), stateKey)
			re.NoError(err)
			re.Len(state.Kvs, 1)
			re.Greater(state.Kvs[0].CreateRevision, current.Kvs[0].CreateRevision)
			loadSnapshot := func(manager *Manager) {
				response, err := client.Get(t.Context(), resourceGroupWatchPrefix, clientv3.WithPrefix())
				re.NoError(err)
				snapshot := manager.newMetadataSnapshot()
				snapshot.puts = response.Kvs
				re.NoError(manager.applyMetadataSnapshot(snapshot))
			}
			if scenario == "pd_reload" {
				pd = newManager(ResourceGroupWriteRolePDMetaOnly)
				re.NoError(pd.loadKeyspaceResourceGroups())
				loaded := pd.getKeyspaceResourceGroupManager(10).getMutableResourceGroup(group.Name)
				re.Equal(50000., loaded.getRUToken())
				re.Equal(current.Kvs[0].CreateRevision, loaded.GetGroupStates().SettingsCreateRevision)
				re.Zero(loaded.Clone(true).RUConsumption.GetRRU())
				re.NoError(pd.ModifyResourceGroup(newMetadataWatcherResourceGroup(group.Name, 5, 3000, 20000000)))
				persisted, err := client.Get(t.Context(), settingKey)
				re.NoError(err)
				re.Len(persisted.Kvs, 1)
				settings := &rmpb.ResourceGroup{}
				re.NoError(proto.Unmarshal(persisted.Kvs[0].Value, settings))
				re.Equal(50000., settings.GetRUSettings().GetRU().GetTokens())
				re.Zero(settings.GetRUStats().GetRRU())
			}
			if scenario != "watch" {
				fence, err := client.Put(t.Context(), "/metadata-state-generation-fence", "")
				re.NoError(err)
				_, err = client.Compact(t.Context(), fence.Header.Revision)
				re.NoError(err)
				loadSnapshot(rm)
			} else {
				re.NoError(rm.handleMetadataWatchPut(current.Kvs[0]))
				re.NoError(rm.handleMetadataWatchPut(state.Kvs[0]))
			}
			recreated := krgm.getMutableResourceGroup(group.Name)
			re.NotSame(original, recreated)
			re.Equal(50000., recreated.getRUToken())
			re.Zero(recreated.Clone(true).RUConsumption.GetRRU())
			grant, _ := recreated.RequestRU(now, 10000, 10000, 1, krgm.getOrCreateGroupRUTracker(group.Name), krgm.serviceLimiter)
			re.NotNil(grant)
			re.Equal(10000., grant.GrantedTokens.Tokens)
			balance := recreated.getRUToken()
			recreated.UpdateRUConsumption(&rmpb.Consumption{RRU: 7})
			krgm.persistResourceGroupRunningState()
			// Matching state and pre-upgrade state without a generation both restore.
			for _, legacy := range []bool{false, true} {
				if legacy {
					state, err := client.Get(t.Context(), stateKey)
					re.NoError(err)
					re.Len(state.Kvs, 1)
					var fields map[string]json.RawMessage
					re.NoError(json.Unmarshal(state.Kvs[0].Value, &fields))
					delete(fields, "settings_create_revision")
					raw, err := json.Marshal(fields)
					re.NoError(err)
					_, err = client.Put(t.Context(), stateKey, string(raw))
					re.NoError(err)
				}
				for _, role := range []ResourceGroupWriteRole{ResourceGroupWriteRoleLegacyAll, ResourceGroupWriteRolePDMetaOnly} {
					restarted := newManager(role)
					if role == ResourceGroupWriteRolePDMetaOnly {
						re.NoError(restarted.loadKeyspaceResourceGroups())
					} else {
						loadSnapshot(restarted)
					}
					restored := restarted.getKeyspaceResourceGroupManager(10).getMutableResourceGroup(group.Name)
					re.Equal(balance, restored.getRUToken())
					re.Equal(7., restored.Clone(true).RUConsumption.GetRRU())
				}
			}
		})
	}
}

func TestMetadataWatcherInitDrainsPreviousTerm(t *testing.T) {
	re := require.New(t)
	previousExited := make(chan struct{})
	store := &drainingMetadataStorage{Storage: storage.NewStorageWithMemoryBackend(), previousExited: previousExited}
	m := newManagerBase(&ControllerConfig{}, ResourceGroupWriteRoleLegacyAll)
	m.storage, m.srv, m.enableMetadataWatcher = store, &testBasicServer{}, true
	previousCtx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); m.close() })
	originalFactory := newMetadataLoopWatcher
	t.Cleanup(func() { newMetadataLoopWatcher = originalFactory })
	first := true
	newMetadataLoopWatcher = func(ctx context.Context, wg *sync.WaitGroup, _ *clientv3.Client, _, _ string,
		_ func([]*clientv3.Event) error, _, _ func(*mvccpb.KeyValue) error,
		_ func([]*clientv3.Event) error, _ bool) metadataLoopWatcher {
		if first {
			first = false
			wg.Go(func() {
				<-ctx.Done()
				close(previousExited)
			})
		}
		return &fakeMetadataLoopWatcher{}
	}
	re.NoError(m.initializeMetadataWatcher(previousCtx))
	re.NoError(m.Init(t.Context()))
}

func TestMetadataWatcherSnapshotRecovery(t *testing.T) {
	for _, scenario := range []string{"local_deletion", "default_deletion", "modify", "delete", "replacement_state", "controller", "ru_version", "service_limit"} {
		t.Run(scenario, func(t *testing.T) {
			re := require.New(t)
			store := storage.NewStorageWithMemoryBackend()
			m := newMetadataWatcherTestManager(store)
			m.srv = &testBasicServer{}
			watcher := &fakeMetadataLoopWatcher{}
			var put func(*mvccpb.KeyValue) error
			var post func([]*clientv3.Event) error
			originalFactory := newMetadataLoopWatcher
			t.Cleanup(func() { newMetadataLoopWatcher = originalFactory })
			newMetadataLoopWatcher = func(_ context.Context, _ *sync.WaitGroup, _ *clientv3.Client, _, _ string,
				_ func([]*clientv3.Event) error, putFn, _ func(*mvccpb.KeyValue) error,
				postFn func([]*clientv3.Event) error, _ bool) metadataLoopWatcher {
				put, post = putFn, postFn
				return watcher
			}
			re.NoError(m.initializeMetadataWatcher(t.Context()))
			begin := func() {
				if watcher.beforeLoadFn != nil {
					watcher.beforeLoadFn()
				}
			}
			finish := func() {
				if watcher.afterLoadFn != nil {
					watcher.afterLoadFn(true)
				}
				re.NoError(post(nil))
			}
			if scenario == "controller" || scenario == "ru_version" || scenario == "service_limit" {
				if scenario == "service_limit" {
					re.NoError(m.SetKeyspaceServiceLimit(10, 50))
				}
				entered, proceed := make(chan struct{}), make(chan struct{})
				paused := &pausedMetadataWriteStorage{Storage: store, beforeWrite: func() {
					close(entered)
					<-proceed
				}}
				m.storage = paused
				if scenario == "service_limit" {
					m.getKeyspaceResourceGroupManager(10).serviceLimiter.storage = paused
				}
				done := make(chan error, 1)
				go func() {
					switch scenario {
					case "controller":
						done <- m.UpdateControllerConfigItem("request-unit.read-base-cost", 1.5)
					case "service_limit":
						done <- m.SetKeyspaceServiceLimit(10, 100)
					default:
						done <- m.SetKeyspaceRUVersion(10, 2)
					}
				}()
				select {
				case <-entered:
				case err := <-done:
					t.Fatalf("controller mutation returned before persistence: %v", err)
				}
				acquired := m.metadataSnapshotMu.TryLock()
				if acquired {
					m.metadataSnapshotMu.Unlock()
				}
				close(proceed)
				re.NoError(<-done)
				re.False(acquired, "snapshot loading must exclude an in-flight controller mutation")
				m.storage = store
				if scenario == "service_limit" {
					m.getKeyspaceResourceGroupManager(10).serviceLimiter.storage = store
					persisted, err := store.LoadServiceLimit(10)
					re.NoError(err)
					re.Equal(100., persisted)
					begin()
					re.NoError(put(&mvccpb.KeyValue{Key: []byte(keypath.KeyspaceServiceLimitPath(10)), Value: []byte("100")}))
					go func() { done <- m.SetKeyspaceServiceLimit(10, 50) }()
					finish()
					re.NoError(<-done)
					re.Equal(50., m.GetKeyspaceServiceLimiter(10).ServiceLimit)
					persisted, err = store.LoadServiceLimit(10)
					re.NoError(err)
					re.Equal(50., persisted)
					return
				}
				raw, err := store.LoadControllerConfig()
				re.NoError(err)
				begin()
				re.NoError(put(&mvccpb.KeyValue{Key: []byte(keypath.ControllerConfigPath()), Value: []byte(raw)}))
				finish()
				re.NoError(m.UpdateControllerConfigItem("enable-controller-trace-log", "true"))
				raw, err = store.LoadControllerConfig()
				re.NoError(err)
				persisted := &ControllerConfig{}
				re.NoError(json.Unmarshal([]byte(raw), persisted))
				if scenario == "controller" {
					re.Equal(1.5, persisted.RequestUnit.ReadBaseCost)
				} else {
					re.Equal(int32(2), persisted.RUVersionPolicy.Overrides[10])
				}
				return
			}
			group := newMetadataWatcherResourceGroup("test_group", 5, 2000, 20000000)
			group.RUSettings.RU.Tokens = 200000
			if scenario == "default_deletion" {
				group.Name = DefaultResourceGroupName
			}
			key := keypath.KeyspaceResourceGroupSettingPath(10, group.Name)
			if scenario == "local_deletion" {
				re.NoError(m.AddResourceGroup(group))
				krgm := m.getKeyspaceResourceGroupManager(10)
				krgm.getOrCreateGroupRUTracker(group.Name)
				begin()
				// Local insertions wait for snapshot publication, then remain visible.
				late := newMetadataWatcherResourceGroup("late_group", 5, 2000, 20000000)
				added := make(chan error, 1)
				go func() { added <- m.AddResourceGroup(late) }()
				finish()
				re.NoError(<-added)
				re.Nil(krgm.getMutableResourceGroup(group.Name))
				re.Nil(krgm.getGroupRUTracker(group.Name))
				re.NotNil(krgm.getMutableResourceGroup(late.Name))
				return
			}
			settings := &mvccpb.KeyValue{Key: []byte(key), Value: []byte(mustMarshalResourceGroup(t, group)), CreateRevision: 10}
			re.NoError(put(settings))
			krgm := m.getKeyspaceResourceGroupManager(10)
			original := krgm.getMutableResourceGroup(group.Name)
			if scenario == "default_deletion" {
				tracker := krgm.getOrCreateGroupRUTracker(group.Name)
				now := time.Now()
				tracker.sample(1, now, 0)
				tracker.sample(1, now.Add(time.Second), 100)
				re.Positive(krgm.calculateDemandInfo([]*ResourceGroup{original}).totalBasicRUDemand)
				begin()
				finish()
				replacement := krgm.getMutableResourceGroup(group.Name)
				re.NotSame(original, replacement)
				re.Zero(krgm.calculateDemandInfo([]*ResourceGroup{replacement}).totalBasicRUDemand)
				return
			}
			if scenario == "modify" || scenario == "delete" {
				re.NoError(store.Save(key, string(settings.Value)))
				entered, proceed := make(chan struct{}), make(chan struct{})
				krgm.storage = &pausedMetadataWriteStorage{Storage: store, beforeWrite: func() {
					close(entered)
					<-proceed
				}}
				done := make(chan error, 1)
				go func() {
					if scenario == "modify" {
						done <- m.ModifyResourceGroup(newMetadataWatcherResourceGroup(group.Name, 5, 3000, 20000000))
					} else {
						done <- m.DeleteResourceGroup(10, group.Name)
					}
				}()
				select {
				case <-entered:
				case err := <-done:
					t.Fatalf("local mutation returned before persistence: %v", err)
				}
				// Persistence is paused inside the mutation, so this attempt cannot
				// run before the worker reaches the snapshot exclusion boundary.
				acquired := m.metadataSnapshotMu.TryLock()
				if acquired {
					m.metadataSnapshotMu.Unlock()
				}
				close(proceed)
				re.NoError(<-done)
				re.False(acquired, "snapshot loading must exclude an in-flight mutation")
				stored, err := store.Load(key)
				re.NoError(err)
				begin()
				if stored != "" {
					settings.Value = []byte(stored)
					re.NoError(put(settings))
				}
				finish()
				if scenario == "modify" {
					persisted := &rmpb.ResourceGroup{}
					re.NoError(proto.Unmarshal([]byte(stored), persisted))
					re.Equal(uint64(3000), persisted.GetRUSettings().GetRU().GetSettings().GetFillRate())
					re.Equal(3000., krgm.getMutableResourceGroup(group.Name).getFillRate())
				} else {
					re.Empty(stored)
					re.Nil(krgm.getMutableResourceGroup(group.Name))
				}
				return
			}
			begin()
			settings.CreateRevision = 20
			re.NoError(put(settings))
			duringLoad := krgm.getMutableResourceGroup(group.Name)
			now := time.Now()
			initialGrant, _ := duringLoad.RequestRU(now, 10000, 10000, 1, krgm.getOrCreateGroupRUTracker(group.Name), krgm.serviceLimiter)
			re.NotNil(initialGrant)
			state, err := json.Marshal(&GroupStates{RU: &GroupTokenBucketState{Tokens: 40000, LastUpdate: &now, Initialized: true}})
			re.NoError(err)
			re.NoError(put(&mvccpb.KeyValue{Key: []byte(keypath.KeyspaceResourceGroupStatePath(10, group.Name)), Value: state}))
			finish()
			recreated := krgm.getMutableResourceGroup(group.Name)
			re.NotSame(original, recreated)
			re.Equal(40000., recreated.getRUToken())
			grant, _ := recreated.RequestRU(now, 10000, 10000, 1, krgm.getOrCreateGroupRUTracker(group.Name), krgm.serviceLimiter)
			re.NotNil(grant)
			re.Equal(10000., grant.GrantedTokens.Tokens)
			re.Equal(30000., recreated.getRUToken())
		})
	}
}

func TestMetadataWatcherRejectsCorruptInitialSettings(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	key := "resource_group/keyspace/settings/10/test_group"
	_, err := client.Put(t.Context(), key, "invalid protobuf")
	re.NoError(err)
	load := func() (*Manager, error) {
		ctx, cancel := context.WithCancel(t.Context())
		m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
		defer func() { cancel(); m.close() }()
		m.srv = &testBasicServer{client: client}
		return m, m.initializeMetadataWatcher(ctx)
	}
	_, err = load()
	re.Error(err, "a malformed quota must not be accepted as a complete snapshot")
	group := newMetadataWatcherResourceGroup("test_group", 5, 2000, 20000000)
	_, err = client.Put(t.Context(), key, mustMarshalResourceGroup(t, group))
	re.NoError(err)
	m, err := load()
	re.NoError(err)
	re.NotNil(m.getKeyspaceResourceGroupManager(10).getResourceGroup(group.Name, false))
}

func TestMetadataWatcherHandleDelete(t *testing.T) {
	t.Run("removes_group_and_service_limit", func(t *testing.T) {
		re := require.New(t)

		m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
		group := newMetadataWatcherResourceGroup("test_group", 5, 100, 200)
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/settings/10/test_group"), Value: []byte(mustMarshalResourceGroup(t, group)), ModRevision: 1}))
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/service_limits/10"), Value: []byte("123.5"), ModRevision: 2}))

		krgm := m.getKeyspaceResourceGroupManager(10)
		re.NotNil(krgm)

		re.NoError(m.handleMetadataWatchDelete("resource_group/keyspace/settings/10/test_group", 3))
		re.Nil(krgm.getResourceGroup("test_group", false))

		re.NoError(m.handleMetadataWatchDelete("resource_group/keyspace/service_limits/10", 4))
		re.InDelta(0.0, m.GetKeyspaceServiceLimiter(10).ServiceLimit, 0.00001)
	})

	t.Run("restores_default_group_runtime_fields", func(t *testing.T) {
		re := require.New(t)

		m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
		defaultGroup := newMetadataWatcherResourceGroup(DefaultResourceGroupName, middlePriority, 1000, -1)
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte("resource_group/keyspace/settings/10/default"), Value: []byte(mustMarshalResourceGroup(t, defaultGroup)), ModRevision: 1}))

		krgm := m.getKeyspaceResourceGroupManager(10)
		re.NotNil(krgm)
		currentDefault := krgm.getResourceGroup(DefaultResourceGroupName, false)
		re.NotNil(currentDefault)
		re.Equal(float64(1000), currentDefault.getFillRate())
		tracker := krgm.getOrCreateGroupRUTracker(DefaultResourceGroupName)
		now := time.Now()
		tracker.sample(1, now, 0)
		tracker.sample(1, now.Add(time.Second), 100)
		re.Positive(krgm.calculateDemandInfo([]*ResourceGroup{currentDefault}).totalBasicRUDemand)

		re.NoError(m.handleMetadataWatchDelete("resource_group/keyspace/settings/10/default", 2))
		currentDefault = krgm.getResourceGroup(DefaultResourceGroupName, false)
		re.NotNil(currentDefault)
		re.Equal(float64(UnlimitedRate), currentDefault.getFillRate())
		re.Equal(int64(UnlimitedBurstLimit), currentDefault.getBurstLimit())
		re.Equal(uint32(middlePriority), currentDefault.Priority)
		re.Zero(krgm.calculateDemandInfo([]*ResourceGroup{currentDefault}).totalBasicRUDemand)

		mutableDefault := krgm.getMutableResourceGroup(DefaultResourceGroupName)
		re.NotNil(mutableDefault)
		re.NotNil(mutableDefault.RUConsumption)
		re.NotPanics(func() {
			mutableDefault.UpdateRUConsumption(&rmpb.Consumption{RRU: 1, WRU: 2})
		})
		re.Equal(float64(1), mutableDefault.RUConsumption.RRU)
		re.Equal(float64(2), mutableDefault.RUConsumption.WRU)
	})
}

func TestMetadataWatcherSettingsRevisions(t *testing.T) {
	re := require.New(t)
	m := newMetadataWatcherTestManager(storage.NewStorageWithMemoryBackend())
	for _, name := range []string{"default", "10"} {
		key := keypath.KeyspaceResourceGroupSettingPath(10, name)
		old := mustMarshalResourceGroup(t, newMetadataWatcherResourceGroup(name, 5, 300, 0))
		newer := mustMarshalResourceGroup(t, newMetadataWatcherResourceGroup(name, 5, 700, 0))
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte(key), Value: []byte(old), ModRevision: 3}))
		krgm := m.getKeyspaceResourceGroupManager(10)
		re.NoError(m.handleMetadataWatchDelete(key, 4))
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte(key), Value: []byte(old), ModRevision: 3}))
		if name == DefaultResourceGroupName {
			re.False(krgm.defaultSettingsLoaded)
			re.Equal(float64(UnlimitedRate), krgm.getMutableResourceGroup(name).getFillRate())
		} else {
			re.Nil(krgm.getMutableResourceGroup(name))
		}
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte(key), Value: []byte(newer), ModRevision: 5}))
		re.NoError(m.handleMetadataWatchDelete(key, 4))
		re.NoError(m.handleMetadataWatchPut(&mvccpb.KeyValue{Key: []byte(key), Value: []byte(old), ModRevision: 3}))
		re.Equal(700.0, krgm.getMutableResourceGroup(name).getFillRate())
	}
}

func TestInitializeMetadataWatcher(t *testing.T) {
	t.Run("does_not_reload_service_limits", func(t *testing.T) {
		re := require.New(t)

		memStorage := &countingServiceLimitLoadStorage{Storage: storage.NewStorageWithMemoryBackend()}
		m := newMetadataWatcherTestManager(memStorage)
		m.srv = &testBasicServer{}

		originalFactory := newMetadataLoopWatcher
		defer func() { newMetadataLoopWatcher = originalFactory }()
		newMetadataLoopWatcher = func(
			_ context.Context,
			_ *sync.WaitGroup,
			_ *clientv3.Client,
			_, _ string,
			_ func([]*clientv3.Event) error,
			putFn, _ func(*mvccpb.KeyValue) error,
			_ func([]*clientv3.Event) error,
			_ bool,
		) metadataLoopWatcher {
			return &fakeMetadataLoopWatcher{
				waitLoadFn: func() error {
					return putFn(&mvccpb.KeyValue{
						Key:   []byte("resource_group/keyspace/service_limits/10"),
						Value: []byte("123.5"),
					})
				},
			}
		}

		re.NoError(m.initializeMetadataWatcher(context.Background()))
		re.Zero(memStorage.loadServiceLimitsCount)
		re.InDelta(123.5, m.GetKeyspaceServiceLimiter(10).ServiceLimit, 0.00001)
	})
}
