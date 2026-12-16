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
	"errors"

	"github.com/gogo/protobuf/proto"
	"go.uber.org/zap"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// resolveCSEGroup copies the legacy configuration into the persisted default
// group only when neither scoped group exists.
func (m *Manager) resolveCSEGroup(ctx context.Context, keyspaceID uint32, name string, withStats bool) (*ResourceGroup, error) {
	ctx, cancel := context.WithTimeout(ctx, etcdutil.DefaultRequestTimeout)
	defer cancel()
	for ctx.Err() == nil {
		krgm := m.getKeyspaceResourceGroupManager(keyspaceID)
		group, version := krgm.groupSnapshot(name)
		if group != nil {
			return group.Clone(withStats), nil
		}
		resolved, err := resolveResourceGroupSettings(ctx, m.storage, keyspaceID, name, m.writeRole)
		if err != nil {
			return nil, err
		}
		if resolved == nil {
			return nil, errs.ErrResourceGroupNotExists.FastGenByArgs(name)
		}
		current := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, false)
		if krgm != nil && current != krgm {
			continue
		}
		if group := current.cacheResolvedGroup(resolved, version); group != nil {
			return group.Clone(withStats), nil
		}
	}
	return nil, ctx.Err()
}

type groupSettingsSource uint8

const (
	persistedSettings groupSettingsSource = iota
	newDefaultSettings
	legacySettings
)

// resolveResourceGroupSettings shares conditional default creation between
// normal initialization and CSE lookups. Both check persisted settings rather
// than the synthetic default in memory.
func resolveResourceGroupSettings(
	ctx context.Context, storage endpoint.ResourceGroupStorage, keyspaceID uint32, name string, role ResourceGroupWriteRole,
) (*ResourceGroup, error) {
	for ctx.Err() == nil {
		var group *ResourceGroup
		source := newDefaultSettings
		err := storage.RunInTxn(ctx, func(txn kv.Txn) error {
			if role.AllowsMetadataWrite() {
				settings, origin, err := loadOrCreateGroupSettings(txn, keyspaceID, name)
				if err != nil || settings == nil {
					return err
				}
				group = FromProtoResourceGroup(settings)
				source = origin
			} else {
				group = newDefaultResourceGroup()
			}
			// Only ordinary initialization owns initial state. CSE migration
			// copies settings alone and leaves both state keys untouched.
			if name == DefaultResourceGroupName && source != legacySettings && role.AllowsStateWrite() {
				return loadOrInitDefaultGroupState(txn, keyspaceID, group, source == newDefaultSettings)
			}
			return nil
		})
		if errors.Is(err, errs.ErrEtcdTxnConflict) {
			continue
		}
		if err == nil && source == legacySettings {
			legacyName := cseGroupName(keyspaceID)
			log.Info("rebuilt keyspace default resource group from legacy settings",
				zap.Uint32("keyspace-id", keyspaceID),
				zap.String("legacy-settings-key", keypath.KeyspaceResourceGroupSettingPath(constant.NullKeyspaceID, legacyName)),
				zap.String("legacy-states-key", keypath.KeyspaceResourceGroupStatePath(constant.NullKeyspaceID, legacyName)),
				zap.String("default-settings-key", keypath.KeyspaceResourceGroupSettingPath(keyspaceID, DefaultResourceGroupName)))
		}
		return group, err
	}
	return nil, ctx.Err()
}

func loadOrCreateGroupSettings(txn kv.Txn, keyspaceID uint32, name string) (*rmpb.ResourceGroup, groupSettingsSource, error) {
	if name != DefaultResourceGroupName {
		group, err := loadResourceGroupSettings(txn, keyspaceID, name)
		if err != nil || group != nil {
			return group, persistedSettings, err
		}
	}
	group, err := loadResourceGroupSettings(txn, keyspaceID, DefaultResourceGroupName)
	if err != nil || group != nil {
		return group, persistedSettings, err
	}
	// Both request names must check the same legacy quota before creating
	// a scoped default, regardless of which client arrives first.
	if legacyName := cseGroupName(keyspaceID); legacyName != "" {
		group, err = loadResourceGroupSettings(txn, constant.NullKeyspaceID, legacyName)
		if err != nil {
			return nil, legacySettings, err
		}
	}
	source := legacySettings
	if group != nil {
		bucket := group.GetRUSettings().GetRU()
		if bucket.GetSettings() == nil {
			return nil, source, errs.ErrInvalidGroup.FastGenByArgs("the RU settings of legacy group " + group.Name)
		}
		group.Name = DefaultResourceGroupName
		group.KeyspaceId = &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: keyspaceID}}
		group.RUStats = nil
		bucket.Tokens = 0
	} else if name == DefaultResourceGroupName {
		source = newDefaultSettings
		group = newDefaultResourceGroup().IntoProtoResourceGroup(keyspaceID)
	} else {
		return nil, source, nil
	}
	raw, err := proto.Marshal(group)
	if err != nil {
		return nil, source, err
	}
	key := keypath.KeyspaceResourceGroupSettingPath(keyspaceID, DefaultResourceGroupName)
	return group, source, txn.Save(key, string(raw))
}

// A synthetic default may already have persisted consumption. Restore it
// even if another initializer won the settings transaction.
func loadOrInitDefaultGroupState(txn kv.Txn, keyspaceID uint32, group *ResourceGroup, created bool) error {
	key := keypath.KeyspaceResourceGroupStatePath(keyspaceID, DefaultResourceGroupName)
	raw, revision, err := kv.LoadWithRevision(txn, key)
	if err != nil {
		return err
	}
	if raw != "" || revision != 0 {
		var states GroupStates
		if err := json.Unmarshal([]byte(raw), &states); err != nil {
			return err
		}
		group.SetStatesIntoResourceGroup(&states)
		return nil
	}
	if !created {
		return nil
	}
	data, err := json.Marshal(group.GetGroupStates())
	if err != nil {
		return err
	}
	return txn.Save(key, string(data))
}

func loadResourceGroupSettings(txn kv.Txn, keyspaceID uint32, name string) (*rmpb.ResourceGroup, error) {
	key := keypath.KeyspaceResourceGroupSettingPath(keyspaceID, name)
	raw, revision, err := kv.LoadWithRevision(txn, key)
	if err != nil || (raw == "" && revision == 0) {
		return nil, err
	}
	return parseResourceGroupFromRaw(keyspaceID, name, raw)
}

func (krgm *keyspaceResourceGroupManager) groupSnapshot(name string) (*ResourceGroup, uint64) {
	if krgm == nil {
		return nil, 0
	}
	krgm.RLock()
	defer krgm.RUnlock()
	return krgm.groups[name], krgm.settingsVersion
}

// cacheResolvedGroup publishes a lookup result only if no settings were applied to
// the keyspace cache after the lookup began.
func (krgm *keyspaceResourceGroupManager) cacheResolvedGroup(resolved *ResourceGroup, version uint64) *ResourceGroup {
	krgm.Lock()
	if version != krgm.settingsVersion {
		krgm.Unlock()
		return nil
	}
	group := krgm.groups[resolved.Name]
	if group != nil && (resolved.Name != DefaultResourceGroupName || krgm.defaultSettingsLoaded) {
		krgm.Unlock()
		return group
	}
	if group == nil {
		group = resolved
	} else {
		// Keep the synthetic default's accumulated consumption and object identity.
		group.Lock()
		group.Priority = resolved.Priority
		group.RUSettings = resolved.RUSettings
		group.Runaway = resolved.Runaway
		group.Background = resolved.Background
		group.Unlock()
	}
	krgm.storeGroupLocked(group, krgm.writeRole.AllowsMetadataWrite())
	krgm.Unlock()
	krgm.syncBurstabilityWithServiceLimit(group)
	return group
}
