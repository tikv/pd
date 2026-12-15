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
	"errors"

	"github.com/gogo/protobuf/proto"
	"go.uber.org/zap"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// resolveCSEGroup copies the legacy configuration into the persisted default
// group only when neither scoped group exists.
func (m *Manager) resolveCSEGroup(ctx context.Context, keyspaceID uint32, name string, withStats bool) (*ResourceGroup, error) {
	if krgm := m.getKeyspaceResourceGroupManager(keyspaceID); krgm != nil {
		if group := krgm.getResourceGroup(name, withStats); group != nil {
			return group, nil
		}
	}
	group, err := m.resolveCSEGroupSettings(ctx, keyspaceID, name)
	if err != nil {
		return nil, err
	}
	krgm := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, false)
	return krgm.cacheCSEGroup(group).Clone(withStats), nil
}

func (m *Manager) resolveCSEGroupSettings(ctx context.Context, keyspaceID uint32, name string) (*rmpb.ResourceGroup, error) {
	// Consult etcd so an automatically provisioned in-memory default does not
	// hide the legacy group, and a concurrent settings change cannot be lost.
	ctx, cancel := context.WithTimeout(ctx, etcdutil.DefaultRequestTimeout)
	defer cancel()
	scopedKey := keypath.KeyspaceResourceGroupSettingPath(keyspaceID, name)
	defaultKey := keypath.KeyspaceResourceGroupSettingPath(keyspaceID, DefaultResourceGroupName)
	legacyKey := keypath.KeyspaceResourceGroupSettingPath(constant.NullKeyspaceID, name)

	for {
		var group *rmpb.ResourceGroup
		var createdDefault bool
		err := m.storage.RunInTxn(ctx, func(txn kv.Txn) error {
			for _, candidate := range []struct{ name, key string }{{name, scopedKey}, {DefaultResourceGroupName, defaultKey}, {name, legacyKey}} {
				raw, revision, err := kv.LoadWithRevision(txn, candidate.key)
				if err != nil {
					return err
				}
				if raw == "" && revision == 0 {
					continue
				}
				group, err = parseResourceGroupFromRaw(keyspaceID, candidate.name, raw)
				if err != nil {
					return err
				}
				if err := validateResourceGroupProto(group); err != nil {
					return err
				}
				if candidate.key != legacyKey {
					return nil
				}
				group.Name = DefaultResourceGroupName
				group.KeyspaceId = &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: keyspaceID}}
				group.RUStats = nil
				if bucket := group.GetRUSettings().GetRU(); bucket != nil {
					bucket.Tokens = 0
				}
				rawGroup, err := proto.Marshal(group)
				if err != nil {
					return err
				}
				createdDefault = true
				return txn.Save(defaultKey, string(rawGroup))
			}
			return nil
		})
		if errors.Is(err, errs.ErrEtcdTxnConflict) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		if group == nil {
			return nil, errs.ErrResourceGroupNotExists.FastGenByArgs(name)
		}
		if createdDefault {
			log.Info("rebuilt keyspace default resource group from legacy settings",
				zap.Uint32("keyspace-id", keyspaceID),
				zap.String("legacy-settings-key", legacyKey),
				zap.String("legacy-states-key", keypath.KeyspaceResourceGroupStatePath(constant.NullKeyspaceID, name)),
				zap.String("default-settings-key", defaultKey))
		}
		return group, nil
	}
}

// cacheCSEGroup publishes the resolved group before the RPC returns, even if the
// metadata watcher has not replaced its in-memory default yet.
func (krgm *keyspaceResourceGroupManager) cacheCSEGroup(settings *rmpb.ResourceGroup) *ResourceGroup {
	krgm.Lock()
	group := krgm.groups[settings.Name]
	if group == nil || (settings.Name == DefaultResourceGroupName && !krgm.defaultSettingsLoaded) {
		group = FromProtoResourceGroup(settings)
		krgm.storeGroupLocked(group, true)
	}
	krgm.Unlock()
	krgm.syncBurstabilityWithServiceLimit(group)
	return group
}
