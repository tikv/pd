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
	"time"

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
	keyspace := keyspaceIDValue(keyspaceID)
	group, err := retryGroupLookup(ctx, func(ctx context.Context) (*ResourceGroup, error) {
		krgm := m.getKeyspaceResourceGroupManager(keyspaceID)
		cached := krgm.getServingGroup(keyspace, name)
		if cached != nil && cached.Name == name {
			return cached, nil
		}
		// A cache miss can create persisted settings. Finish that mutation before
		// a snapshot is read, or resolve against the cache after publication.
		m.metadataSnapshotMu.RLock()
		defer m.metadataSnapshotMu.RUnlock()
		// An exact match can precede its watch. Never refresh a serving default here.
		resolved, err := resolveResourceGroupSettings(ctx, m.storage, keyspaceID, name, m.writeRole, cached != nil)
		if err != nil {
			return nil, err
		}
		current := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, false)
		if krgm != nil && current != krgm {
			return nil, nil
		}
		if resolved.group == nil {
			// The exact key missed. Recheck both names after storage I/O.
			return current.getServingGroup(keyspace, name), nil
		}
		return current.cacheResolvedGroup(name, resolved), nil
	})
	if err != nil {
		return nil, err
	}
	return group.Clone(withStats), nil
}

// Retry both storage conflicts and lookups invalidated before publication
// (nil group, nil error) within the original deadline.
func retryGroupLookup(ctx context.Context, lookup func(context.Context) (*ResourceGroup, error)) (*ResourceGroup, error) {
	ctx, cancel := context.WithTimeout(ctx, etcdutil.DefaultRequestTimeout)
	defer cancel()
	delay := time.Millisecond
	for ctx.Err() == nil {
		group, err := lookup(ctx)
		if errors.Is(err, errs.ErrEtcdTxnConflict) || (group == nil && err == nil) {
			delay = waitGroupRetry(ctx, delay)
			continue
		}
		return group, err
	}
	return nil, ctx.Err()
}

type groupSettingsSource uint8

const (
	persistedSettings groupSettingsSource = iota
	newDefaultSettings
	legacySettings
)

type groupSettings struct {
	group          *rmpb.ResourceGroup
	createRevision int64
	revision       int64
	source         groupSettingsSource
	state          *GroupStates
}

// resolveResourceGroupSettings shares conditional default creation between
// normal initialization and CSE lookups. Both check persisted settings rather
// than the synthetic default in memory.
func resolveResourceGroupSettings(
	ctx context.Context, storage endpoint.ResourceGroupStorage, keyspaceID uint32, name string,
	role ResourceGroupWriteRole, exactOnly bool,
) (groupSettings, error) {
	settings := groupSettings{source: newDefaultSettings}
	commitRevision, err := storage.RunInTxnWithRevision(ctx, func(txn kv.Txn) error {
		var err error
		switch {
		case exactOnly:
			settings, err = loadResourceGroupSettings(txn, keyspaceID, name)
			return err
		case role.AllowsMetadataWrite():
			settings, err = loadOrCreateGroupSettings(txn, keyspaceID, name)
			if err != nil || settings.group == nil {
				return err
			}
		default:
			settings.group = newDefaultResourceGroup().IntoProtoResourceGroup(keyspaceID)
		}
		// A numeric alias can resolve to a persisted default. Restore its
		// state just like a direct lookup, but migrate only legacy settings.
		if settings.group.Name == DefaultResourceGroupName && settings.source != legacySettings && role.AllowsStateWrite() {
			settings.state, err = loadOrInitDefaultGroupState(txn, keyspaceID, settings.source == newDefaultSettings)
		}
		return err
	})
	if err != nil {
		return groupSettings{}, err
	}
	if settings.group == nil && !exactOnly {
		return groupSettings{}, errs.ErrResourceGroupNotExists.FastGenByArgs(name)
	}
	// Existing settings keep their own ModRevision, even on a later read.
	if role.AllowsMetadataWrite() && settings.source != persistedSettings {
		settings.revision = commitRevision
		settings.createRevision = commitRevision
	}
	if settings.source == legacySettings {
		legacyName := cseGroupName(keyspaceID)
		log.Info("rebuilt keyspace default resource group from legacy settings",
			zap.Uint32("keyspace-id", keyspaceID),
			zap.String("legacy-settings-key", keypath.KeyspaceResourceGroupSettingPath(constant.NullKeyspaceID, legacyName)),
			zap.String("legacy-states-key", keypath.KeyspaceResourceGroupStatePath(constant.NullKeyspaceID, legacyName)),
			zap.String("default-settings-key", keypath.KeyspaceResourceGroupSettingPath(keyspaceID, DefaultResourceGroupName)))
	}
	return settings, nil
}

func loadOrCreateGroupSettings(txn kv.Txn, keyspaceID uint32, name string) (groupSettings, error) {
	settings, err := loadResourceGroupSettings(txn, keyspaceID, name)
	if err == nil && settings.group == nil && name != DefaultResourceGroupName {
		settings, err = loadResourceGroupSettings(txn, keyspaceID, DefaultResourceGroupName)
	}
	if err != nil || settings.group != nil {
		return settings, err
	}
	// Both request names must check the same legacy quota before creating
	// a scoped default, regardless of which client arrives first.
	if legacyName := cseGroupName(keyspaceID); legacyName != "" {
		settings, err = loadResourceGroupSettings(txn, constant.NullKeyspaceID, legacyName)
		if err != nil {
			return groupSettings{}, err
		}
	}
	group := settings.group
	bucket := group.GetRUSettings().GetRU()
	switch {
	case bucket.GetSettings() != nil:
		settings.source = legacySettings
		group.Name = DefaultResourceGroupName
		group.KeyspaceId = keyspaceIDValue(keyspaceID)
		group.RUStats = nil
		bucket.Tokens = 0
	case name == DefaultResourceGroupName:
		// An unconfigured legacy group has no quota to inherit. Only ordinary
		// default initialization may create the standard unlimited group.
		settings.source = newDefaultSettings
		settings.group = newDefaultResourceGroup().IntoProtoResourceGroup(keyspaceID)
	case group != nil:
		return groupSettings{}, errs.ErrInvalidGroup.FastGenByArgs("the RU settings of legacy group " + group.Name)
	default:
		return groupSettings{}, nil
	}
	return settings, saveResourceGroupSettings(txn, keyspaceID, settings.group)
}

// A synthetic default may already have persisted consumption. Restore it
// even if another initializer won the settings transaction.
func loadOrInitDefaultGroupState(txn kv.Txn, keyspaceID uint32, created bool) (*GroupStates, error) {
	key := keypath.KeyspaceResourceGroupStatePath(keyspaceID, DefaultResourceGroupName)
	raw, revision, err := kv.LoadWithRevision(txn, key)
	if err != nil {
		return nil, err
	}
	if raw != "" || revision != 0 {
		return parseGroupStates(raw, revision)
	}
	if !created {
		return nil, nil
	}
	data, err := json.Marshal(newDefaultResourceGroup().GetGroupStates())
	if err != nil {
		return nil, err
	}
	return nil, txn.Save(key, string(data))
}

func loadResourceGroupSettings(txn kv.Txn, keyspaceID uint32, name string) (groupSettings, error) {
	key := keypath.KeyspaceResourceGroupSettingPath(keyspaceID, name)
	raw, revision, createRevision, err := kv.LoadWithRevisions(txn, key)
	if err != nil || (raw == "" && revision == 0) {
		return groupSettings{}, err
	}
	group, err := parseResourceGroupFromRaw(keyspaceID, name, raw)
	return groupSettings{group: group, revision: revision, createRevision: createRevision}, err
}

// cacheResolvedGroup checks the requested name again because the exact group
// can appear while a numeric lookup is resolving the default.
func (krgm *keyspaceResourceGroupManager) cacheResolvedGroup(name string, resolved groupSettings) *ResourceGroup {
	krgm.Lock()
	if exact := krgm.groups[name]; name != resolved.group.Name && exact != nil {
		krgm.Unlock()
		return exact
	}
	group := krgm.publishSettingsLocked(resolved, 0)
	// A newer delete can leave a synthetic default. Resolve again instead
	// of returning the placeholder for a persisted lookup.
	if resolved.group.Name == DefaultResourceGroupName && resolved.revision > 0 && !krgm.defaultSettingsLoaded {
		group = nil
	}
	krgm.Unlock()
	krgm.syncBurstabilityWithServiceLimit(group)
	return group
}
