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
	"maps"
	"strconv"
	"strings"
	"sync"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

var resourceGroupWatchPrefix = keypath.ResourceGroupPrefix()

type resourceGroupWatchEntryType uint8

const (
	// keypath.ControllerConfigPath()
	resourceGroupWatchEntryController resourceGroupWatchEntryType = iota
	// keypath.ResourceGroupSettingPrefix() and keypath.KeyspaceResourceGroupSettingPrefix()
	resourceGroupWatchEntrySettings
	// keypath.ResourceGroupStatePrefix() and keypath.KeyspaceResourceGroupStatePrefix()
	resourceGroupWatchEntryStates
	// keypath.KeyspaceServiceLimitPrefix()
	resourceGroupWatchEntryServiceLimit
)

type resourceGroupWatchTarget struct {
	entryType  resourceGroupWatchEntryType
	keyspaceID uint32
	groupName  string
}

type metadataLoopWatcher interface {
	StartWatchLoop()
	WaitLoad() error
	SetSnapshotCallbacks(func(), func(bool))
}

// metadataSnapshot keeps replacement groups private until their persisted state
// has been loaded. previous also includes groups inserted locally, which need not
// have been observed by LoopWatcher's deleted-key reconciliation.
type metadataSnapshot struct {
	puts     []*mvccpb.KeyValue
	deletes  []string
	previous map[uint32]map[string]*ResourceGroup
}

func (m *Manager) newMetadataSnapshot() *metadataSnapshot {
	snapshot := &metadataSnapshot{previous: make(map[uint32]map[string]*ResourceGroup)}
	for _, krgm := range m.getKeyspaceResourceGroupManagers() {
		krgm.RLock()
		snapshot.previous[krgm.keyspaceID] = maps.Clone(krgm.groups)
		krgm.RUnlock()
	}
	return snapshot
}

func (m *Manager) applyMetadataSnapshot(snapshot *metadataSnapshot) error {
	// Parse and restore the complete snapshot before publishing replacements.
	loaded := &Manager{
		krgms: make(map[uint32]*keyspaceResourceGroupManager), storage: m.storage,
		writeRole: m.writeRole, controllerConfig: m.GetControllerConfig(),
	}
	present := make(map[uint32]map[string]struct{})
	for _, item := range snapshot.puts {
		if err := loaded.handleMetadataWatchPut(item); err != nil {
			return err
		}
		target, ok := parseResourceGroupWatchPath(string(item.Key))
		if ok && target.entryType == resourceGroupWatchEntrySettings {
			if present[target.keyspaceID] == nil {
				present[target.keyspaceID] = make(map[string]struct{})
			}
			present[target.keyspaceID][target.groupName] = struct{}{}
		}
	}
	for keyspaceID, names := range present {
		krgm := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, false)
		krgm.ensureReservedDefaultGroupInCache()
		for name := range names {
			group := loaded.krgms[keyspaceID].groups[name]
			if err := krgm.upsertResourceGroup(group.IntoProtoResourceGroup(keyspaceID), group.settingsCreateRevision, group.GetGroupStates()); err != nil {
				log.Error("failed to apply resource group settings from snapshot",
					zap.Uint32("keyspace-id", keyspaceID), zap.String("name", name), zap.Error(err))
				return err
			}
		}
	}
	for _, item := range snapshot.puts {
		target, ok := parseResourceGroupWatchPath(string(item.Key))
		if !ok || target.entryType == resourceGroupWatchEntrySettings || target.entryType == resourceGroupWatchEntryStates {
			continue
		}
		if err := m.handleMetadataWatchPut(item); err != nil {
			return err
		}
	}
	for keyspaceID, previous := range snapshot.previous {
		m.getKeyspaceResourceGroupManager(keyspaceID).reconcileResourceGroups(previous, present[keyspaceID])
	}
	for _, key := range snapshot.deletes {
		target, ok := parseResourceGroupWatchPath(key)
		if !ok || target.entryType == resourceGroupWatchEntrySettings {
			continue // Settings deletions were reconciled against actual cache membership.
		}
		if err := m.handleMetadataWatchDelete(key); err != nil {
			return err
		}
	}
	return nil
}

var newMetadataLoopWatcher = func(
	ctx context.Context,
	wg *sync.WaitGroup,
	client *clientv3.Client,
	name, key string,
	preEventsFn func([]*clientv3.Event) error,
	putFn, deleteFn func(*mvccpb.KeyValue) error,
	postEventsFn func([]*clientv3.Event) error,
	isWithPrefix bool,
) metadataLoopWatcher {
	watcher := etcdutil.NewLoopWatcher(
		ctx,
		wg,
		client,
		name,
		key,
		preEventsFn,
		putFn,
		deleteFn,
		postEventsFn,
		isWithPrefix,
	)
	watcher.SetReconcileDeletedKeys()
	return watcher
}

func parseResourceGroupWatchPath(path string) (resourceGroupWatchTarget, bool) {
	switch {
	case path == keypath.ControllerConfigPath():
		return resourceGroupWatchTarget{
			entryType: resourceGroupWatchEntryController,
		}, true
	case strings.HasPrefix(path, keypath.ResourceGroupSettingPrefix()):
		return parseLegacyResourceGroupWatchPath(strings.TrimPrefix(path, keypath.ResourceGroupSettingPrefix()), resourceGroupWatchEntrySettings)
	case strings.HasPrefix(path, keypath.ResourceGroupStatePrefix()):
		return parseLegacyResourceGroupWatchPath(strings.TrimPrefix(path, keypath.ResourceGroupStatePrefix()), resourceGroupWatchEntryStates)
	case strings.HasPrefix(path, keypath.KeyspaceResourceGroupSettingPrefix()):
		return parseKeyspaceWatchPath(strings.TrimPrefix(path, keypath.KeyspaceResourceGroupSettingPrefix()), resourceGroupWatchEntrySettings)
	case strings.HasPrefix(path, keypath.KeyspaceResourceGroupStatePrefix()):
		return parseKeyspaceWatchPath(strings.TrimPrefix(path, keypath.KeyspaceResourceGroupStatePrefix()), resourceGroupWatchEntryStates)
	case strings.HasPrefix(path, keypath.KeyspaceServiceLimitPrefix()):
		return parseKeyspaceIDWatchPath(strings.TrimPrefix(path, keypath.KeyspaceServiceLimitPrefix()), resourceGroupWatchEntryServiceLimit)
	default:
		return resourceGroupWatchTarget{}, false
	}
}

func parseLegacyResourceGroupWatchPath(groupName string, entryType resourceGroupWatchEntryType) (resourceGroupWatchTarget, bool) {
	if groupName == "" {
		return resourceGroupWatchTarget{}, false
	}
	return resourceGroupWatchTarget{
		entryType:  entryType,
		keyspaceID: constant.NullKeyspaceID,
		groupName:  groupName,
	}, true
}

func parseKeyspaceWatchPath(path string, entryType resourceGroupWatchEntryType) (resourceGroupWatchTarget, bool) {
	keyspaceID, groupName, err := keypath.ParseKeyspaceResourceGroupPath(path)
	if err != nil {
		log.Warn("failed to parse keyspace resource group watch path",
			zap.String("path", path),
			zap.Error(err))
		return resourceGroupWatchTarget{}, false
	}
	if groupName == "" {
		log.Warn("skip keyspace resource group watch path without group name",
			zap.String("path", path))
		return resourceGroupWatchTarget{}, false
	}
	return resourceGroupWatchTarget{
		entryType:  entryType,
		keyspaceID: keyspaceID,
		groupName:  groupName,
	}, true
}

func parseKeyspaceIDWatchPath(path string, entryType resourceGroupWatchEntryType) (resourceGroupWatchTarget, bool) {
	if path == "" || strings.Contains(path, "/") {
		log.Warn("skip invalid keyspace service limit watch path",
			zap.String("path", path))
		return resourceGroupWatchTarget{}, false
	}
	keyspaceID, err := strconv.ParseUint(path, 10, 32)
	if err != nil {
		log.Warn("failed to parse keyspace service limit watch path",
			zap.String("path", path),
			zap.Error(err))
		return resourceGroupWatchTarget{}, false
	}
	return resourceGroupWatchTarget{
		entryType:  entryType,
		keyspaceID: uint32(keyspaceID),
	}, true
}

func (m *Manager) initializeMetadataWatcher(ctx context.Context) error {
	ctx, m.metadataWatcherCancel = context.WithCancel(ctx)
	m.Lock()
	m.krgms = make(map[uint32]*keyspaceResourceGroupManager)
	m.Unlock()

	var snapshot *metadataSnapshot
	putFn := func(kv *mvccpb.KeyValue) error {
		if snapshot != nil {
			snapshot.puts = append(snapshot.puts, kv)
			return nil
		}
		return m.handleMetadataWatchPut(kv)
	}
	deleteFn := func(kv *mvccpb.KeyValue) error {
		if snapshot != nil {
			snapshot.deletes = append(snapshot.deletes, string(kv.Key))
			return nil
		}
		return m.handleMetadataWatchDelete(string(kv.Key))
	}
	postEventsFn := func([]*clientv3.Event) error {
		if snapshot == nil {
			return nil
		}
		pending := snapshot
		snapshot = nil
		defer m.metadataSnapshotMu.Unlock()
		return m.applyMetadataSnapshot(pending)
	}
	watcher := newMetadataLoopWatcher(
		ctx,
		&m.metadataWatcherWG,
		m.srv.GetClient(),
		"resource-manager-metadata-watcher",
		resourceGroupWatchPrefix,
		func([]*clientv3.Event) error { return nil },
		putFn,
		deleteFn,
		postEventsFn,
		true, /* withPrefix */
	)
	watcher.SetSnapshotCallbacks(func() {
		// Local group mutations must finish before the snapshot is read or begin
		// after publication, so replay cannot overwrite them or restore deleted groups.
		m.metadataSnapshotMu.Lock()
		snapshot = m.newMetadataSnapshot()
	}, func(complete bool) {
		if !complete {
			snapshot = nil
			m.metadataSnapshotMu.Unlock()
		}
	})
	watcher.StartWatchLoop()
	if err := watcher.WaitLoad(); err != nil {
		return err
	}
	// Ensure reserved default groups exist even if settings were missing in storage.
	m.initReserved()
	return nil
}

func (m *Manager) handleMetadataWatchPut(kv *mvccpb.KeyValue) error {
	target, ok := parseResourceGroupWatchPath(string(kv.Key))
	if !ok {
		return nil
	}
	rawValue := string(kv.Value)
	switch target.entryType {
	case resourceGroupWatchEntryController:
		return m.applyControllerConfigFromRaw(rawValue)
	case resourceGroupWatchEntrySettings:
		return m.applyResourceGroupSettingFromRaw(target.keyspaceID, target.groupName, rawValue, kv.CreateRevision)
	case resourceGroupWatchEntryStates:
		return m.applyResourceGroupStatesFromRaw(target.keyspaceID, target.groupName, rawValue)
	case resourceGroupWatchEntryServiceLimit:
		return m.applyServiceLimitFromRaw(target.keyspaceID, rawValue)
	default:
		return nil
	}
}

func (m *Manager) handleMetadataWatchDelete(key string) error {
	target, ok := parseResourceGroupWatchPath(key)
	if !ok {
		return nil
	}
	if target.entryType == resourceGroupWatchEntryServiceLimit {
		krgm := m.getKeyspaceResourceGroupManager(target.keyspaceID)
		if krgm == nil {
			log.Debug("skip deleting service limit without corresponding manager",
				zap.String("key", key),
				zap.Uint32("keyspace-id", target.keyspaceID))
			return nil
		}
		krgm.setServiceLimitFromStorage(0)
		return nil
	}
	if target.entryType == resourceGroupWatchEntryStates {
		// States cleanup is handled when the settings key is deleted.
		return nil
	}
	if target.entryType != resourceGroupWatchEntrySettings {
		return nil
	}
	// Keep the reserved group alive.
	if target.groupName == DefaultResourceGroupName {
		m.getOrCreateKeyspaceResourceGroupManager(target.keyspaceID, false).restoreDefaultResourceGroupFromReserved()
		return nil
	}
	krgm := m.getKeyspaceResourceGroupManager(target.keyspaceID)
	if krgm == nil {
		log.Debug("skip deleting resource group without corresponding manager",
			zap.String("key", key),
			zap.Uint32("keyspace-id", target.keyspaceID),
			zap.String("group-name", target.groupName))
		return nil
	}
	krgm.deleteResourceGroupFromCache(target.groupName)
	return nil
}
