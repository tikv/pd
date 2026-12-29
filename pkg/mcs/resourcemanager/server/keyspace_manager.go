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
	stderrors "errors"
	"math"
	"sort"
	"time"

	"github.com/gogo/protobuf/proto"
	"go.uber.org/zap"

	"github.com/pingcap/errors"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

const (
	defaultConsumptionChanSize = 1024
	maxGroupNameLength         = 32
	middlePriority             = 8
	maxPriority                = 16
	// UnlimitedRate is the unlimited fill rate used for the default resource group.
	UnlimitedRate = math.MaxInt32
	// UnlimitedBurstLimit is the unlimited burst limit used for the default resource group.
	UnlimitedBurstLimit = -1
	// DefaultResourceGroupName is the reserved default resource group name within each keyspace.
	DefaultResourceGroupName = "default"
	maxGroupRetryDelay       = 50 * time.Millisecond
	// defaultRUTrackerTimeConstant is the default time-aware EMA time constant for the RU tracker.
	// The following values are reasonable for the RU tracker:
	//   - ~5s, which captures the RU/s spike quickly but may be too sensitive to the short-term fluctuations.
	//   - ~10s, which smooths the RU/s fluctuations but may not track the spike that quickly.
	//   - ~20s, which smooths the RU/s fluctuations but can only be used to observe the long-term trend.
	defaultRUTrackerTimeConstant = 5 * time.Second
	// minSampledRUPerSec is the threshold for clearing negligible demand on a zero sample.
	minSampledRUPerSec = 1.0
)

// consumptionItem is used to send the consumption info to the background metrics flusher.
type consumptionItem struct {
	clientUniqueID    uint64
	keyspaceID        uint32
	keyspaceName      string
	resourceGroupName string
	// targetGroup and targetCreateRevision capture the physical group generation
	// resolved by the RPC so delayed consumption does not credit a recreated group.
	targetGroup          *ResourceGroup
	targetCreateRevision int64
	*rmpb.Consumption
	isBackground bool
	isTiFlash    bool
	// A zero grant and zero trickle are valid. Keep the common single RU
	// observation inline and allocate a slice only for additional items.
	hasRequest   bool
	firstRequest requestMetricsObservation
	moreRequests []requestMetricsObservation
}

func (item *consumptionItem) bindTargetGroup(rg *ResourceGroup) {
	if rg == nil {
		return
	}
	item.targetGroup = rg
	item.targetCreateRevision = rg.getSettingsCreateRevision()
}

func (item *consumptionItem) matchesGroupGeneration(live *ResourceGroup) bool {
	if item.targetGroup == nil {
		return true
	}
	if live == item.targetGroup {
		return true
	}
	if item.targetCreateRevision == 0 {
		return false
	}
	return live.getSettingsCreateRevision() == item.targetCreateRevision
}

func (item *consumptionItem) addRequest(obs requestMetricsObservation) {
	if !item.hasRequest {
		item.firstRequest, item.hasRequest = obs, true
		return
	}
	item.moreRequests = append(item.moreRequests, obs)
}

type keyspaceResourceGroupManager struct {
	syncutil.RWMutex
	groups                map[string]*ResourceGroup
	groupRUTrackers       map[string]*groupRUTracker
	serviceLimiter        *serviceLimiter
	defaultSettingsLoaded bool // distinguishes persisted settings from the synthetic default
	// Keep the last settings revision per physical group, including deletes,
	// so delayed reads and watch events cannot resurrect a removed group.
	settingsRevisions map[string]int64

	keyspaceID uint32
	storage    endpoint.ResourceGroupStorage
	writeRole  ResourceGroupWriteRole
}

func newKeyspaceResourceGroupManager(
	keyspaceID uint32,
	storage endpoint.ResourceGroupStorage,
	writeRoles ...ResourceGroupWriteRole,
) *keyspaceResourceGroupManager {
	writeRole := ResourceGroupWriteRoleLegacyAll
	if len(writeRoles) > 0 {
		writeRole = writeRoles[0]
	}
	return &keyspaceResourceGroupManager{
		groups:            make(map[string]*ResourceGroup),
		settingsRevisions: make(map[string]int64),
		groupRUTrackers:   make(map[string]*groupRUTracker),
		keyspaceID:        keyspaceID,
		storage:           storage,
		writeRole:         writeRole,
		serviceLimiter:    newServiceLimiter(keyspaceID, 0, storage, writeRole),
	}
}

func parseResourceGroupFromRaw(keyspaceID uint32, name, rawValue string) (*rmpb.ResourceGroup, error) {
	group := &rmpb.ResourceGroup{}
	if err := proto.Unmarshal([]byte(rawValue), group); err != nil {
		log.Error("failed to parse the keyspace resource group meta info",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("name", name), zap.String("raw-value", rawValue), zap.Error(err))
		return nil, err
	}
	if group.Name != name {
		err := errors.Errorf("resource group key name %s does not match payload name %s", name, group.Name)
		log.Error("resource group name mismatch in storage payload",
			zap.Uint32("keyspace-id", keyspaceID),
			zap.String("raw-value", rawValue),
			zap.Error(err))
		return nil, err
	}
	return group, validateResourceGroupProto(group)
}

func validateResourceGroupProto(grouppb *rmpb.ResourceGroup) error {
	if len(grouppb.Name) == 0 || len(grouppb.Name) > maxGroupNameLength {
		return errs.ErrInvalidGroup.FastGenByArgs("the group name")
	}
	if grouppb.GetPriority() > maxPriority {
		return errs.ErrInvalidGroup.FastGenByArgs("the group priority")
	}
	if grouppb.GetMode() != rmpb.GroupMode_RUMode {
		return errs.ErrInvalidGroup.FastGenByArgs("the group mode: only RU mode is supported")
	}
	return nil
}

func (krgm *keyspaceResourceGroupManager) addResourceGroupFromRaw(name string, rawValue string, createRevision int64) error {
	group, err := parseResourceGroupFromRaw(krgm.keyspaceID, name, rawValue)
	if err != nil {
		return err
	}
	// Embedded PD loads the initial snapshot before serving any requests.
	resourceGroup := FromProtoResourceGroup(group)
	resourceGroup.settingsCreateRevision = createRevision
	krgm.installGroup(resourceGroup, 0, true)
	return nil
}

func (krgm *keyspaceResourceGroupManager) upsertResourceGroupFromRaw(name, rawValue string, revision, createRevision int64) error {
	group, err := parseResourceGroupFromRaw(krgm.keyspaceID, name, rawValue)
	if err != nil {
		return err
	}
	krgm.cacheResolvedGroup(name, groupSettings{group: group, revision: revision, createRevision: createRevision})
	log.Info("patch resource group settings", zap.String("name", name), zap.String("settings", group.String()))
	return nil
}

func (krgm *keyspaceResourceGroupManager) reconcileResourceGroups(previous map[string]*ResourceGroup, present map[string]struct{}) {
	krgm.Lock()
	var reserved *ResourceGroup
	for name, group := range previous {
		if _, ok := present[name]; ok || krgm.groups[name] != group {
			continue
		}
		if name == DefaultResourceGroupName {
			if group.settingsCreateRevision != 0 {
				reserved = newDefaultResourceGroup()
				krgm.groups[name] = reserved
				krgm.defaultSettingsLoaded = false
				delete(krgm.groupRUTrackers, name)
			}
			continue
		}
		delete(krgm.groups, name)
		delete(krgm.groupRUTrackers, name)
	}
	krgm.Unlock()
	if reserved != nil {
		krgm.syncBurstabilityWithServiceLimit(reserved)
	}
}

func (krgm *keyspaceResourceGroupManager) deleteResourceGroupFromCache(name string, revision int64) {
	krgm.Lock()
	if revision <= krgm.settingsRevisions[name] {
		krgm.Unlock()
		return
	}
	if name == DefaultResourceGroupName {
		group := newDefaultResourceGroup()
		delete(krgm.groupRUTrackers, name)
		krgm.storeGroupLocked(group, revision, false)
		krgm.Unlock()
		krgm.syncBurstabilityWithServiceLimit(group)
		return
	}
	delete(krgm.groups, name)
	delete(krgm.groupRUTrackers, name)
	krgm.settingsRevisions[name] = revision
	krgm.Unlock()
}

func parseGroupStates(raw string, revision int64) (*GroupStates, error) {
	states := &GroupStates{revision: revision}
	return states, json.Unmarshal([]byte(raw), states)
}

func (krgm *keyspaceResourceGroupManager) applyGroupStates(name, rawValue string, revision int64) error {
	states, err := parseGroupStates(rawValue, revision)
	if err != nil {
		return err
	}
	krgm.RLock()
	defer krgm.RUnlock()
	if group := krgm.groups[name]; group != nil {
		group.applyStates(states, krgm.writeRole.AllowsStateWrite())
	}
	return nil
}

func (krgm *keyspaceResourceGroupManager) defaultGroupLocked() *ResourceGroup {
	// A watcher-created placeholder must not hide a scoped keyspace's legacy quota.
	if krgm.keyspaceID != constant.NullKeyspaceID && krgm.writeRole.AllowsMetadataWrite() && !krgm.defaultSettingsLoaded {
		return nil
	}
	return krgm.groups[DefaultResourceGroupName]
}

func (krgm *keyspaceResourceGroupManager) initDefaultResourceGroup() {
	if err := krgm.ensureDefaultResourceGroup(context.Background()); err != nil {
		log.Warn("init default group failed", zap.Uint32("keyspace-id", krgm.keyspaceID), zap.Error(err))
	}
}

func (krgm *keyspaceResourceGroupManager) ensureDefaultResourceGroup(ctx context.Context) error {
	if krgm.getServingGroup(nil, DefaultResourceGroupName) != nil {
		return nil
	}

	_, err := retryGroupLookup(ctx, func(ctx context.Context) (*ResourceGroup, error) {
		resolved, err := resolveResourceGroupSettings(ctx, krgm.storage, krgm.keyspaceID, DefaultResourceGroupName, krgm.writeRole, false)
		if err != nil {
			return nil, err
		}
		return krgm.cacheResolvedGroup(DefaultResourceGroupName, resolved), nil
	})
	return err
}

func (krgm *keyspaceResourceGroupManager) ensureReservedDefaultGroupInCache() {
	if krgm.getMutableResourceGroup(DefaultResourceGroupName) != nil {
		return
	}
	krgm.Lock()
	if krgm.groups[DefaultResourceGroupName] != nil {
		krgm.Unlock()
		return
	}
	defaultGroup := newDefaultResourceGroup()
	krgm.storeGroupLocked(defaultGroup, 0, false)
	krgm.Unlock()
	krgm.syncBurstabilityWithServiceLimit(defaultGroup)
}

func newDefaultResourceGroup() *ResourceGroup {
	return &ResourceGroup{
		Name: DefaultResourceGroupName,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: NewRequestUnitSettings(DefaultResourceGroupName, &rmpb.TokenBucket{
			Settings: &rmpb.TokenLimitSettings{
				FillRate:   UnlimitedRate,
				BurstLimit: UnlimitedBurstLimit,
			},
		}),
		Priority:      middlePriority,
		RUConsumption: &rmpb.Consumption{},
	}
}

func saveResourceGroupSettings(txn kv.Txn, keyspaceID uint32, group *rmpb.ResourceGroup) error {
	raw, err := proto.Marshal(group)
	if err != nil {
		return err
	}
	return txn.Save(keypath.KeyspaceResourceGroupSettingPath(keyspaceID, group.Name), string(raw))
}

func (krgm *keyspaceResourceGroupManager) addResourceGroup(grouppb *rmpb.ResourceGroup) error {
	if err := validateResourceGroupProto(grouppb); err != nil {
		return err
	}
	group := FromProtoResourceGroup(grouppb)
	group.balanceInUse = true
	var revision int64
	if krgm.writeRole.AllowsMetadataWrite() {
		var err error
		revision, err = krgm.storage.RunInTxnWithRevision(context.Background(), func(txn kv.Txn) error {
			_, _, group.settingsCreateRevision, err = kv.LoadWithRevisions(txn, keypath.KeyspaceResourceGroupSettingPath(krgm.keyspaceID, group.Name))
			if err != nil {
				return err
			}
			return saveResourceGroupSettings(txn, krgm.keyspaceID, group.IntoProtoResourceGroup(krgm.keyspaceID))
		})
		if err != nil {
			return err
		}
	}
	if group.settingsCreateRevision == 0 {
		group.settingsCreateRevision = revision
	}
	if krgm.writeRole.AllowsStateWrite() {
		if err := group.persistStates(krgm.keyspaceID, krgm.storage); err != nil {
			return err
		}
	}
	krgm.installGroup(group, revision, krgm.writeRole.AllowsMetadataWrite())
	return nil
}

// installGroup installs a complete bucket from the initial snapshot or Add.
// Add replaces the bucket even if its settings watch arrived first.
func (krgm *keyspaceResourceGroupManager) installGroup(group *ResourceGroup, revision int64, persisted bool) {
	krgm.Lock()
	if persisted && revision < krgm.settingsRevisions[group.Name] {
		krgm.Unlock()
		return
	}
	krgm.storeGroupLocked(group, revision, persisted)
	krgm.Unlock()
	krgm.syncBurstabilityWithServiceLimit(group)
}

func (krgm *keyspaceResourceGroupManager) storeGroupLocked(group *ResourceGroup, revision int64, settingsPersisted bool) {
	krgm.groups[group.Name] = group
	krgm.settingsRevisions[group.Name] = revision
	if group.Name == DefaultResourceGroupName {
		krgm.defaultSettingsLoaded = settingsPersisted
	}
}

// publishSettingsLocked orders configuration by the physical settings key.
// Only the committing Modify supplies a token delta. A default checkpoint has
// its own revision, independent of configuration.
func (krgm *keyspaceResourceGroupManager) publishSettingsLocked(settings groupSettings, delta float64) *ResourceGroup {
	name := settings.group.Name
	group := krgm.groups[name]
	revision, seen := krgm.settingsRevisions[name]
	newer := settings.revision == 0 || !seen || settings.revision > revision
	if group != nil && settings.createRevision != 0 && group.settingsCreateRevision > settings.createRevision {
		return group
	}
	restore := settings.state != nil && (newer || (group != nil && (name != DefaultResourceGroupName || krgm.defaultSettingsLoaded)))
	if !newer && (group == nil || (!restore && delta == 0)) {
		return group
	}
	created := group == nil || (newer && settings.createRevision != 0 && group.settingsCreateRevision != 0 && settings.createRevision != group.settingsCreateRevision)
	if created {
		group = FromProtoResourceGroup(settings.group)
		delete(krgm.groupRUTrackers, name)
		delta = 0 // The new bucket already includes the committed balance.
	}
	group.Lock()
	defer group.Unlock()
	if newer && !created {
		if name == DefaultResourceGroupName && !krgm.defaultSettingsLoaded {
			// Never inherit the unlimited placeholder's limits or overrides.
			group.RUSettings.RU.Settings = nil
			group.overrideFillRateLocked(-1)
			group.overrideBurstLimitLocked(-1)
		}
		group.applyCommittedSettingsLocked(settings.group)
	}
	if newer && settings.createRevision != 0 {
		group.settingsCreateRevision = settings.createRevision
	}
	if restore {
		group.setStatesLocked(settings.state, krgm.writeRole.AllowsStateWrite())
	}
	if delta != 0 {
		group.RUSettings.RU.Tokens += delta
		group.balanceInUse = true
	}
	if newer {
		krgm.storeGroupLocked(group, settings.revision, settings.revision > 0)
	}
	return group
}

// waitGroupRetry returns the next delay. Both retry loops check ctx before
// starting another storage operation.
func waitGroupRetry(ctx context.Context, delay time.Duration) time.Duration {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
	return min(delay*2, maxGroupRetryDelay)
}

func (krgm *keyspaceResourceGroupManager) modifyResourceGroup(group *rmpb.ResourceGroup) error {
	if group == nil || group.Name == "" {
		return errs.ErrInvalidGroup.FastGenByArgs("the group name")
	}
	curGroup := krgm.getMutableResourceGroup(group.Name)
	if curGroup == nil {
		return errs.ErrResourceGroupNotExists.FastGenByArgs(group.Name)
	}
	if !krgm.writeRole.AllowsMetadataWrite() {
		return errMetadataWriteDisabled
	}
	if err := validateResourceGroupProto(group); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), etcdutil.DefaultRequestTimeout)
	defer cancel()
	// The next Modify snapshots the live balance, so it must wait for the
	// preceding commit's delta to reach memory. Neither the keyspace nor the
	// live bucket is locked during storage I/O.
	curGroup.Lock()
	if curGroup.modify == nil {
		curGroup.modify = make(chan struct{}, 1)
	}
	curGroup.Unlock()
	select {
	case curGroup.modify <- struct{}{}:
		defer func() { <-curGroup.modify }()
	case <-ctx.Done():
		return ctx.Err()
	}
	retryDelay := time.Millisecond
	for attempt := 0; ctx.Err() == nil; attempt++ {
		var updated groupSettings
		revision, err := krgm.storage.RunInTxnWithRevision(ctx, func(txn kv.Txn) error {
			var err error
			updated, err = krgm.patchAndSaveSettings(txn, curGroup, group, attempt)
			return err
		})
		if stderrors.Is(err, errs.ErrEtcdTxnConflict) {
			retryDelay = waitGroupRetry(ctx, retryDelay)
			continue
		}
		if err != nil {
			return err
		}
		krgm.Lock()
		// Don't credit a deleted group's delta to its replacement.
		if krgm.groups[group.Name] != curGroup && revision <= krgm.settingsRevisions[group.Name] {
			krgm.Unlock()
			return nil
		}
		delta := group.RUSettings.RU.GetTokens()
		updated.revision = revision
		if updated.createRevision == 0 {
			updated.createRevision = revision
		}
		published := krgm.publishSettingsLocked(updated, delta)
		krgm.Unlock()
		krgm.syncBurstabilityWithServiceLimit(published)
		return nil
	}
	return ctx.Err()
}

// patchAndSaveSettings stages a private snapshot and returns the settings to
// publish on commit. A failed transaction never changes the serving bucket.
func (krgm *keyspaceResourceGroupManager) patchAndSaveSettings(
	txn kv.Txn, live *ResourceGroup, patch *rmpb.ResourceGroup, attempt int,
) (groupSettings, error) {
	stored, err := loadResourceGroupSettings(txn, krgm.keyspaceID, patch.Name)
	if err != nil {
		return groupSettings{}, err
	}
	krgm.RLock()
	current, revision := krgm.groups[patch.Name], krgm.settingsRevisions[patch.Name]
	krgm.RUnlock()
	// Only the unscoped reserved default may exist solely in the cache.
	allowMissing := krgm.keyspaceID == constant.NullKeyspaceID && patch.Name == DefaultResourceGroupName
	if current != live || (stored.group == nil && !allowMissing) {
		return groupSettings{}, errs.ErrResourceGroupNotExists.FastGenByArgs(patch.Name)
	}
	var snapshot *ResourceGroup
	if stored.group != nil {
		snapshot = FromProtoResourceGroup(stored.group)
	} else {
		snapshot = newDefaultResourceGroup()
	}
	// Embedded PD bootstraps without revisions. Only the first read
	// can match that snapshot, never a retry after a conflict.
	sameRevision := revision == stored.revision || (revision == 0 && attempt == 0)
	partial := sameRevision && patch.GetRUSettings().GetRU().GetSettings() == nil
	live.RLock()
	bucket, limits := live.RUSettings.RU, snapshot.RUSettings.RU.Settings
	// Only a local partial edit can inherit the rate initialized on first use.
	// A newer stored revision wins even if it writes the same zero.
	if partial && bucket.Initialized && limits != nil && limits.FillRate == 0 && bucket.Settings.GetFillRate() == defaultRefillRate {
		limits.FillRate = defaultRefillRate
	}
	keepLimits := partial && proto.Equal(bucket.Settings, limits)
	snapshot.RUSettings.RU.Tokens = bucket.Tokens
	snapshot.RUConsumption = mergeConsumption(snapshot.RUConsumption, live.RUConsumption)
	live.RUnlock()
	if err := snapshot.PatchSettings(patch); err != nil {
		return groupSettings{}, err
	}
	updated := snapshot.IntoProtoResourceGroup(krgm.keyspaceID)
	if err := saveResourceGroupSettings(txn, krgm.keyspaceID, updated); err != nil {
		return groupSettings{}, err
	}
	if keepLimits {
		// Don't undo first use between the snapshot and publication.
		stored.group = patch
		return stored, nil
	}
	stored.group = updated
	return stored, nil
}

func (krgm *keyspaceResourceGroupManager) deleteResourceGroup(name string) error {
	if name == DefaultResourceGroupName {
		return errs.ErrDeleteReservedGroup
	}
	if krgm.getMutableResourceGroup(name) == nil {
		return errs.ErrResourceGroupNotExists.FastGenByArgs(name)
	}
	if !krgm.writeRole.AllowsMetadataWrite() {
		return errMetadataWriteDisabled
	}
	revision, err := krgm.storage.RunInTxnWithRevision(context.Background(), func(txn kv.Txn) error {
		if err := txn.Remove(keypath.KeyspaceResourceGroupSettingPath(krgm.keyspaceID, name)); err != nil {
			return err
		}
		return txn.Remove(keypath.KeyspaceResourceGroupStatePath(krgm.keyspaceID, name))
	})
	if err != nil {
		return err
	}
	krgm.deleteResourceGroupFromCache(name, revision)
	return nil
}

func (krgm *keyspaceResourceGroupManager) getResourceGroup(name string, withStats bool) *ResourceGroup {
	krgm.RLock()
	defer krgm.RUnlock()
	if group, ok := krgm.groups[name]; ok {
		return group.Clone(withStats)
	}
	return nil
}

func (krgm *keyspaceResourceGroupManager) getMutableResourceGroup(name string) *ResourceGroup {
	krgm.RLock()
	defer krgm.RUnlock()
	return krgm.groups[name]
}

// getServingGroup excludes uninitialized placeholders. Only requests with an
// explicit numeric keyspace can use the default as a CSE alias.
func (krgm *keyspaceResourceGroupManager) getServingGroup(keyspace *rmpb.KeyspaceIDValue, name string) *ResourceGroup {
	if krgm == nil {
		return nil
	}
	krgm.RLock()
	defer krgm.RUnlock()
	if name == DefaultResourceGroupName {
		return krgm.defaultGroupLocked()
	}
	group := krgm.groups[name]
	if group == nil && krgm.defaultSettingsLoaded && isCSEGroupName(keyspace, name) {
		group = krgm.groups[DefaultResourceGroupName]
	}
	return group
}

func (krgm *keyspaceResourceGroupManager) getMutableResourceGroupList() []*ResourceGroup {
	krgm.RLock()
	defer krgm.RUnlock()
	res := make([]*ResourceGroup, 0, len(krgm.groups))
	for _, group := range krgm.groups {
		res = append(res, group)
	}
	return res
}

func (krgm *keyspaceResourceGroupManager) getResourceGroupList(withStats, includeDefault bool) ([]*ResourceGroup, bool) {
	krgm.RLock()
	// A watcher delete can replace the default with a placeholder after
	// initialization. Check readiness under the same lock as the snapshot.
	ready := krgm.defaultGroupLocked() != nil
	res := make([]*ResourceGroup, 0, len(krgm.groups))
	for _, group := range krgm.groups {
		if !includeDefault && group.Name == DefaultResourceGroupName {
			continue
		}
		res = append(res, group.Clone(withStats))
	}
	krgm.RUnlock()
	sort.Slice(res, func(i, j int) bool {
		return res[i].Name < res[j].Name
	})
	return res, ready
}

func (krgm *keyspaceResourceGroupManager) persistResourceGroupRunningState() {
	if !krgm.writeRole.AllowsStateWrite() {
		return
	}
	krgm.RLock()
	keys := make([]string, 0, len(krgm.groups))
	for k := range krgm.groups {
		keys = append(keys, k)
	}
	krgm.RUnlock()
	for idx := range keys {
		krgm.RLock()
		group, ok := krgm.groups[keys[idx]]
		if ok {
			if err := group.persistStates(krgm.keyspaceID, krgm.storage); err != nil {
				log.Error("persist keyspace resource group state failed",
					zap.Uint32("keyspace-id", krgm.keyspaceID),
					zap.String("group-name", group.Name),
					zap.Int("index", idx),
					zap.Error(err))
			}
		}
		krgm.RUnlock()
	}
}

func (krgm *keyspaceResourceGroupManager) setServiceLimit(serviceLimit float64) {
	krgm.updateServiceLimit(serviceLimit, true)
}

func (krgm *keyspaceResourceGroupManager) setServiceLimitFromStorage(serviceLimit float64) {
	krgm.updateServiceLimit(serviceLimit, false)
}

func (krgm *keyspaceResourceGroupManager) updateServiceLimit(serviceLimit float64, persist bool) {
	krgm.RLock()
	serviceLimiter := krgm.serviceLimiter
	krgm.RUnlock()
	// Set the new service limit to the limiter.
	if persist {
		serviceLimiter.setServiceLimit(serviceLimit)
	} else {
		serviceLimiter.setServiceLimitNoPersist(serviceLimit)
	}
	// Cleanup the overrides if the service limit is set to 0.
	if serviceLimit <= 0 {
		krgm.cleanupOverrides()
	} else {
		krgm.invalidateBurstability(serviceLimit)
	}
}

func (krgm *keyspaceResourceGroupManager) getServiceLimiter() *serviceLimiter {
	krgm.RLock()
	defer krgm.RUnlock()
	return krgm.serviceLimiter
}

func (krgm *keyspaceResourceGroupManager) getServiceLimit() (float64, bool) {
	krgm.RLock()
	defer krgm.RUnlock()
	if krgm.serviceLimiter == nil {
		return 0, false
	}
	serviceLimit := krgm.serviceLimiter.getServiceLimit()
	if serviceLimit == 0 {
		return 0, false
	}
	return serviceLimit, true
}

func (krgm *keyspaceResourceGroupManager) getOrCreateGroupRUTracker(name string) *groupRUTracker {
	grt := krgm.getGroupRUTracker(name)
	if grt == nil {
		krgm.Lock()
		// Double check the RU tracker is not created by other goroutine.
		grt = krgm.groupRUTrackers[name]
		if grt == nil {
			grt = newGroupRUTracker()
			krgm.groupRUTrackers[name] = grt
		}
		krgm.Unlock()
	}
	return grt
}

func (krgm *keyspaceResourceGroupManager) getGroupRUTracker(name string) *groupRUTracker {
	krgm.RLock()
	defer krgm.RUnlock()
	return krgm.groupRUTrackers[name]
}

// ruTracker is used to track the RU consumption dynamically.
// It uses the algorithm of time-aware exponential moving average (EMA) to sample
// and calculate the real-time RU/s. The main reason for choosing this EMA algorithm
// is that conventional EMA algorithms or moving average algorithms over a time window
// cannot handle non-fixed frequency data sampling well. Since the reporting interval
// of RU consumption depends on the RU consumption rate of the workload, it is necessary
// to introduce a time dimension to calculate real-time RU/s more accurately.
type ruTracker struct {
	syncutil.RWMutex
	initialized bool
	// beta = ln(2) / τ, τ is the time constant which can be thought of as the half-life of the EMA.
	// For example, if τ = 5s, then the decay factor calculated by e^{-β·Δt} will be 0.5 when Δt = 5s,
	// which means the weight of the "old data" is 0.5 when the elapsed time is 5s.
	beta           float64
	lastSampleTime time.Time
	lastEMA        float64
}

func newRUTracker(timeConstant time.Duration) *ruTracker {
	return &ruTracker{
		beta: math.Log(2) / timeConstant.Seconds(),
	}
}

// Sample the RU consumption and calculate the real-time RU/s as `lastEMA`.
// - `now` is the current time point to sample the RU consumption.
// - `totalRU` is the total RU consumption within the `dur`.
func (rt *ruTracker) sample(clientUniqueID uint64, now time.Time, totalRU float64) {
	rt.Lock()
	defer rt.Unlock()
	// Calculate the elapsed duration since the last sample time.
	prevSampleTime := rt.lastSampleTime
	var dur time.Duration
	if !prevSampleTime.IsZero() {
		dur = now.Sub(prevSampleTime)
	}
	rt.lastSampleTime = now
	// If `dur` is not greater than 0, skip this record.
	if dur <= 0 {
		log.Info("skip ru tracker sample due to non-positive duration",
			zap.Uint64("client-unique-id", clientUniqueID),
			zap.Duration("dur", dur),
			zap.Time("prev-sample-time", prevSampleTime),
			zap.Time("now", now),
			zap.Float64("total-ru", totalRU),
		)
		return
	}
	durSeconds := dur.Seconds()
	// Calculate the average RU/s within the `dur`.
	ruPerSec := math.Max(0, totalRU) / durSeconds
	// If the RU tracker is not initialized, set the last EMA directly.
	if !rt.initialized {
		rt.initialized = true
		rt.lastEMA = ruPerSec
		log.Info("init ru tracker ema",
			zap.Uint64("client-unique-id", clientUniqueID),
			zap.Float64("ru-per-sec", ruPerSec),
			zap.Float64("total-ru", totalRU),
			zap.Duration("dur", dur),
		)
		return
	}
	// By using e^{-β·Δt} to calculate the decay factor, we can have the following behavior:
	//   1. The decay factor is always between 0 and 1.
	//   2. The decay factor is time-aware, the larger the time delta, the lower the weight of the "old data".
	decay := math.Exp(-rt.beta * durSeconds)
	rt.lastEMA = decay*rt.lastEMA + (1-decay)*ruPerSec
	// Clear negligible idle demand without discarding positive fractional samples.
	if ruPerSec == 0 && rt.lastEMA < minSampledRUPerSec {
		rt.lastEMA = 0
	}
}

// Get the real-time RU/s calculated by the EMA algorithm.
func (rt *ruTracker) getRUPerSec() float64 {
	rt.RLock()
	defer rt.RUnlock()
	return rt.lastEMA
}

func (rt *ruTracker) isInitialized() bool {
	rt.RLock()
	defer rt.RUnlock()
	return rt.initialized
}

// groupRUTracker is used to track the RU consumption of a resource group.
// It matains a map of RU trackers for each client unique ID.
type groupRUTracker struct {
	syncutil.RWMutex
	ruTrackers map[uint64]*ruTracker
}

func newGroupRUTracker() *groupRUTracker {
	return &groupRUTracker{
		ruTrackers: make(map[uint64]*ruTracker),
	}
}

func (grt *groupRUTracker) getRUTracker(clientUniqueID uint64) *ruTracker {
	if grt == nil {
		return nil
	}
	grt.RLock()
	rt := grt.ruTrackers[clientUniqueID]
	grt.RUnlock()
	return rt
}

func (grt *groupRUTracker) getOrCreateRUTracker(clientUniqueID uint64) *ruTracker {
	grt.RLock()
	rt := grt.ruTrackers[clientUniqueID]
	grt.RUnlock()
	if rt == nil {
		grt.Lock()
		// Double check the RU tracker is not created by other goroutine.
		rt = grt.ruTrackers[clientUniqueID]
		if rt == nil {
			rt = newRUTracker(defaultRUTrackerTimeConstant)
			grt.ruTrackers[clientUniqueID] = rt
			log.Info("create ru tracker",
				zap.Uint64("client-unique-id", clientUniqueID),
			)
		}
		grt.Unlock()
	}
	return rt
}

func (grt *groupRUTracker) sample(clientUniqueID uint64, now time.Time, totalRU float64) {
	grt.getOrCreateRUTracker(clientUniqueID).sample(clientUniqueID, now, totalRU)
}

func (grt *groupRUTracker) getRUPerSec() float64 {
	grt.RLock()
	defer grt.RUnlock()
	totalRUPerSec := 0.0
	for _, rt := range grt.ruTrackers {
		totalRUPerSec += rt.getRUPerSec()
	}
	return totalRUPerSec
}

func (grt *groupRUTracker) cleanupStaleRUTrackers() []uint64 {
	grt.Lock()
	defer grt.Unlock()
	staleClientUniqueIDs := make([]uint64, 0, len(grt.ruTrackers))
	for clientUniqueID, rt := range grt.ruTrackers {
		if time.Since(rt.lastSampleTime) < slotExpireTimeout {
			continue
		}
		delete(grt.ruTrackers, clientUniqueID)
		staleClientUniqueIDs = append(staleClientUniqueIDs, clientUniqueID)
	}
	return staleClientUniqueIDs
}

// conciliateFillRates is used to conciliate the fill rate of each resource group.
// Under the service limit, there might be multiple resource groups with different
// priorities consuming the RU at the same time. In this case, we need to conciliate
// the fill rate of the resource group to ensure the priority is properly enforced.
//
// The conciliation algorithm works as follows:
//  1. Sort resource groups by priority in descending order (higher priority first).
//  2. For each priority level (from highest to lowest):
//     a. Skip groups without RU tracker (inactive groups).
//     b. Calculate demands for all active groups in this priority level:
//     - Basic RU demand: min(realtime_RU_per_sec, fill_rate_setting)
//     - Burst RU demand:
//     * If burst_limit_setting is in [0, fill_rate_setting]: burst_demand = 0 (no extra tokens allowed)
//     * Otherwise: burst_demand = max(0, realtime_RU_per_sec - fill_rate_setting)
//     c. Determine allocation strategy based on remaining service limit:
//     - Case 1: If total RU demand (basic + burst) < remaining service limit:
//     * Grant all groups their full demanded resources (overrideFillRate = -1, overrideBurstLimit = -1)
//     * Deduct total RU demand from remaining service limit
//     - Case 2: If total RU demand >= remaining service limit:
//     * Sub-case 2.1: If basic RU demand >= remaining service limit:
//     - Sort groups by normalized RU demand (basicDemand / fillRateSetting) in ascending order
//     - Allocate proportionally based on fill rate settings:
//     overrideFillRate = min(basicDemand, remainingLimit * (fillRateSetting / totalFillRate))
//     - Set overrideBurstLimit = overrideFillRate (no extra burst allowed)
//     - Deduct allocated amount from remaining service limit and totalFillRate
//     * Sub-case 2.2: If basic RU demand < remaining service limit:
//     - First deduct totalBasicDemand from remaining service limit
//     - The remaining capacity becomes burst capacity
//     - Fully satisfy all basic demand first (overrideFillRate = -1)
//     - Distribute burst capacity proportionally among burst demand:
//     overrideBurstLimit = fillRateSetting + burstCapacity * (burstDemand / totalBurstDemand)
//     - Respect original burst_limit_setting if > 0
//     - Deduct actual burst supply (overrideBurstLimit - fillRateSetting) from remaining service limit
//  3. Continue to next priority level until all groups are processed or service limit is exhausted.
//  4. If service limit is exhausted (remainingServiceLimit == 0), set overrideFillRate = 0 and
//     overrideBurstLimit = 0 for all remaining lower priority groups (only for active groups).
//
// This ensures:
// - Higher priority groups get resources first
// - Within same priority, resources are allocated proportionally based on actual demand as much as possible
// - Basic needs are prioritized over burst needs
// - No group exceeds its configured limits
// - Inactive groups (no RU consumption) are skipped to avoid unnecessary computation
func (krgm *keyspaceResourceGroupManager) conciliateFillRates() {
	serviceLimit, isSet := krgm.getServiceLimit()
	// No need to conciliate if the service limit is not set or is 0.
	if !isSet || serviceLimit == 0 {
		return
	}
	priorityQueues := krgm.getPriorityQueues()
	if len(priorityQueues) == 0 {
		return
	}
	remainingServiceLimit := serviceLimit
	for _, queue := range priorityQueues {
		if len(queue) == 0 {
			continue
		}
		// If the remaining service limit is 0, set the fill rate of all the remaining resource groups to 0 directly.
		// Only apply this to active resource groups (those with RU tracker and actual RU consumption).
		if remainingServiceLimit == 0 {
			krgm.setZeroFillRateForAllGroups(queue)
			continue
		}

		// Calculate the basic and burst RU demands for all groups in this priority level.
		di := krgm.calculateDemandInfo(queue)
		totalRUDemand := di.totalRUDemand()
		if totalRUDemand == 0 {
			continue
		}
		// If the total real-time RU demand is greater than or equal to the remaining service limit,
		// we need to divide the remaining service limit proportionally within the same priority level.
		if totalRUDemand >= remainingServiceLimit {
			if di.totalBasicRUDemand >= remainingServiceLimit {
				// If the basic RU demand already exceeds the remaining service limit, then we can only try to meet the basic needs of
				// the resource groups through proportional allocation of the fill rate setting.
				remainingServiceLimit = di.allocateBasicRUDemand(queue, remainingServiceLimit)
			} else {
				// If the basic RU demand can be fully met, we can further satisfy the extra burst RU demand.
				remainingServiceLimit = di.allocateBurstRUDemand(queue, remainingServiceLimit)
			}
		} else {
			// If the total real-time RU demand is less than the remaining service limit, no need to divide the service limit,
			// just set the override fill rate to -1 to allow the resource group to consume as many RUs as they originally
			// need according to its fill rate setting.
			for _, group := range queue {
				if group.getBurstLimit(true) >= 0 {
					group.overrideFillRateAndBurstLimit(-1, -1)
				} else {
					// If the original burst limit is not set, set the override burst limit to the remaining service limit.
					group.overrideFillRateAndBurstLimit(-1, int64(remainingServiceLimit))
				}
			}
			// Although this priority level does not require resource limiting, it still needs to deduct the actual
			// RU consumption from `remainingServiceLimit` to reflect the concept of priority, so that the
			// available service limit share decreases level by level for lower priority groups.
			remainingServiceLimit -= totalRUDemand
		}
	}
}

func (krgm *keyspaceResourceGroupManager) getPriorityQueues() [][]*ResourceGroup {
	var buckets [maxPriority + 1][]*ResourceGroup
	krgm.RLock()
	for _, group := range krgm.groups {
		group.RLock()
		priority := group.Priority
		group.RUnlock()
		buckets[priority] = append(buckets[priority], group)
	}
	krgm.RUnlock()

	// Use the bucket index because a group's priority may have changed since bucketing.
	queues := make([][]*ResourceGroup, 0, len(buckets))
	for i := len(buckets) - 1; i >= 0; i-- {
		if len(buckets[i]) > 0 {
			queues = append(queues, buckets[i])
		}
	}
	return queues
}

func (krgm *keyspaceResourceGroupManager) setZeroFillRateForAllGroups(queue []*ResourceGroup) {
	for _, group := range queue {
		grt := krgm.getGroupRUTracker(group.Name)
		if grt == nil || grt.getRUPerSec() == 0 {
			continue
		}
		// Only set the active resource groups to avoid unnecessary overrides.
		group.overrideFillRateAndBurstLimit(0, 0)
	}
}

func (krgm *keyspaceResourceGroupManager) calculateDemandInfo(queue []*ResourceGroup) *demandInfo {
	di := &demandInfo{
		basicRUDemandMap: make(map[string]float64, len(queue)),
		burstRUDemandMap: make(map[string]float64, len(queue)),
	}
	for _, group := range queue {
		grt := krgm.getGroupRUTracker(group.Name)
		// Not found the RU tracker, skip this group.
		if grt == nil {
			continue
		}
		ruPerSec := grt.getRUPerSec()
		fillRateSetting := group.getFillRate(true)
		burstLimitSetting := float64(group.getBurstLimit(true))
		// Calculate the basic RU demand of the resource group.
		// Basic demand is the minimum of real-time RU consumption and configured fill rate.
		basicRUDemand := math.Min(ruPerSec, fillRateSetting)
		di.totalBasicRUDemand += basicRUDemand
		di.basicRUDemandMap[group.Name] = basicRUDemand
		// Calculate the burst RU demand of the resource group.
		var burstRUDemand float64
		// If the burst limit setting is within the range of [0, fillRateSetting],
		// it means the resource group is not allowed to consume extra tokens,
		// so the burst RU demand should always be 0.
		if !(0 <= burstLimitSetting && burstLimitSetting <= fillRateSetting) {
			burstRUDemand = math.Max(0, ruPerSec-fillRateSetting)
		}
		di.totalBurstRUDemand += burstRUDemand
		di.burstRUDemandMap[group.Name] = burstRUDemand
		// Calculate the total fill rate of all the resource groups in this priority level.
		di.totalFillRate += fillRateSetting
	}
	return di
}

type demandInfo struct {
	totalFillRate      float64
	totalBasicRUDemand float64
	totalBurstRUDemand float64
	basicRUDemandMap   map[string]float64
	burstRUDemandMap   map[string]float64
}

func (di *demandInfo) totalRUDemand() float64 {
	return di.totalBasicRUDemand + di.totalBurstRUDemand
}

func (di *demandInfo) allocateBasicRUDemand(
	queue []*ResourceGroup,
	remainingServiceLimit float64,
) float64 {
	type groupInfo struct {
		group              *ResourceGroup
		basicRUDemand      float64
		normalizedRUDemand float64
	}
	groupInfos := make([]*groupInfo, 0, len(queue))
	for _, group := range queue {
		basicRUDemand := di.basicRUDemandMap[group.Name]
		groupInfos = append(groupInfos, &groupInfo{
			group:         group,
			basicRUDemand: basicRUDemand,
			// The normalized RU demand is the basic RU demand divided by the fill rate setting.
			// This can represent its demand level under the fill rate setting.
			normalizedRUDemand: basicRUDemand / group.getFillRate(true),
		})
	}
	// Sort the group infos by the normalized RU demand in ascending order, low demand first.
	sort.Slice(groupInfos, func(i, j int) bool {
		return groupInfos[i].normalizedRUDemand < groupInfos[j].normalizedRUDemand
	})
	for _, gi := range groupInfos {
		fillRateSetting := gi.group.getFillRate(true)
		proportionalFillRate := remainingServiceLimit * fillRateSetting / di.totalFillRate
		// Allocate the remaining service limit proportionally based on basic demand.
		overrideFillRate := math.Min(
			gi.basicRUDemand,
			proportionalFillRate,
		)
		// Do not allow the resource group to consume extra tokens in this case,
		// so the override burst limit is set to the same as the override fill rate.
		gi.group.overrideFillRateAndBurstLimit(overrideFillRate, int64(overrideFillRate))
		// Deduct the basic RU demand from the remaining service limit.
		remainingServiceLimit -= overrideFillRate
		di.totalFillRate -= fillRateSetting
	}
	return remainingServiceLimit
}

func (di *demandInfo) allocateBurstRUDemand(
	queue []*ResourceGroup,
	remainingServiceLimit float64,
) float64 {
	remainingServiceLimit -= di.totalBasicRUDemand
	// The remaining service limit is the burst capacity.
	burstCapacity := remainingServiceLimit
	for _, group := range queue {
		burstRUDemand := di.burstRUDemandMap[group.Name]
		fillRateSetting := group.getFillRate(true)
		// Allocate the remaining service limit proportionally based on burst demand.
		overrideBurstLimit := fillRateSetting + burstCapacity*burstRUDemand/di.totalBurstRUDemand
		// Should not exceed the original burst limit setting if it's greater than 0.
		burstLimitSetting := float64(group.getBurstLimit(true))
		if burstLimitSetting > 0 {
			overrideBurstLimit = math.Min(overrideBurstLimit, burstLimitSetting)
		}
		// The basic RU demand is already met, so the override fill rate is set to -1
		// to allow the resource group to consume as many RUs as they originally need
		// according to its fill rate setting.
		group.overrideFillRateAndBurstLimit(-1, int64(overrideBurstLimit))
		// Deduct the burst supply from the remaining service limit.
		remainingServiceLimit -= math.Max(0, overrideBurstLimit-fillRateSetting)
	}
	return remainingServiceLimit
}

// Cleanup the overrides for all the resource groups.
func (krgm *keyspaceResourceGroupManager) cleanupOverrides() {
	for _, group := range krgm.getMutableResourceGroupList() {
		group.overrideFillRateAndBurstLimit(-1, -1)
	}
}

// Newly loaded groups can miss the initial service-limit replay, so apply the
// same baseline burst invalidation when they enter the cache.
func (krgm *keyspaceResourceGroupManager) syncBurstabilityWithServiceLimit(group *ResourceGroup) {
	if group == nil || group.getBurstLimit(true) >= 0 || group.getOverrideBurstLimit() >= 0 {
		return
	}
	serviceLimit, isSet := krgm.getServiceLimit()
	if !isSet || serviceLimit <= 0 {
		return
	}
	group.overrideBurstLimit(int64(serviceLimit))
}

// Since the burstable resource groups won't require tokens from the server anymore,
// we have to override the burst limit of all the resource groups to the service limit.
// This ensures the burstability of the resource groups can be properly invalidated.
func (krgm *keyspaceResourceGroupManager) invalidateBurstability(serviceLimit float64) {
	for _, group := range krgm.getMutableResourceGroupList() {
		if group.getBurstLimit(true) >= 0 {
			continue
		}
		group.overrideBurstLimit(int64(serviceLimit))
	}
}
