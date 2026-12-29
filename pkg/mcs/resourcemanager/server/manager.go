// Copyright 2022 TiKV Project Authors.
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
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/push"
	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/log"

	bs "github.com/tikv/pd/pkg/basicserver"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/metering"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/jsonutil"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

const (
	persistLoopInterval       = time.Minute
	metricsCleanupInterval    = time.Minute
	metricsCleanupTimeout     = 20 * time.Minute
	defaultCollectIntervalSec = 20
	tickPerSecond             = time.Second

	pushMetricsTimeout = 10 * time.Second
)

type pushMetricsConfig struct {
	address  string
	interval time.Duration
}

func getPushMetricsConfig(controllerConfig *ControllerConfig) pushMetricsConfig {
	if controllerConfig == nil ||
		controllerConfig.PushMetricsAddress == "" ||
		controllerConfig.PushMetricsInterval.Duration <= 0 {
		return pushMetricsConfig{}
	}
	return pushMetricsConfig{
		address:  controllerConfig.PushMetricsAddress,
		interval: controllerConfig.PushMetricsInterval.Duration,
	}
}

func (cfg *pushMetricsConfig) syncPushMetricsTicker(
	newCfg pushMetricsConfig, ticker *time.Ticker,
) *time.Ticker {
	if *cfg == newCfg {
		return ticker
	}
	*cfg = newCfg
	if ticker != nil {
		ticker.Stop()
	}
	if newCfg.address == "" {
		return nil
	}
	ticker = time.NewTicker(newCfg.interval)
	return ticker
}

// Manager is the manager of resource group.
type Manager struct {
	syncutil.RWMutex
	cancel                context.CancelFunc
	wg                    sync.WaitGroup
	flushMu               syncutil.Mutex   // held by the running metrics flusher
	metadataSnapshotMu    syncutil.RWMutex // excludes local group mutations during snapshot recovery
	metadataWatcherCancel context.CancelFunc
	metadataWatcherWG     sync.WaitGroup
	srv                   bs.Server
	writeRole             ResourceGroupWriteRole
	enableMetadataWatcher bool
	controllerConfig      *ControllerConfig
	krgms                 map[uint32]*keyspaceResourceGroupManager
	storage               interface {
		// Used to store the resource group settings and states.
		endpoint.ResourceGroupStorage
		// Used to get the keyspace meta info.
		endpoint.KeyspaceStorage
	}
	// consumptionDispatcher queues one report and its grants per resolved group.
	consumptionDispatcher chan *consumptionItem
	// cached keyspace name for each keyspace ID.
	keyspaceNameLookup map[uint32]string
	// used to get the keyspace ID by name.
	keyspaceIDLookup map[string]uint32
	// Only the flusher accesses these maps, under flushMu. Keep them across
	// terms so a retired ID cannot reclaim a reused name after resetAll.
	metricsKeyspaceNameByID    map[uint32]string
	metricsKeyspaceOwnerByName map[string]uint32
	// allocationMetricsEnabled mirrors m.metrics.allocationMetricsEnabled for
	// lock-free RPC-side gating of cause attribution and request observations.
	allocationMetricsEnabled atomic.Bool
	// metrics is the collection of metrics.
	metrics *metrics
	// ruCollector is used to collect the RU metering data.
	ruCollector *ruCollector
}

// factoryProvider is a factory provider for the manager, which injects some specialized functions
// that need to be retrieved from the `bs.Server` instance without interacting with its interface.
type factoryProvider interface {
	GetControllerConfig() *ControllerConfig
	GetMeteringWriter() *metering.Writer
}

type metadataFactoryProvider interface {
	GetControllerConfig() *ControllerConfig
}

// writeRoleProvider is an optional provider used to configure the manager write role.
type writeRoleProvider interface {
	GetResourceGroupWriteRole() ResourceGroupWriteRole
}

// metadataWatcherProvider is an optional provider used by the independent RM service
// to switch manager bootstrap from full storage load to metadata watcher mode.
// The PD server does not implement this hook and keeps the legacy bootstrap path.
type metadataWatcherProvider interface {
	EnableResourceGroupMetadataWatcher() bool
}

func newManagerBase(controllerConfig *ControllerConfig, writeRole ResourceGroupWriteRole) *Manager {
	m := &Manager{
		writeRole:                  writeRole,
		controllerConfig:           controllerConfig,
		krgms:                      make(map[uint32]*keyspaceResourceGroupManager),
		consumptionDispatcher:      make(chan *consumptionItem, defaultConsumptionChanSize),
		keyspaceNameLookup:         make(map[uint32]string),
		keyspaceIDLookup:           make(map[string]uint32),
		metricsKeyspaceNameByID:    make(map[uint32]string),
		metricsKeyspaceOwnerByName: make(map[string]uint32),
		metrics:                    newMetrics(),
		ruCollector:                newRUCollector(),
	}
	m.allocationMetricsEnabled.Store(isTokenAllocationMetricsEnabled(controllerConfig))
	return m
}

// NewManager returns a new manager base on the given server,
// which should implement the `FactoryProvider` interface.
func NewManager[T factoryProvider](srv bs.Server) *Manager {
	fp := srv.(T)
	writeRole := ResourceGroupWriteRoleLegacyAll
	if provider, ok := any(fp).(writeRoleProvider); ok {
		writeRole = provider.GetResourceGroupWriteRole()
	}
	m := newManagerBase(fp.GetControllerConfig(), writeRole)
	if provider, ok := any(fp).(metadataWatcherProvider); ok {
		m.enableMetadataWatcher = provider.EnableResourceGroupMetadataWatcher()
	}
	// The first initialization after the server is started.
	srv.AddStartCallback(func() {
		log.Info("resource group manager starts to initialize", zap.String("name", srv.Name()))
		m.storage = endpoint.NewStorageEndpoint(
			kv.NewEtcdKVBase(srv.GetClient()),
			nil,
		)
		m.srv = srv
		// Register the RU collector to the metering writer after the server is started.
		// This ensure the metering writer is started before the RU collector is registered.
		if writer := fp.GetMeteringWriter(); writer != nil {
			writer.RegisterCollector(m.ruCollector)
		} else {
			m.ruCollector = nil
		}
	})
	// The second initialization after becoming serving.
	srv.AddServiceReadyCallback(m.Init)
	return m
}

// NewMetadataOnlyManager creates a metadata-only manager without registering lifecycle callbacks.
func NewMetadataOnlyManager[T metadataFactoryProvider](srv bs.Server) (*Manager, error) {
	fp := srv.(T)
	writeRole := ResourceGroupWriteRoleLegacyAll
	if provider, ok := any(fp).(writeRoleProvider); ok {
		writeRole = provider.GetResourceGroupWriteRole()
	}
	m := newManagerBase(fp.GetControllerConfig(), writeRole)
	m.storage = endpoint.NewStorageEndpoint(
		kv.NewEtcdKVBase(srv.GetClient()),
		nil,
	)
	m.srv = srv
	if err := m.initMetadata(srv.Context()); err != nil {
		return nil, err
	}
	return m, nil
}

// This is used for testing only now.
func (m *Manager) close() {
	if m.cancel != nil {
		m.cancel()
	}
	m.stopMetadataWatcher()
	m.wg.Wait()
}

func (m *Manager) stopMetadataWatcher() {
	if m.metadataWatcherCancel != nil {
		m.metadataWatcherCancel()
	}
	m.metadataWatcherWG.Wait()
}

// GetBasicServer returns the basic server.
func (m *Manager) GetBasicServer() bs.Server {
	return m.srv
}

// GetStorage returns the storage.
func (m *Manager) GetStorage() endpoint.ResourceGroupStorage {
	return m.storage
}

// GetWriteRole returns the manager write role.
func (m *Manager) GetWriteRole() ResourceGroupWriteRole {
	return m.writeRole
}

// GetKeyspaceServiceLimiter returns the service limit of the keyspace.
func (m *Manager) GetKeyspaceServiceLimiter(keyspaceID uint32) *serviceLimiter {
	krgm := m.getKeyspaceResourceGroupManager(keyspaceID)
	if krgm == nil {
		return nil
	}
	return krgm.getServiceLimiter().Clone()
}

// SetKeyspaceServiceLimit sets the service limit of the keyspace.
func (m *Manager) SetKeyspaceServiceLimit(keyspaceID uint32, serviceLimit float64) error {
	m.metadataSnapshotMu.RLock()
	defer m.metadataSnapshotMu.RUnlock()
	if !m.writeRole.AllowsMetadataWrite() {
		return errMetadataWriteDisabled
	}
	// If the keyspace is not found, create a new keyspace resource group manager.
	m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, true).setServiceLimit(serviceLimit)
	return nil
}

// SetKeyspaceRUVersion sets the RU version for a specific keyspace in the controller config.
func (m *Manager) SetKeyspaceRUVersion(keyspaceID uint32, ruVersion int32) error {
	m.metadataSnapshotMu.RLock()
	defer m.metadataSnapshotMu.RUnlock()
	if !m.writeRole.AllowsMetadataWrite() {
		return errMetadataWriteDisabled
	}
	m.Lock()
	if m.controllerConfig.RUVersionPolicy == nil {
		// DefaultRUVersion (v1) means no RU model change.
		// There is currently no API to modify this global default; it is
		// intentionally fixed so that only per-keyspace overrides drive version bumps.
		m.controllerConfig.RUVersionPolicy = &RUVersionPolicy{Default: DefaultRUVersion}
	}
	if m.controllerConfig.RUVersionPolicy.Overrides == nil {
		m.controllerConfig.RUVersionPolicy.Overrides = make(map[uint32]RUVersion)
	}
	defaultVersion := m.controllerConfig.RUVersionPolicy.Default
	if ruVersion == defaultVersion {
		delete(m.controllerConfig.RUVersionPolicy.Overrides, keyspaceID)
	} else {
		m.controllerConfig.RUVersionPolicy.Overrides[keyspaceID] = ruVersion
	}
	m.Unlock()
	return m.storage.SaveControllerConfig(m.controllerConfig)
}

// GetRUVersionPolicy returns a deep copy of the current RU version policy from the controller config.
// The returned value is safe to use after the lock is released.
func (m *Manager) GetRUVersionPolicy() *RUVersionPolicy {
	m.RLock()
	defer m.RUnlock()
	return m.controllerConfig.RUVersionPolicy.Clone()
}

func (m *Manager) getOrCreateKeyspaceResourceGroupManager(keyspaceID uint32, initDefault bool) *keyspaceResourceGroupManager {
	m.Lock()
	krgm, ok := m.krgms[keyspaceID]
	if !ok {
		krgm = newKeyspaceResourceGroupManager(keyspaceID, m.storage, m.writeRole)
		m.krgms[keyspaceID] = krgm
	}
	m.Unlock()
	// Init the default resource group if needed.
	if initDefault {
		krgm.initDefaultResourceGroup()
	}
	return krgm
}

func (m *Manager) getKeyspaceResourceGroupManager(keyspaceID uint32) *keyspaceResourceGroupManager {
	m.RLock()
	defer m.RUnlock()
	return m.krgms[keyspaceID]
}

// accessKeyspaceResourceGroupManager returns the manager even if default
// initialization fails so token requests can retry and report consumption.
// Metadata reads and writes must propagate the error.
func (m *Manager) accessKeyspaceResourceGroupManager(keyspaceID uint32, groupName string) (*keyspaceResourceGroupManager, error) {
	if groupName == DefaultResourceGroupName {
		krgm := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, false)
		return krgm, krgm.ensureDefaultResourceGroup(context.Background())
	}
	krgm := m.getKeyspaceResourceGroupManager(keyspaceID)
	if krgm == nil {
		return nil, errs.ErrKeyspaceNotExists.FastGenByArgs(keyspaceID)
	}
	return krgm, nil
}

// Init initializes the resource group manager.
func (m *Manager) Init(ctx context.Context) error {
	m.stopMetadataWatcher()
	if m.cancel != nil {
		m.cancel()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.enableMetadataWatcher {
		if err := m.initControllerConfig(ctx); err != nil {
			return err
		}
		// This context is derived from the leader/primary context, it will be canceled
		// from the outside loop when the leader/primary step down.
		ctx, m.cancel = context.WithCancel(ctx)
		if err := m.initializeMetadataWatcher(ctx); err != nil {
			m.cancel()
			m.stopMetadataWatcher()
			m.wg.Wait()
			return err
		}
	} else {
		if err := m.initMetadata(ctx); err != nil {
			return err
		}
		// This context is derived from the leader/primary context, it will be canceled
		// from the outside loop when the leader/primary step down.
		ctx, m.cancel = context.WithCancel(ctx)
	}
	if err := ctx.Err(); err != nil {
		m.cancel()
		return err
	}
	initialAllocationMetrics := isTokenAllocationMetricsEnabled(m.GetControllerConfig())
	m.allocationMetricsEnabled.Store(initialAllocationMetrics)
	m.wg.Add(1)
	// Start the background metrics flusher.
	go m.backgroundMetricsFlush(ctx, initialAllocationMetrics)
	if m.writeRole.AllowsStateWrite() {
		m.wg.Add(1)
		go func() {
			defer logutil.LogPanic()
			m.persistLoop(ctx)
		}()
	}
	// TODO: Add a goroutine to loadKeyspaceResourceGroups periodically to avoid
	// the resource group exists gap between PD server and resource manager service
	// during redirection.
	log.Info("resource group manager finishes initialization")
	return nil
}

func (m *Manager) initControllerConfig(ctx context.Context) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	v, err := m.storage.LoadControllerConfig()
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if err != nil {
		log.Error("resource controller config load failed", zap.Error(err), zap.String("v", v))
		return err
	}
	// Decode into a private copy before publishing under m.Lock so concurrent
	// readers (such as a stepping-down flusher) never race with json.Unmarshal.
	cfg := cloneControllerConfig(m.GetControllerConfig())
	if cfg == nil {
		cfg = &ControllerConfig{}
	}
	if err = json.Unmarshal([]byte(v), cfg); err != nil {
		log.Warn("un-marshall controller config failed, fallback to default", zap.Error(err), zap.String("v", v))
	}
	m.Lock()
	m.controllerConfig = cfg
	m.Unlock()

	// re-save the config to make sure the config has been persisted.
	if m.writeRole.AllowsMetadataWrite() {
		if err := m.storage.SaveControllerConfig(cfg); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) initMetadata(ctx context.Context) error {
	if err := m.initControllerConfig(ctx); err != nil {
		return err
	}

	// Load keyspace resource groups from the storage.
	return m.loadKeyspaceResourceGroups()
}

func (m *Manager) loadKeyspaceResourceGroups() error {
	// Empty the keyspace resource group manager map before the loading.
	m.Lock()
	m.krgms = make(map[uint32]*keyspaceResourceGroupManager)
	m.Unlock()
	// Load keyspace resource group meta info from the storage.
	loadSettings := func(keyspaceID uint32, name, rawValue string, createRevision int64) {
		// Since the default resource group might be loaded from the storage, we don't need to initialize it here.
		err := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, false).addResourceGroupFromRaw(name, rawValue, createRevision)
		if err != nil {
			log.Error("failed to add resource group to the keyspace resource group manager",
				zap.Uint32("keyspace-id", keyspaceID), zap.String("group-name", name), zap.Error(err))
		}
	}
	var err error
	if versioned, ok := m.storage.(interface {
		LoadResourceGroupSettingsWithCreateRevision(func(uint32, string, string, int64)) error
	}); ok {
		err = versioned.LoadResourceGroupSettingsWithCreateRevision(loadSettings)
	} else {
		err = m.storage.LoadResourceGroupSettings(func(keyspaceID uint32, name, rawValue string) {
			loadSettings(keyspaceID, name, rawValue, 0)
		})
	}
	if err != nil {
		return err
	}
	// Load keyspace resource group states from the storage.
	if err := m.storage.LoadResourceGroupStates(func(keyspaceID uint32, name string, rawValue string) {
		if err := m.applyResourceGroupStatesFromRaw(keyspaceID, name, rawValue, 0); err != nil {
			log.Error("failed to set resource group state",
				zap.Uint32("keyspace-id", keyspaceID), zap.String("group-name", name), zap.Error(err))
		}
	}); err != nil {
		return err
	}
	// Initialize the reserved keyspace resource group manager and default resource groups.
	m.initReserved()
	// Load service limits from the storage after all resource groups are loaded.
	return m.loadServiceLimits()
}

func (m *Manager) loadServiceLimits() error {
	return m.storage.LoadServiceLimits(func(keyspaceID uint32, serviceLimit float64) {
		m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, false).setServiceLimitFromStorage(serviceLimit)
	})
}

func cloneControllerConfig(cfg *ControllerConfig) *ControllerConfig {
	if cfg == nil {
		return nil
	}
	cloned := *cfg
	cloned.RUVersionPolicy = cfg.RUVersionPolicy.Clone()
	return &cloned
}

func (m *Manager) applyControllerConfigFromRaw(rawValue string) error {
	controllerConfig := &ControllerConfig{}
	if err := json.Unmarshal([]byte(rawValue), controllerConfig); err != nil {
		log.Error("failed to apply controller config from watcher",
			zap.String("raw-value", rawValue),
			zap.Error(err))
		return err
	}
	m.Lock()
	m.controllerConfig = controllerConfig
	m.Unlock()
	return nil
}

func (m *Manager) applyResourceGroupSettingFromRaw(keyspaceID uint32, name, rawValue string, revision, createRevision int64) error {
	krgm := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, false)
	krgm.ensureReservedDefaultGroupInCache()
	if err := krgm.upsertResourceGroupFromRaw(name, rawValue, revision, createRevision); err != nil {
		log.Error("failed to apply resource group settings from watcher",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("group-name", name),
			zap.String("raw-value", rawValue), zap.Error(err))
		return err
	}
	return nil
}

func (m *Manager) applyServiceLimitFromRaw(keyspaceID uint32, rawValue string) error {
	var serviceLimit float64
	if err := json.Unmarshal([]byte(rawValue), &serviceLimit); err != nil {
		log.Error("failed to apply service limit from watcher",
			zap.Uint32("keyspace-id", keyspaceID),
			zap.String("raw-value", rawValue),
			zap.Error(err))
		return err
	}
	krgm := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, false)
	krgm.ensureReservedDefaultGroupInCache()
	krgm.setServiceLimitFromStorage(serviceLimit)
	return nil
}

func (m *Manager) applyResourceGroupStatesFromRaw(keyspaceID uint32, name, rawValue string, revision int64) error {
	krgm := m.getKeyspaceResourceGroupManager(keyspaceID)
	if krgm == nil {
		// LoopWatcher bootstrap loads keys in lexicographic order, so settings are loaded
		// before states. If a live watch delivers states before the corresponding settings
		// create the manager, we drop the update and rely on the next persisted states sync.
		log.Debug("skip applying resource group states without corresponding manager",
			zap.Uint32("keyspace-id", keyspaceID), zap.String("group-name", name))
		return nil
	}
	return krgm.applyGroupStates(name, rawValue, revision)
}

func (m *Manager) initReserved() {
	// Initialize the null keyspace resource group manager if it doesn't exist.
	m.getOrCreateKeyspaceResourceGroupManager(constant.NullKeyspaceID, true)
	// Initialize the default resource group respectively for each keyspace if it doesn't exist.
	for _, krgm := range m.getKeyspaceResourceGroupManagers() {
		krgm.initDefaultResourceGroup()
	}
}

// UpdateControllerConfigItem updates the controller config item.
func (m *Manager) UpdateControllerConfigItem(key string, value any) error {
	m.metadataSnapshotMu.RLock()
	defer m.metadataSnapshotMu.RUnlock()
	if !m.writeRole.AllowsMetadataWrite() {
		return errMetadataWriteDisabled
	}
	kp := strings.Split(key, ".")
	if len(kp) == 0 {
		return errors.Errorf("invalid key %s", key)
	}
	m.Lock()
	controllerConfig := cloneControllerConfig(m.controllerConfig)
	var config any
	switch kp[0] {
	case "request-unit":
		config = &controllerConfig.RequestUnit
	default:
		config = controllerConfig
	}
	updated, found, err := jsonutil.AddKeyValue(config, kp[len(kp)-1], value)
	if err != nil {
		m.Unlock()
		return err
	}

	if !found {
		m.Unlock()
		return errors.Errorf("config item %s not found", key)
	}
	// Validate RUVersionPolicy after any update, regardless of the key path,
	// since the default branch merges into the full ControllerConfig.
	if err := controllerConfig.RUVersionPolicy.validate(); err != nil {
		m.Unlock()
		return err
	}
	if updated {
		if err := m.storage.SaveControllerConfig(controllerConfig); err != nil {
			m.Unlock()
			log.Error("save controller config failed", zap.Error(err))
			return err
		}
		m.controllerConfig = controllerConfig
	}
	m.Unlock()
	if updated {
		log.Info("updated controller config item", zap.String("key", key), zap.Any("value", value))
	}
	return nil
}

// GetControllerConfig returns the controller config.
func (m *Manager) GetControllerConfig() *ControllerConfig {
	m.RLock()
	defer m.RUnlock()
	return cloneControllerConfig(m.controllerConfig)
}

// AddResourceGroup puts a resource group.
// NOTE: AddResourceGroup should also be idempotent because tidb depends
// on this retry mechanism.
func (m *Manager) AddResourceGroup(grouppb *rmpb.ResourceGroup) error {
	m.metadataSnapshotMu.RLock()
	defer m.metadataSnapshotMu.RUnlock()
	if !m.writeRole.AllowsMetadataWrite() {
		return errMetadataWriteDisabled
	}
	keyspaceID := ExtractKeyspaceID(grouppb.GetKeyspaceId())
	// If the keyspace is not initialized, it means this is the first resource group created for this keyspace,
	// so we need to initialize the default resource group for the keyspace as well.
	krgm := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, true)
	if krgm == nil {
		return errs.ErrKeyspaceNotExists.FastGenByArgs(keyspaceID)
	}
	return krgm.addResourceGroup(grouppb)
}

// ModifyResourceGroup modifies an existing resource group.
func (m *Manager) ModifyResourceGroup(grouppb *rmpb.ResourceGroup) error {
	m.metadataSnapshotMu.RLock()
	defer m.metadataSnapshotMu.RUnlock()
	if !m.writeRole.AllowsMetadataWrite() {
		return errMetadataWriteDisabled
	}
	keyspaceID := ExtractKeyspaceID(grouppb.GetKeyspaceId())
	krgm, err := m.accessKeyspaceResourceGroupManager(keyspaceID, grouppb.Name)
	if err != nil {
		return err
	}
	return krgm.modifyResourceGroup(grouppb)
}

// DeleteResourceGroup deletes a resource group.
func (m *Manager) DeleteResourceGroup(keyspaceID uint32, name string) error {
	m.metadataSnapshotMu.RLock()
	defer m.metadataSnapshotMu.RUnlock()
	if !m.writeRole.AllowsMetadataWrite() {
		return errMetadataWriteDisabled
	}
	// "default" group can't be deleted, so there is not need to call accessKeyspaceResourceGroupManager
	krgm := m.getKeyspaceResourceGroupManager(keyspaceID)
	if krgm == nil {
		return errs.ErrKeyspaceNotExists.FastGenByArgs(keyspaceID)
	}
	return krgm.deleteResourceGroup(name)
}

// GetResourceGroup returns a copy of a resource group.
func (m *Manager) GetResourceGroup(keyspaceID uint32, name string, withStats bool) (*ResourceGroup, error) {
	krgm, err := m.accessKeyspaceResourceGroupManager(keyspaceID, name)
	if err != nil {
		return nil, err
	}
	if name != DefaultResourceGroupName {
		return krgm.getResourceGroup(name, withStats), nil
	}
	group := krgm.getServingGroup(nil, name)
	if group == nil {
		return nil, errs.ErrResourceGroupNotExists.FastGenByArgs(name)
	}
	return group.Clone(withStats), nil
}

// GetMutableResourceGroup returns a mutable resource group.
func (m *Manager) GetMutableResourceGroup(keyspaceID uint32, name string) (*ResourceGroup, error) {
	krgm, err := m.accessKeyspaceResourceGroupManager(keyspaceID, name)
	if krgm == nil {
		return nil, err
	}
	if err != nil {
		// Consumption still belongs to the live group during a storage outage.
		log.Warn("init default group failed", zap.Uint32("keyspace-id", keyspaceID), zap.Error(err))
	}
	return krgm.getMutableResourceGroup(name), nil
}

// GetResourceGroupList returns copies of resource group list.
func (m *Manager) GetResourceGroupList(keyspaceID uint32, withStats bool) ([]*ResourceGroup, error) {
	krgm, err := m.accessKeyspaceResourceGroupManager(keyspaceID, DefaultResourceGroupName)
	if err != nil {
		return nil, err
	}
	groups, ready := krgm.getResourceGroupList(withStats, true)
	if !ready {
		return nil, errs.ErrResourceGroupNotExists.FastGenByArgs(DefaultResourceGroupName)
	}
	return groups, nil
}

func (m *Manager) persistLoop(ctx context.Context) {
	defer m.wg.Done()
	ticker := time.NewTicker(persistLoopInterval)
	failpoint.Inject("fastPersist", func() {
		ticker.Reset(100 * time.Millisecond)
	})
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Info("resource group manager persist loop exits")
			return
		case <-ticker.C:
			for _, krgm := range m.getKeyspaceResourceGroupManagers() {
				krgm.persistResourceGroupRunningState()
			}
		}
	}
}

func (m *Manager) getKeyspaceResourceGroupManagers() []*keyspaceResourceGroupManager {
	m.RLock()
	defer m.RUnlock()
	krgms := make([]*keyspaceResourceGroupManager, 0, len(m.krgms))
	for _, krgm := range m.krgms {
		krgms = append(krgms, krgm)
	}
	return krgms
}

func newConsumptionItem(clientUniqueID uint64, groupName string, req *rmpb.TokenBucketRequest) (*consumptionItem, error) {
	isBackground := req.GetIsBackground()
	isTiFlash := req.GetIsTiflash()
	if isBackground && isTiFlash {
		return nil, errors.New("background and tiflash cannot be true at the same time")
	}
	return &consumptionItem{
		clientUniqueID:    clientUniqueID,
		keyspaceID:        ExtractKeyspaceID(req.GetKeyspaceId()),
		resourceGroupName: groupName,
		Consumption:       req.GetConsumptionSinceLastRequest(),
		isBackground:      isBackground,
		isTiFlash:         isTiFlash,
	}, nil
}

func (m *Manager) loadKeyspaceNameFromStorage(ctx context.Context, id uint32) (string, error) {
	if m.storage == nil {
		return "", fmt.Errorf("storage is not initialized for keyspace id %d", id)
	}
	var loadedName string
	err := m.storage.RunInTxn(ctx, func(txn kv.Txn) error {
		meta, err := m.storage.LoadKeyspaceMeta(txn, id)
		if err != nil {
			return err
		}
		loadedName = meta.GetName()
		return nil
	})
	if err != nil {
		log.Error("failed to get the keyspace name", zap.Uint32("keyspace-id", id), zap.Error(err))
		return "", err
	}
	if len(loadedName) == 0 {
		return "", errs.ErrKeyspaceNotExists.FastGenByArgs(id)
	}
	return loadedName, nil
}

func isKeyspaceNotExistsError(err error) bool {
	return errs.ErrKeyspaceNotExists.Equal(err) || errs.ErrKeyspaceNotExistsByName.Equal(err)
}

func (m *Manager) updateKeyspaceNameLookup(id uint32, name string) {
	m.Lock()
	defer m.Unlock()
	m.keyspaceNameLookup[id] = name
	m.keyspaceIDLookup[name] = id
}

func (m *Manager) getKeyspaceNameByIDWithFresh(ctx context.Context, id uint32) (string, bool, error) {
	if id == constant.NullKeyspaceID {
		return "", false, nil
	}
	// Try to get the keyspace name from the cache first.
	m.RLock()
	name, ok := m.keyspaceNameLookup[id]
	m.RUnlock()
	if ok {
		return name, false, nil
	}
	name, err := m.loadKeyspaceNameFromStorage(ctx, id)
	if err != nil {
		return "", false, err
	}
	m.updateKeyspaceNameLookup(id, name)
	return name, true, nil
}

// GetKeyspaceIDByName gets the keyspace ID by name.
func (m *Manager) GetKeyspaceIDByName(ctx context.Context, name string) (*rmpb.KeyspaceIDValue, error) {
	if len(name) == 0 {
		return &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: constant.NullKeyspaceID}}, nil
	}
	m.RLock()
	id, ok := m.keyspaceIDLookup[name]
	m.RUnlock()
	if ok {
		return &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: id}}, nil
	}
	var (
		loadedID uint32
		err      error
	)
	err = m.storage.RunInTxn(ctx, func(txn kv.Txn) error {
		ok, loadedID, err = m.storage.LoadKeyspaceID(txn, name)
		if err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		log.Error("failed to get the keyspace id", zap.String("keyspace-name", name), zap.Error(err))
		return nil, err
	}
	if !ok {
		return nil, errs.ErrKeyspaceNotExistsByName.FastGenByArgs(name)
	}
	// Update the cache.
	m.updateKeyspaceNameLookup(loadedID, name)
	return &rmpb.KeyspaceIDValue{Keyspace: &rmpb.KeyspaceIDValue_Value{Value: loadedID}}, nil
}

// resolveMetricsKeyspace runs only in the flusher. The admin lookup cache
// can be populated by a delayed read, so only a fresh, serialized metadata
// read can establish ownership. On a name collision, confirm reverse ownership
// before transferring so an unseen retired ID cannot evict its live successor.
func (m *Manager) resolveMetricsKeyspace(ctx context.Context, id uint32) (string, bool, error) {
	return m.resolveMetricsKeyspaceWithLoaded(ctx, id, "", false)
}

func (m *Manager) resolveMetricsKeyspaceWithLoaded(
	ctx context.Context,
	id uint32,
	loadedName string,
	hasLoadedName bool,
) (string, bool, error) {
	if id == constant.NullKeyspaceID {
		return "", true, nil
	}
	if name, seen := m.metricsKeyspaceNameByID[id]; seen {
		return name, m.metricsKeyspaceOwnerByName[name] == id, nil
	}
	name := loadedName
	if !hasLoadedName {
		var err error
		name, err = m.loadKeyspaceNameFromStorage(ctx, id)
		if err != nil {
			return "", false, err
		}
	}
	if prev, ok := m.metricsKeyspaceOwnerByName[name]; ok && prev != id {
		var (
			exists        bool
			authoritative uint32
		)
		checkErr := m.storage.RunInTxn(ctx, func(txn kv.Txn) error {
			var loadErr error
			exists, authoritative, loadErr = m.storage.LoadKeyspaceID(txn, name)
			return loadErr
		})
		if checkErr != nil {
			return "", false, checkErr
		}
		if !exists {
			return "", false, errs.ErrKeyspaceNotExistsByName.FastGenByArgs(name)
		}
		if authoritative != id {
			m.metricsKeyspaceNameByID[id] = name
			return name, false, nil
		}
		// Children use names. Detach every old handle before reuse.
		m.metrics.dropKeyspaceMetrics(prev)
	}
	m.metricsKeyspaceNameByID[id] = name
	m.metricsKeyspaceOwnerByName[name] = id
	if !hasLoadedName {
		m.updateKeyspaceNameLookup(id, name)
	}
	return name, true, nil
}

func isTokenAllocationMetricsEnabled(cfg *ControllerConfig) bool {
	return cfg != nil && cfg.EnableTokenAllocationMetrics
}

func (m *Manager) drainAllSlotEvents(ctx context.Context) {
	for _, krgm := range m.getKeyspaceResourceGroupManagers() {
		if ctx.Err() != nil {
			return
		}
		for _, group := range krgm.getMutableResourceGroupList() {
			if ctx.Err() != nil {
				return
			}
			group.DrainSlotEvents()
		}
	}
}

func (m *Manager) syncTokenAllocationMetrics(ctx context.Context, cfg *ControllerConfig) {
	enabled := isTokenAllocationMetricsEnabled(cfg)
	if enabled == m.metrics.allocationMetricsEnabled {
		return
	}
	if ctx.Err() != nil {
		return
	}
	m.metrics.allocationMetricsEnabled = enabled
	m.allocationMetricsEnabled.Store(enabled)
	log.Info("token allocation metrics updated", zap.Bool("enabled", enabled))
	if !enabled {
		m.metrics.dropAllocationMetrics()
		return
	}
	// Discard slot events accumulated while disabled so enabling starts clean.
	m.drainAllSlotEvents(ctx)
}

func (m *Manager) backgroundMetricsFlush(ctx context.Context, initialAllocationMetrics bool) {
	defer logutil.LogPanic()
	defer m.wg.Done()
	// Flushers of successive terms share the metrics and the RU timeline,
	// which each resets on exit, so they run one at a time, though not
	// necessarily in term order. The previous one can still be running,
	// waiting for a lock held across a storage write; it is awaited here
	// rather than in Init, so the new term is not delayed.
	m.flushMu.Lock()
	defer m.flushMu.Unlock()
	defer m.metrics.resetAll()
	if ctx.Err() != nil {
		log.Info("resource group manager background metrics flush loop exits")
		return
	}
	m.metrics.resetAll()
	m.metrics.allocationMetricsEnabled = initialAllocationMetrics
	m.allocationMetricsEnabled.Store(initialAllocationMetrics)
	cfg := m.GetControllerConfig()
	m.syncTokenAllocationMetrics(ctx, cfg)
	cleanUpTicker := time.NewTicker(metricsCleanupInterval)
	defer cleanUpTicker.Stop()
	metricsTicker := time.NewTicker(tickPerSecond)
	defer metricsTicker.Stop()
	failpoint.Inject("fastCleanupTicker", func() {
		cleanUpTicker.Reset(100 * time.Millisecond)
	})

	var (
		pushMetricsTicker  *time.Ticker
		pushMetricsTickerC <-chan time.Time
	)
	pushMetricsConfig := pushMetricsConfig{}
	pushMetricsTicker = pushMetricsConfig.syncPushMetricsTicker(
		getPushMetricsConfig(cfg),
		pushMetricsTicker,
	)
	if pushMetricsTicker != nil {
		pushMetricsTickerC = pushMetricsTicker.C
	} else {
		pushMetricsTickerC = make(<-chan time.Time)
	}
	defer func() {
		if pushMetricsTicker != nil {
			pushMetricsTicker.Stop()
		}
	}()

	// Check the term before taking each event rather than leaving it to
	// select: a later term's flusher waits for this loop, and an event can
	// wait for a keyspace lock held across a storage write. An event that
	// arrives together with the cancellation can still be handled.
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case consumptionInfo := <-m.consumptionDispatcher:
			m.handleConsumption(ctx, consumptionInfo)
		case <-cleanUpTicker.C:
			m.cleanUpMetrics()
		case <-metricsTicker.C:
			if ctx.Err() != nil {
				continue
			}
			cfg := m.GetControllerConfig()
			m.syncTokenAllocationMetrics(ctx, cfg)
			m.metrics.ruTimeline.flush(time.Now())
			// Prevent from holding the lock too long when there're many keyspaces and resource groups.
			krgms := m.getKeyspaceResourceGroupManagers()
			var triedPending map[uint32]struct{}
			if len(m.metrics.pendingConsumption) > 0 {
				triedPending = make(map[uint32]struct{}, len(krgms))
			}
			for _, krgm := range krgms {
				if ctx.Err() != nil {
					break
				}
				if triedPending != nil {
					triedPending[krgm.keyspaceID] = struct{}{}
				}
				// Conciliate the fill rates.
				krgm.conciliateFillRates()
				// Record the metrics.
				m.flushResourceGroupMetrics(ctx, krgm)
			}
			m.flushPendingMetrics(ctx, triedPending)
			newPushMetricsConfig := getPushMetricsConfig(cfg)
			if pushMetricsConfig != newPushMetricsConfig {
				pushMetricsTicker = pushMetricsConfig.syncPushMetricsTicker(
					newPushMetricsConfig,
					pushMetricsTicker,
				)
				if pushMetricsTicker != nil {
					pushMetricsTickerC = pushMetricsTicker.C
					log.Info("push metrics ticker updated", zap.Duration("interval", pushMetricsConfig.interval))
				} else {
					pushMetricsTickerC = make(<-chan time.Time)
				}
			}
		case <-pushMetricsTickerC:
			if pushMetricsConfig.address == "" {
				continue
			}
			podName := os.Getenv("HOSTNAME")
			if podName == "" {
				podName = "default"
			}
			pushCtx, cancel := context.WithTimeout(ctx, pushMetricsTimeout)
			start := time.Now()
			err := push.New(pushMetricsConfig.address, "resource_group_svc").
				Grouping("pod", podName).
				Collector(readRequestUnitCost).
				Collector(writeRequestUnitCost).
				Collector(sqlLayerRequestUnitCost).
				PushContext(pushCtx)
			cancel()
			if err != nil {
				log.Warn("push metrics to Prometheus failed", zap.Error(err))
			}
			pushRUMetricsDuration.Observe(time.Since(start).Seconds())
		}
	}
	log.Info("resource group manager background metrics flush loop exits")
}

func (m *Manager) handleConsumption(ctx context.Context, item *consumptionItem) {
	if item == nil {
		return
	}
	observeRequest := item.hasRequest && m.metrics.allocationMetricsEnabled
	if item.Consumption == nil && !observeRequest {
		return
	}
	id, group := item.keyspaceID, item.resourceGroupName
	now := time.Now()
	var (
		loadedName    string
		hasLoadedName bool
	)
	if item.Consumption != nil {
		name, fresh, err := m.getKeyspaceNameByIDWithFresh(ctx, id)
		if err != nil {
			return
		}
		loadedName, hasLoadedName = name, fresh
		item.keyspaceName = name
		if m.ruCollector != nil {
			m.ruCollector.Collect(item)
		}
		// Use the physical group selected by the RPC. Retrying default
		// initialization here would stall accounting for every keyspace.
		if krgm := m.getKeyspaceResourceGroupManager(id); krgm != nil {
			if rg := krgm.getMutableResourceGroup(group); rg != nil && item.matchesGroupGeneration(rg) {
				rg.UpdateRUConsumption(item.Consumption)
			}
		}
	}
	metricsName, owned, err := m.resolveMetricsKeyspaceWithLoaded(ctx, id, loadedName, hasLoadedName)
	if err != nil {
		if isKeyspaceNotExistsError(err) {
			m.metrics.dropPendingKeyspace(id)
		} else if item.Consumption != nil && ctx.Err() == nil {
			m.metrics.bufferPendingConsumption(item, m.GetControllerConfig(), now)
		}
		return
	}
	if !owned {
		m.metrics.dropPendingKeyspace(id)
		return
	}
	m.metrics.flushPendingKeyspace(id, metricsName)
	if item.Consumption != nil {
		item.keyspaceName = metricsName
		m.metrics.recordConsumption(item, m.GetControllerConfig(), now)
	}
	if observeRequest {
		rm := m.metrics.getRequestMetrics(id, metricsName, group)
		rm.observe(item.firstRequest)
		for _, obs := range item.moreRequests {
			rm.observe(obs)
		}
		rm.lastObserved = now
	}
}

func (m *Manager) cleanUpMetrics() {
	m.metrics.cleanupStaleMetrics(time.Now())
	// A group that never reported has no record to expire, so check whether it
	// still exists. The flusher runs this itself, so it cannot race with a flush.
	for _, key := range m.metrics.getUnrecordedGroups() {
		krgm := m.getKeyspaceResourceGroupManager(key.keyspaceID)
		if krgm == nil || krgm.getMutableResourceGroup(key.groupName) == nil {
			m.metrics.cleanupDeletedGroup(key)
		}
	}
	// Clean up the stale RU trackers.
	for _, krgm := range m.getKeyspaceResourceGroupManagers() {
		for _, group := range krgm.getMutableResourceGroupList() {
			grt := krgm.getGroupRUTracker(group.Name)
			if grt == nil {
				continue
			}
			if staleClientUniqueIDs := grt.cleanupStaleRUTrackers(); len(staleClientUniqueIDs) > 0 {
				log.Info("cleaned up stale ru trackers",
					zap.Uint32("keyspace-id", krgm.keyspaceID),
					zap.String("group-name", group.Name),
					zap.Int("stale-client-unique-ids-count", len(staleClientUniqueIDs)),
					zap.Uint64s("stale-client-unique-ids", staleClientUniqueIDs),
				)
			}
		}
	}
}

func (m *Manager) flushPendingMetrics(ctx context.Context, skip map[uint32]struct{}) {
	for _, id := range m.metrics.pendingKeyspaceIDs() {
		if ctx.Err() != nil {
			return
		}
		if _, alreadyTried := skip[id]; alreadyTried {
			continue
		}
		keyspaceName, owned, err := m.resolveMetricsKeyspace(ctx, id)
		if err != nil {
			if isKeyspaceNotExistsError(err) {
				m.metrics.dropPendingKeyspace(id)
			}
			continue
		}
		if !owned {
			m.metrics.dropPendingKeyspace(id)
			continue
		}
		m.metrics.flushPendingKeyspace(id, keyspaceName)
	}
}

func (m *Manager) flushResourceGroupMetrics(ctx context.Context, krgm *keyspaceResourceGroupManager) {
	keyspaceName, owned, err := m.resolveMetricsKeyspace(ctx, krgm.keyspaceID)
	if err != nil {
		if isKeyspaceNotExistsError(err) {
			m.metrics.dropPendingKeyspace(krgm.keyspaceID)
		}
		return
	}
	if !owned {
		m.metrics.dropPendingKeyspace(krgm.keyspaceID)
		return
	}
	m.metrics.flushPendingKeyspace(krgm.keyspaceID, keyspaceName)
	m.metrics.setOrRemoveServiceLimitMetrics(krgm.keyspaceID, keyspaceName, krgm.getServiceLimiter().getServiceLimit())

	now := time.Now()
	for _, group := range krgm.getMutableResourceGroupList() {
		groupName := group.Name
		// Record the sum of RRU and WRU every second.
		m.metrics.getMaxPerSecTracker(krgm.keyspaceID, keyspaceName, groupName).flushMetrics()
		metrics := m.metrics.getGaugeMetrics(krgm.keyspaceID, keyspaceName, groupName)
		metrics.setGroup(group)
		if m.metrics.allocationMetricsEnabled {
			metrics.setSlots(group, now)
		}
		// Record the tracked RU per second.
		if grt := krgm.getGroupRUTracker(groupName); grt != nil {
			metrics.setSampledRUPerSec(grt.getRUPerSec())
		}
	}
}
