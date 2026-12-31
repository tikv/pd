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
	// consumptionChan is used to send the consumption
	// info to the background metrics flusher.
	consumptionDispatcher chan *consumptionItem
	// cached keyspace name for each keyspace ID.
	keyspaceNameLookup map[uint32]string
	// used to get the keyspace ID by name.
	keyspaceIDLookup map[string]uint32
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
	return &Manager{
		writeRole:             writeRole,
		controllerConfig:      controllerConfig,
		krgms:                 make(map[uint32]*keyspaceResourceGroupManager),
		consumptionDispatcher: make(chan *consumptionItem, defaultConsumptionChanSize),
		keyspaceNameLookup:    make(map[uint32]string),
		keyspaceIDLookup:      make(map[string]uint32),
		metrics:               newMetrics(),
		ruCollector:           newRUCollector(),
	}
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
		fp.GetMeteringWriter().RegisterCollector(m.ruCollector)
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
	if err := m.initMetadata(); err != nil {
		return nil, err
	}
	return m, nil
}

// This is used for testing only now.
func (m *Manager) close() {
	if m.cancel != nil {
		m.cancel()
	}
	m.wg.Wait()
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
	if !m.writeRole.AllowsMetadataWrite() {
		return errMetadataWriteDisabled
	}
	// If the keyspace is not found, create a new keyspace resource group manager.
	m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, true).setServiceLimit(serviceLimit)
	return nil
}

// SetKeyspaceRUVersion sets the RU version for a specific keyspace in the controller config.
func (m *Manager) SetKeyspaceRUVersion(keyspaceID uint32, ruVersion int32) error {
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
	if m.enableMetadataWatcher {
		if err := m.initControllerConfig(); err != nil {
			return err
		}
		// This context is derived from the leader/primary context, it will be canceled
		// from the outside loop when the leader/primary step down.
		ctx, m.cancel = context.WithCancel(ctx)
		if err := m.initializeMetadataWatcher(ctx); err != nil {
			m.cancel()
			m.wg.Wait()
			return err
		}
	} else {
		if err := m.initMetadata(); err != nil {
			return err
		}
		// This context is derived from the leader/primary context, it will be canceled
		// from the outside loop when the leader/primary step down.
		ctx, m.cancel = context.WithCancel(ctx)
	}
	m.wg.Add(1)
	// Start the background metrics flusher.
	go m.backgroundMetricsFlush(ctx)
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

func (m *Manager) initControllerConfig() error {
	v, err := m.storage.LoadControllerConfig()
	if err != nil {
		log.Error("resource controller config load failed", zap.Error(err), zap.String("v", v))
		return err
	}
	if err = json.Unmarshal([]byte(v), &m.controllerConfig); err != nil {
		log.Warn("un-marshall controller config failed, fallback to default", zap.Error(err), zap.String("v", v))
	}

	// re-save the config to make sure the config has been persisted.
	if m.writeRole.AllowsMetadataWrite() {
		if err := m.storage.SaveControllerConfig(m.controllerConfig); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) initMetadata() error {
	if err := m.initControllerConfig(); err != nil {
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
	if err := m.storage.LoadResourceGroupSettings(func(keyspaceID uint32, name string, rawValue string) {
		// Since the default resource group might be loaded from the storage, we don't need to initialize it here.
		err := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, false).addResourceGroupFromRaw(name, rawValue)
		if err != nil {
			log.Error("failed to add resource group to the keyspace resource group manager",
				zap.Uint32("keyspace-id", keyspaceID), zap.String("group-name", name), zap.Error(err))
		}
	}); err != nil {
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

func (m *Manager) applyResourceGroupSettingFromRaw(keyspaceID uint32, name, rawValue string, revision int64) error {
	krgm := m.getOrCreateKeyspaceResourceGroupManager(keyspaceID, false)
	krgm.ensureReservedDefaultGroupInCache()
	return krgm.upsertResourceGroupFromRaw(name, rawValue, revision)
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

<<<<<<< HEAD
func (m *Manager) dispatchConsumption(groupName string, req *rmpb.TokenBucketRequest) error {
=======
func (m *Manager) dispatchConsumption(clientUniqueID uint64, groupName string, req *rmpb.TokenBucketRequest) error {
	item, err := newConsumptionItem(clientUniqueID, groupName, req)
	if err != nil {
		return err
	}
	m.consumptionDispatcher <- item
	return nil
}

func newConsumptionItem(clientUniqueID uint64, groupName string, req *rmpb.TokenBucketRequest) (*consumptionItem, error) {
>>>>>>> 360862d367 (server/resource_group: add allocation observability (#12016))
	isBackground := req.GetIsBackground()
	isTiFlash := req.GetIsTiflash()
	if isBackground && isTiFlash {
		return nil, errors.New("background and tiflash cannot be true at the same time")
	}
<<<<<<< HEAD
	m.consumptionDispatcher <- &consumptionItem{
=======
	return &consumptionItem{
		clientUniqueID:    clientUniqueID,
>>>>>>> 360862d367 (server/resource_group: add allocation observability (#12016))
		keyspaceID:        ExtractKeyspaceID(req.GetKeyspaceId()),
		resourceGroupName: groupName,
		Consumption:       req.GetConsumptionSinceLastRequest(),
		isBackground:      isBackground,
		isTiFlash:         isTiFlash,
	}, nil
}

func (m *Manager) getKeyspaceNameByID(ctx context.Context, id uint32) (string, error) {
	if id == constant.NullKeyspaceID {
		return "", nil
	}
	// Try to get the keyspace name from the cache first.
	m.RLock()
	name, ok := m.keyspaceNameLookup[id]
	m.RUnlock()
	if ok {
		return name, nil
	}
	var loadedName string
	// If the keyspace name is not in the cache, try to get it from the storage.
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
		return "", fmt.Errorf("got an empty keyspace name by id %d", id)
	}
	// Update the cache.
	m.updateKeyspaceNameLookup(id, loadedName)
	return loadedName, nil
}

func (m *Manager) updateKeyspaceNameLookup(id uint32, name string) {
	m.Lock()
	defer m.Unlock()
	m.keyspaceNameLookup[id] = name
	m.keyspaceIDLookup[name] = id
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

func (m *Manager) backgroundMetricsFlush(ctx context.Context) {
	defer logutil.LogPanic()
	defer m.wg.Done()
<<<<<<< HEAD
=======
	// Flushers of successive terms share the metrics and the RU timeline,
	// which each resets on exit, so they run one at a time, though not
	// necessarily in term order. The previous one can still be running,
	// waiting for a lock held across a storage write; it is awaited here
	// rather than in Init, so the new term is not delayed.
	m.flushMu.Lock()
	defer m.flushMu.Unlock()
	// Metric state belongs to one leadership term.
	m.metrics.resetAll()
	defer m.metrics.resetAll()
	if ctx.Err() != nil {
		return
	}
	// Inherit the initial switch state without draining slot events, so events
	// recorded before the first tick of this term are preserved.
	initialConfig := m.GetControllerConfig()
	m.metrics.allocationEnabled.Store(ctx.Err() == nil && initialConfig != nil && initialConfig.EnableTokenAllocationMetrics)
>>>>>>> 360862d367 (server/resource_group: add allocation observability (#12016))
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
		getPushMetricsConfig(initialConfig),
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

	for {
		select {
		case <-ctx.Done():
<<<<<<< HEAD
			log.Info("resource group manager background metrics flush loop exits")
			return
		case consumptionInfo := <-m.consumptionDispatcher:
			if consumptionInfo == nil || consumptionInfo.Consumption == nil {
				continue
			}
			keyspaceID := consumptionInfo.keyspaceID
			keyspaceName, err := m.getKeyspaceNameByID(ctx, keyspaceID)
			if err != nil {
				continue
			}
			consumptionInfo.keyspaceName = keyspaceName
			m.ruCollector.Collect(consumptionInfo)
			m.metrics.recordConsumption(consumptionInfo, m.GetControllerConfig(), time.Now())
			// The token path already resolved the physical group. Retrying default
			// initialization here would stall accounting for every keyspace.
			if krgm := m.getKeyspaceResourceGroupManager(keyspaceID); krgm != nil {
				if rg := krgm.getMutableResourceGroup(consumptionInfo.resourceGroupName); rg != nil {
					rg.UpdateRUConsumption(consumptionInfo.Consumption)
				}
			}
=======
		case item := <-m.consumptionDispatcher:
			m.handleConsumption(ctx, item)
>>>>>>> 360862d367 (server/resource_group: add allocation observability (#12016))
		case <-cleanUpTicker.C:
			// Clean up the metrics that have not been updated for a long time.
			for r, lastTime := range m.metrics.consumptionRecordMap {
				if time.Since(lastTime) <= metricsCleanupTimeout {
					continue
				}
				keyspaceName, err := m.getKeyspaceNameByID(ctx, r.keyspaceID)
				if err != nil {
					continue
				}
				m.metrics.cleanupAllMetrics(r, keyspaceName)
				m.ruCollector.remove(keyspaceName)
			}
			// Clean up the stale RU trackers.
			for _, krgm := range m.getKeyspaceResourceGroupManagers() {
				groups, _ := krgm.getResourceGroupList(false, true)
				for _, group := range groups {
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
		case <-metricsTicker.C:
<<<<<<< HEAD
=======
			if ctx.Err() != nil {
				continue
			}
			now := time.Now()
			m.metrics.ruTimeline.flush(now)
			m.syncAllocationMetrics(ctx, m.tokenAllocationMetricsEnabled())
>>>>>>> 360862d367 (server/resource_group: add allocation observability (#12016))
			// Prevent from holding the lock too long when there're many keyspaces and resource groups.
			for _, krgm := range m.getKeyspaceResourceGroupManagers() {
				// Conciliate the fill rates.
				krgm.conciliateFillRates()
				// Record the metrics.
				keyspaceName, err := m.getKeyspaceNameByID(ctx, krgm.keyspaceID)
				if err != nil {
					continue
				}
				setOrRemoveServiceLimitMetrics(keyspaceName, krgm.getServiceLimiter().getServiceLimit())

				groups, _ := krgm.getResourceGroupList(true, true)
				for _, group := range groups {
					groupName := group.Name
					// Record the sum of RRU and WRU every second.
					m.metrics.getMaxPerSecTracker(krgm.keyspaceID, keyspaceName, groupName).flushMetrics()
					metrics := m.metrics.getGaugeMetrics(krgm.keyspaceID, keyspaceName, groupName)
					metrics.setGroup(group, keyspaceName)
					// Record the tracked RU per second.
					if grt := krgm.getGroupRUTracker(groupName); grt != nil {
						metrics.setSampledRUPerSec(grt.getRUPerSec())
					}
				}
				m.flushSlotMetrics(ctx, krgm, keyspaceName, now)
			}
			m.expireAllocationMetrics(ctx, now)
			newPushMetricsConfig := getPushMetricsConfig(m.GetControllerConfig())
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
<<<<<<< HEAD
=======
	log.Info("resource group manager background metrics flush loop exits")
}

func (m *Manager) tokenAllocationMetricsEnabled() bool {
	m.RLock()
	defer m.RUnlock()
	return m.controllerConfig != nil && m.controllerConfig.EnableTokenAllocationMetrics
}

// syncAllocationMetrics applies a change of EnableTokenAllocationMetrics.
// Only the flusher calls it, so token requests follow the change within a tick.
// On false->true, slot events for each group start counting once its old events
// are drained, while request observations start once allocationEnabled is stored.
func (m *Manager) syncAllocationMetrics(ctx context.Context, enabled bool) {
	if ctx.Err() != nil || enabled == m.metrics.allocationEnabled.Load() {
		return
	}
	if !enabled {
		m.metrics.resetAllocationMetrics()
		return
	}
	// Discard events from the disabled interval, leaving them to the next
	// term's flusher once this term is canceled.
	for _, krgm := range m.getKeyspaceResourceGroupManagers() {
		if ctx.Err() != nil {
			return
		}
		for _, group := range krgm.getMutableResourceGroupList() {
			if ctx.Err() != nil {
				return
			}
			group.drainSlotEvents()
		}
	}
	if ctx.Err() != nil {
		return
	}
	m.metrics.allocationEnabled.Store(true)
}

func (m *Manager) handleConsumption(ctx context.Context, item *consumptionItem) {
	if item == nil {
		return
	}
	observe := item.requests != nil && m.metrics.allocationEnabled.Load()
	if item.Consumption == nil && !observe {
		return
	}
	name, err := m.getKeyspaceNameByID(ctx, item.keyspaceID)
	if err != nil {
		return
	}
	now := time.Now()
	if item.Consumption != nil {
		item.keyspaceName = name
		if m.ruCollector != nil {
			m.ruCollector.Collect(item)
		}
		m.metrics.recordConsumption(item, m.GetControllerConfig(), now)
		// The token path already resolved the physical group. Do not retry
		// default initialization here and stall accounting for every keyspace.
		if krgm := m.getKeyspaceResourceGroupManager(item.keyspaceID); krgm != nil {
			if rg := krgm.getMutableResourceGroup(item.resourceGroupName); rg != nil {
				rg.UpdateRUConsumption(item.Consumption)
			}
		}
	}
	if observe {
		m.metrics.observeRequest(item.keyspaceID, name, item.resourceGroupName, item.requests.first, now)
		for _, obs := range item.requests.more {
			m.metrics.observeRequest(item.keyspaceID, name, item.resourceGroupName, obs, now)
		}
	}
}

// flushSlotMetrics publishes the slots of one keyspace. It reads the live
// groups rather than cloned copies because slot event counters are drained in place.
func (m *Manager) flushSlotMetrics(ctx context.Context, krgm *keyspaceResourceGroupManager, keyspaceName string, now time.Time) {
	if !m.metrics.allocationEnabled.Load() {
		return
	}
	for _, group := range krgm.getMutableResourceGroupList() {
		if ctx.Err() != nil {
			return
		}
		m.metrics.setSlots(krgm.keyspaceID, keyspaceName, group, now)
	}
	if ctx.Err() == nil {
		if m.metrics.slotsFlushed == nil {
			m.metrics.slotsFlushed = make(map[uint32]struct{})
		}
		m.metrics.slotsFlushed[krgm.keyspaceID] = struct{}{}
	}
}

// expireAllocationMetrics runs right after flushSlotMetrics in the same tick.
// A failed name lookup or canceled tick skips a live keyspace, so slot series
// are removed only after a complete pass of that keyspace or once the group is gone.
func (m *Manager) expireAllocationMetrics(ctx context.Context, now time.Time) {
	defer clear(m.metrics.slotsFlushed)
	if !m.metrics.allocationEnabled.Load() || ctx.Err() != nil {
		return
	}
	for key, a := range m.metrics.allocationMetricsMap {
		if a.activeSlots != nil {
			if a.lastSlotScan.Equal(now) {
				if now.Sub(a.lastSlotActivity) > metricsCleanupTimeout {
					a.dropSlots(key)
				}
			} else if _, flushed := m.metrics.slotsFlushed[a.slotKeyspaceID]; flushed || !m.hasResourceGroup(a.slotKeyspaceID, key.groupName) {
				a.dropSlots(key)
			}
		}
		if a.granted != nil {
			if now.Sub(a.lastObserved) > metricsCleanupTimeout || !m.hasResourceGroup(a.requestKeyspaceID, key.groupName) {
				a.dropRequests(key)
			}
		}
		if a.granted == nil && a.activeSlots == nil {
			delete(m.metrics.allocationMetricsMap, key)
		}
	}
}

func (m *Manager) hasResourceGroup(keyspaceID uint32, name string) bool {
	krgm := m.getKeyspaceResourceGroupManager(keyspaceID)
	return krgm != nil && krgm.getMutableResourceGroup(name) != nil
}

func (m *Manager) cleanUpMetrics(ctx context.Context) {
	// Clean up the metrics that have not been updated for a long time.
	groupRecordCount := make(map[trackerKey]int, len(m.metrics.consumptionRecordMap))
	for r := range m.metrics.consumptionRecordMap {
		groupRecordCount[trackerKey{r.keyspaceID, r.groupName}]++
	}
	var groupRefs map[groupMetricsKey]int
	for r, lastTime := range m.metrics.consumptionRecordMap {
		if time.Since(lastTime) <= metricsCleanupTimeout {
			continue
		}
		keyspaceName, err := m.getKeyspaceNameByID(ctx, r.keyspaceID)
		if err != nil {
			continue
		}
		if groupRefs == nil {
			// Count registered labels before discarding any cache entries.
			groupRefs = m.metrics.groupMetricsReferences()
		}
		groupKey := trackerKey{r.keyspaceID, r.groupName}
		groupRecordCount[groupKey]--
		m.metrics.cleanupStaleRecord(r, groupRecordCount[groupKey] == 0, groupRefs)
		if m.ruCollector != nil {
			m.ruCollector.remove(keyspaceName)
		}
	}
	// Clean up the stale RU trackers.
	for _, krgm := range m.getKeyspaceResourceGroupManagers() {
		groups, _ := krgm.getResourceGroupList(false, true)
		for _, group := range groups {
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
>>>>>>> 360862d367 (server/resource_group: add allocation observability (#12016))
}
