// Copyright 2023 TiKV Project Authors.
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

package config

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coreos/go-semver/semver"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/core/storelimit"
	"github.com/tikv/pd/pkg/errs"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/operator"
	"github.com/tikv/pd/pkg/schedule/schedulers"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// Watcher is used to watch the PD for any configuration changes.
type Watcher struct {
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc

	// schedulerConfigPathPrefix is the path prefix of the scheduler configuration in etcd:
	//  - Key: /pd/{cluster_id}/scheduler_config/{scheduler_name}
	//  - Value: configuration JSON.
	schedulerConfigPathPrefix string

	ttlConfigPrefix string

	etcdClient             *clientv3.Client
	configWatcher          *etcdutil.LoopWatcher
	ttlConfigWatcher       *etcdutil.LoopWatcher
	schedulerConfigWatcher *etcdutil.LoopWatcher

	basicCluster *core.BasicCluster

	// Some data, like the global schedule config, should be loaded into `PersistConfig`.
	*PersistConfig
	// Some data, like the scheduler configs, should be loaded into the storage
	// to make sure the coordinator could access them correctly.
	// It is a memory storage.
	storage              storage.Storage
	schedulersController atomic.Pointer[schedulerConfigSync]
}

type schedulerConfigSync struct {
	*schedulers.Controller
	put func(string, []byte, int64) error
}

type persistedConfig struct {
	ClusterVersion semver.Version       `json:"cluster-version"`
	Schedule       sc.ScheduleConfig    `json:"schedule"`
	Replication    sc.ReplicationConfig `json:"replication"`
	Store          sc.StoreConfig       `json:"store"`
	PDServer       struct {
		KeyType string `json:"key-type"`
	} `json:"pd-server"`
}

// UnmarshalJSON consumes persisted schedule-field presence while decoding, so
// decoder metadata never leaks into the runtime ScheduleConfig.
func (c *persistedConfig) UnmarshalJSON(data []byte) error {
	type plainPersistedConfig persistedConfig
	if err := json.Unmarshal(data, (*plainPersistedConfig)(c)); err != nil {
		return err
	}
	var fields struct {
		Schedule json.RawMessage `json:"schedule"`
	}
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if len(fields.Schedule) == 0 {
		return nil
	}
	return c.Schedule.MigrateDeprecatedFlagsFromJSON(fields.Schedule)
}

// NewWatcher creates a new watcher to watch the config meta change from PD.
func NewWatcher(
	ctx context.Context,
	etcdClient *clientv3.Client,
	persistConfig *PersistConfig,
	basicCluster *core.BasicCluster,
	storage storage.Storage,
) (*Watcher, error) {
	ctx, cancel := context.WithCancel(ctx)
	cw := &Watcher{
		ctx:                       ctx,
		cancel:                    cancel,
		ttlConfigPrefix:           sc.TTLConfigPrefix,
		schedulerConfigPathPrefix: keypath.SchedulerConfigPathPrefix(),
		etcdClient:                etcdClient,
		PersistConfig:             persistConfig,
		basicCluster:              basicCluster,
		storage:                   storage,
	}
	err := cw.initializeConfigWatcher()
	if err != nil {
		cw.Close()
		return nil, err
	}
	err = cw.initializeTTLConfigWatcher()
	if err != nil {
		cw.Close()
		return nil, err
	}
	err = cw.initializeSchedulerConfigWatcher()
	if err != nil {
		cw.Close()
		return nil, err
	}
	return cw, nil
}

// SetSchedulersController sets the schedulers controller.
func (cw *Watcher) SetSchedulersController(sc *schedulers.Controller, put func(string, []byte, int64) error) {
	cw.schedulersController.Store(&schedulerConfigSync{sc, put})
}

func (cw *Watcher) initializeConfigWatcher() error {
	putFn := func(kv *mvccpb.KeyValue) error {
		cfg := &persistedConfig{
			Schedule: sc.ScheduleConfig{DefaultStoreLimit: sc.DefaultStoreLimitConfig()},
		}
		if err := json.Unmarshal(kv.Value, cfg); err != nil {
			log.Warn("failed to unmarshal scheduling config entry",
				zap.String("event-kv-key", string(kv.Key)), zap.Error(err))
			return err
		}
		log.Info("update scheduling config", zap.Reflect("new", cfg))
		AdjustScheduleCfg(&cfg.Schedule)
		cw.pdRawKeyType.Store(strings.TrimSpace(cfg.PDServer.KeyType) == constant.Raw.String())
		cw.SetClusterVersion(&cfg.ClusterVersion)
		cw.SetScheduleConfig(&cfg.Schedule)
		cw.SetReplicationConfig(&cfg.Replication)
		cw.SetStoreConfig(&cfg.Store)
		cw.refreshStoreRateLimits(&cfg.Schedule)
		return nil
	}
	deleteFn := func(*mvccpb.KeyValue) error {
		return nil
	}
	cw.configWatcher = etcdutil.NewLoopWatcher(
		cw.ctx, &cw.wg,
		cw.etcdClient,
		"scheduling-config-watcher",
		// Watch configuration JSON
		keypath.ConfigPath(),
		func([]*clientv3.Event) error { return nil },
		putFn, deleteFn,
		func([]*clientv3.Event) error { return nil },
		false, /* withPrefix */
	)
	cw.configWatcher.SetReloadOnCompaction()
	cw.configWatcher.StartWatchLoop()
	return cw.configWatcher.WaitLoad()
}

func (cw *Watcher) refreshStoreRateLimits(cfg *sc.ScheduleConfig) {
	for _, store := range cw.basicCluster.GetStores() {
		limit, ok := store.GetStoreLimit().(*storelimit.StoreRateLimit)
		if !ok {
			continue
		}
		// Read without recreating missing entries, including tombstoned stores.
		storeLimit, ok := cfg.StoreLimit[store.GetID()]
		if !ok {
			storeLimit = cfg.GetDefaultStoreLimit()
		}
		limit.Reset(storeLimit.AddPeer/operator.StoreBalanceBaseTime, storelimit.AddPeer)
		limit.Reset(storeLimit.RemovePeer/operator.StoreBalanceBaseTime, storelimit.RemovePeer)
		limit.Reset(storeLimit.TransferLeaderIn/operator.StoreBalanceBaseTime, storelimit.TransferLeaderIn)
	}
}

func (cw *Watcher) initializeTTLConfigWatcher() error {
	putFn := func(kv *mvccpb.KeyValue) error {
		key := strings.TrimPrefix(string(kv.Key), sc.TTLConfigPrefix+"/")
		value := string(kv.Value)
		leaseID := kv.Lease
		resp, err := cw.etcdClient.TimeToLive(cw.ctx, clientv3.LeaseID(leaseID))
		if err != nil {
			return err
		}
		log.Info("update scheduling ttl config", zap.String("key", key), zap.String("value", value))
		cw.ttl.PutWithTTL(key, value, time.Duration(resp.TTL)*time.Second)
		return nil
	}
	deleteFn := func(kv *mvccpb.KeyValue) error {
		key := strings.TrimPrefix(string(kv.Key), sc.TTLConfigPrefix+"/")
		cw.ttl.PutWithTTL(key, nil, 0)
		return nil
	}
	cw.ttlConfigWatcher = etcdutil.NewLoopWatcher(
		cw.ctx, &cw.wg,
		cw.etcdClient,
		"scheduling-ttl-config-watcher", cw.ttlConfigPrefix,
		func([]*clientv3.Event) error { return nil },
		putFn, deleteFn,
		func([]*clientv3.Event) error { return nil },
		true, /* withPrefix */
	)
	cw.ttlConfigWatcher.SetReconcileDeletedKeys()
	cw.ttlConfigWatcher.StartWatchLoop()
	return cw.ttlConfigWatcher.WaitLoad()
}

// MergeSchedulerEvictions takes scheduler parameters from incoming and runtime eviction fields from live.
func MergeSchedulerEvictions(name string, incoming, live []byte) ([]byte, error) {
	var fields []string
	switch types.CheckerSchedulerType(name) {
	case types.EvictSlowStoreScheduler:
		fields = []string{"evict-stores", "evict-group-stores", "paused-network-slow-stores", "evicted-network-slow-stores"}
	case types.EvictSlowTrendScheduler:
		fields = []string{"evict-by-trend-stores"}
	case types.EvictStoppingStoreScheduler:
		fields = []string{"evicted-stores"}
	default:
		return incoming, nil
	}
	params, evictions := make(map[string]json.RawMessage), make(map[string]json.RawMessage)
	if err := json.Unmarshal(incoming, &params); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(live, &evictions); err != nil {
		return nil, err
	}
	if params == nil {
		params = make(map[string]json.RawMessage)
	}
	changed := false
	for _, field := range fields {
		if !bytes.Equal(bytes.TrimSpace(params[field]), evictions[field]) {
			params[field] = evictions[field]
			changed = true
		}
	}
	if !changed {
		return incoming, nil
	}
	return json.Marshal(params)
}

func (cw *Watcher) initializeSchedulerConfigWatcher() error {
	putFn := func(kv *mvccpb.KeyValue) error {
		key := string(kv.Key)
		name := strings.TrimPrefix(key, cw.schedulerConfigPathPrefix)
		log.Info("update scheduler config", zap.String("name", name),
			zap.String("value", string(kv.Value)))
		sc := cw.schedulersController.Load()
		if sc == nil {
			return cw.storage.SaveSchedulerConfig(name, kv.Value)
		}
		err := sc.ApplySchedulerConfig(name, func(live []byte) error {
			if live == nil {
				return cw.storage.SaveSchedulerConfig(name, kv.Value)
			}
			merged, err := MergeSchedulerEvictions(name, kv.Value, live)
			if err != nil {
				return err
			}
			if !bytes.Equal(merged, kv.Value) {
				if err := sc.put(name, merged, kv.ModRevision); err != nil {
					if errors.Is(err, errs.ErrEtcdTxnConflict) {
						return err
					}
					log.Warn("failed to reconcile scheduler config in etcd", zap.String("name", name), errs.ZapError(err))
				}
			}
			return cw.storage.SaveSchedulerConfig(name, merged)
		})
		if errors.Is(err, errs.ErrEtcdTxnConflict) {
			return nil // A newer watch event superseded this revision.
		}
		return err
	}
	deleteFn := func(kv *mvccpb.KeyValue) error {
		key := string(kv.Key)
		log.Info("remove scheduler config", zap.String("key", key))
		return cw.storage.RemoveSchedulerConfig(
			strings.TrimPrefix(key, cw.schedulerConfigPathPrefix),
		)
	}
	cw.schedulerConfigWatcher = etcdutil.NewLoopWatcher(
		cw.ctx, &cw.wg,
		cw.etcdClient,
		"scheduling-scheduler-config-watcher",
		// To keep the consistency with the previous code, we should trim the suffix `/`.
		strings.TrimSuffix(cw.schedulerConfigPathPrefix, "/"),
		func([]*clientv3.Event) error { return nil },
		putFn, deleteFn,
		func([]*clientv3.Event) error { return nil },
		true, /* withPrefix */
	)
	cw.schedulerConfigWatcher.SetReconcileDeletedKeys()
	cw.schedulerConfigWatcher.StartWatchLoop()
	return cw.schedulerConfigWatcher.WaitLoad()
}

// Close closes the watcher.
func (cw *Watcher) Close() {
	cw.cancel()
	cw.wg.Wait()
}
