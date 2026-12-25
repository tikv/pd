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
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coreos/go-semver/semver"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core/constant"
	"github.com/tikv/pd/pkg/errs"
	sc "github.com/tikv/pd/pkg/schedule/config"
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

	// Track the declaration revision and the lifetime of its independent key.
	evictLeaderMu        sync.Mutex
	configRevision       int64
	evictLeaderRemovedAt int64
	evictLeaderCreatedAt int64

	// Some data, like the global schedule config, should be loaded into `PersistConfig`.
	*PersistConfig
	// Some data, like the scheduler configs, should be loaded into the storage
	// to make sure the coordinator could access them correctly.
	// It is a memory storage.
	storage storage.Storage
	// schedulersController is used to trigger the scheduler's config reloading.
	// Store as `*schedulers.Controller`.
	schedulersController atomic.Value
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
func (cw *Watcher) SetSchedulersController(sc *schedulers.Controller) {
	cw.schedulersController.Store(sc)
}

func (cw *Watcher) getSchedulersController() *schedulers.Controller {
	sc := cw.schedulersController.Load()
	if sc == nil {
		return nil
	}
	return sc.(*schedulers.Controller)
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
		cw.installSchedule(&cfg.Schedule, kv.ModRevision)
		cw.SetReplicationConfig(&cfg.Replication)
		cw.SetStoreConfig(&cfg.Store)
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

func (cw *Watcher) installSchedule(cfg *sc.ScheduleConfig, revision int64) {
	cw.evictLeaderMu.Lock()
	defer cw.evictLeaderMu.Unlock()
	isEvictLeader := func(s sc.SchedulerConfig) bool {
		return s.Type == types.SchedulerTypeCompatibleMap[types.EvictLeaderScheduler]
	}
	// A list-only removal via /config/schedule can leave the independent
	// key behind. Disabling a scheduler, however, preserves its config.
	if slices.ContainsFunc(cw.GetScheduleConfig().Schedulers, isEvictLeader) &&
		!slices.ContainsFunc(cfg.Schedulers, isEvictLeader) {
		cw.evictLeaderRemovedAt = revision
	}
	cw.configRevision = revision
	cw.SetScheduleConfig(cfg)
}

// ReconcileEvictLeaderConfig reads the independent key only if PD still has
// the watched declaration. It reports whether the snapshot is current and
// whether the previous instance was replaced, even across watch compaction.
func (cw *Watcher) ReconcileEvictLeaderConfig(ctx context.Context, cfg *sc.ScheduleConfig) (current, replaced bool, err error) {
	cw.evictLeaderMu.Lock()
	revision := cw.configRevision
	cw.evictLeaderMu.Unlock()

	name := types.EvictLeaderScheduler.String()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	resp, err := cw.etcdClient.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(keypath.ConfigPath()), "=", revision)).
		Then(clientv3.OpGet(keypath.SchedulerConfigPath(name))).Commit()
	if err != nil || !resp.Succeeded {
		return false, false, err
	}
	cw.evictLeaderMu.Lock()
	defer cw.evictLeaderMu.Unlock()
	if cw.GetScheduleConfig() != cfg || cw.configRevision != revision {
		return false, false, nil
	}
	var createdAt int64
	kvs := resp.Responses[0].GetResponseRange().Kvs
	if len(kvs) == 0 || kvs[0].ModRevision <= cw.evictLeaderRemovedAt {
		// Legacy declarations use the creation args, even if startup saved
		// an independent config in memory.
		err = cw.storage.RemoveSchedulerConfig(name)
	} else {
		createdAt = kvs[0].CreateRevision
		err = cw.storage.SaveSchedulerConfig(name, kvs[0].Value)
	}
	if err != nil {
		return false, false, err
	}
	replaced = cw.evictLeaderCreatedAt != 0 && cw.evictLeaderCreatedAt != createdAt
	cw.evictLeaderCreatedAt = createdAt
	return true, replaced, nil
}

// During startup the coordinator needs the cached config. Once the controller
// is attached, only the reconciliation loop writes the cache so a later put
// cannot change the snapshot between validation and registration.
func (cw *Watcher) watchEvictLeader(kv *mvccpb.KeyValue) error {
	cw.evictLeaderMu.Lock()
	defer cw.evictLeaderMu.Unlock()
	if cw.getSchedulersController() != nil {
		cw.tryNotifySchedulersUpdating()
		return nil
	}
	name := types.EvictLeaderScheduler.String()
	if kv == nil {
		cw.evictLeaderCreatedAt = 0
		return cw.storage.RemoveSchedulerConfig(name)
	}
	cw.evictLeaderCreatedAt = kv.CreateRevision
	return cw.storage.SaveSchedulerConfig(name, kv.Value)
}

func (cw *Watcher) initializeSchedulerConfigWatcher() error {
	putFn := func(kv *mvccpb.KeyValue) error {
		key := string(kv.Key)
		name := strings.TrimPrefix(key, cw.schedulerConfigPathPrefix)
		log.Info("update scheduler config", zap.String("name", name),
			zap.String("value", string(kv.Value)))
		if name == types.EvictLeaderScheduler.String() {
			return cw.watchEvictLeader(kv)
		}
		err := cw.storage.SaveSchedulerConfig(name, kv.Value)
		if err != nil {
			log.Warn("failed to save scheduler config",
				zap.String("event-kv-key", key),
				zap.String("trimmed-key", name),
				zap.Error(err))
			return err
		}
		// Ensure the scheduler config could be updated as soon as possible.
		if sc := cw.getSchedulersController(); sc != nil {
			err1 := sc.ReloadSchedulerConfig(name)
			if errors.Is(err1, errs.ErrSchedulerNotFound) {
				// Mostly it is caused by the coordinator doesn't start running.
				// But to prevent the scheduler is truly not found, we still add a debug log here.
				log.Debug("failed to reload scheduler config, scheduler not found",
					zap.String("scheduler-name", name),
					zap.Error(err1))
				return nil
			}
			return err1
		}
		return nil
	}
	deleteFn := func(kv *mvccpb.KeyValue) error {
		key := string(kv.Key)
		log.Info("remove scheduler config", zap.String("key", key))
		name := strings.TrimPrefix(key, cw.schedulerConfigPathPrefix)
		if name == types.EvictLeaderScheduler.String() {
			return cw.watchEvictLeader(nil)
		}
		return cw.storage.RemoveSchedulerConfig(name)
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
