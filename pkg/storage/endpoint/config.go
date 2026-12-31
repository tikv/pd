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

package endpoint

import (
	"context"
	"encoding/json"
	"strings"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/errors"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// SchedulerConfigRevision describes the key after a successful config transaction.
type SchedulerConfigRevision struct {
	CreateRevision int64
	ModRevision    int64
}

// ConfigStorage defines the storage operations on the config.
type ConfigStorage interface {
	// Persisted config will be stored in the storage.
	LoadConfig(cfg any) (bool, error)
	SaveConfig(cfg any) error
	// Each scheduler has its own customized config, so we need to store them separately.
	LoadAllSchedulerConfigs() ([]string, []string, error)
	LoadSchedulerConfig(schedulerName string) (string, error)
	SaveSchedulerConfig(schedulerName string, data []byte) error
	UpdateSchedulerConfig(ctx context.Context, name string, update func(string, int64) ([]byte, error)) (SchedulerConfigRevision, error)
	RemoveSchedulerConfig(schedulerName string) error
}

var _ ConfigStorage = (*StorageEndpoint)(nil)

// LoadConfig loads config from keypath.Config then unmarshal it to cfg.
func (se *StorageEndpoint) LoadConfig(cfg any) (bool, error) {
	value, err := se.Load(keypath.ConfigPath())
	if err != nil || value == "" {
		return false, err
	}
	err = json.Unmarshal([]byte(value), cfg)
	if err != nil {
		return false, errs.ErrJSONUnmarshal.Wrap(err).GenWithStackByCause()
	}
	return true, nil
}

// LoadConfigWithRevision loads config and its modification revision in one linearizable read.
// A zero revision means the config key is absent; an existing empty or invalid value is an error.
func (se *StorageEndpoint) LoadConfigWithRevision(ctx context.Context, cfg any) (int64, error) {
	value, revision, err := se.loadValueWithRevision(ctx, keypath.ConfigPath())
	if err != nil || revision == 0 {
		return 0, err
	}
	if err := json.Unmarshal([]byte(value), cfg); err != nil {
		return 0, errs.ErrJSONUnmarshal.Wrap(err).GenWithStackByCause()
	}
	return revision, nil
}

// SaveConfig stores marshallable cfg to the keypath.Config.
func (se *StorageEndpoint) SaveConfig(cfg any) error {
	return se.saveJSON(keypath.ConfigPath(), cfg)
}

// LoadAllSchedulerConfigs loads all schedulers' config.
func (se *StorageEndpoint) LoadAllSchedulerConfigs() (keys, values []string, err error) {
	prefix := keypath.SchedulerConfigPathPrefix()
	keys, values, err = se.LoadRange(prefix, clientv3.GetPrefixRangeEnd(prefix), MinKVRangeLimit)
	for i, key := range keys {
		keys[i] = strings.TrimPrefix(key, prefix)
	}
	return keys, values, err
}

// LoadSchedulerConfig loads the config of the given scheduler.
func (se *StorageEndpoint) LoadSchedulerConfig(schedulerName string) (string, error) {
	return se.Load(keypath.SchedulerConfigPath(schedulerName))
}

// SaveSchedulerConfig saves the config of the given scheduler.
func (se *StorageEndpoint) SaveSchedulerConfig(schedulerName string, data []byte) error {
	return se.Save(keypath.SchedulerConfigPath(schedulerName), string(data))
}

// UpdateSchedulerConfig passes the stored value and its creation revision to update.
// A zero creation revision passed to update means the key is absent. On success
// it returns the creation and modification revisions of the resulting key.
func (se *StorageEndpoint) UpdateSchedulerConfig(ctx context.Context, name string, update func(string, int64) ([]byte, error)) (SchedulerConfigRevision, error) {
	return se.UpdateSchedulerConfigWithConditions(ctx, name, update)
}

// UpdateSchedulerConfigWithConditions also guards the write with the supplied etcd comparisons.
func (se *StorageEndpoint) UpdateSchedulerConfigWithConditions(
	ctx context.Context, name string, update func(string, int64) ([]byte, error), conditions ...clientv3.Cmp,
) (SchedulerConfigRevision, error) {
	key := keypath.SchedulerConfigPath(name)
	var result SchedulerConfigRevision
	var written bool
	apply := func(txn kv.Txn) error {
		current, modRevision, createRevision, err := kv.LoadWithRevisions(txn, key)
		if err != nil {
			return err
		}
		result = SchedulerConfigRevision{CreateRevision: createRevision, ModRevision: modRevision}
		data, err := update(current, createRevision)
		if err != nil || data == nil || string(data) == current {
			return err
		}
		written = true
		return txn.Save(key, string(data))
	}
	var revision int64
	var err error
	if len(conditions) > 0 {
		runner, ok := se.Base.(interface {
			RunInTxnWithConditionsAndRevision(context.Context, []clientv3.Cmp, func(kv.Txn) error) (int64, error)
		})
		if !ok {
			return SchedulerConfigRevision{}, errors.New("storage backend does not support conditional revision transactions")
		}
		revision, err = runner.RunInTxnWithConditionsAndRevision(ctx, conditions, apply)
	} else {
		revision, err = se.RunInTxnWithRevision(ctx, apply)
	}
	if err != nil {
		return SchedulerConfigRevision{}, err
	}
	if written {
		result.ModRevision = revision
		if result.CreateRevision == 0 {
			result.CreateRevision = revision
		}
	}
	return result, nil
}

// RemoveSchedulerConfig removes the config of the given scheduler.
func (se *StorageEndpoint) RemoveSchedulerConfig(schedulerName string) error {
	return se.Remove(keypath.SchedulerConfigPath(schedulerName))
}
