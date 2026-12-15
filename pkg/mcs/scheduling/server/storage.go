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

package server

import (
	"context"
	"encoding/json"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mcs/scheduling/server/config"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

type schedulingStorage struct {
	*endpoint.StorageEndpoint
	ctx        context.Context
	leadership *election.Leadership
}

// SaveSchedulerConfig persists automatic eviction state under the scheduling primary's leadership.
func (s *schedulingStorage) SaveSchedulerConfig(name string, data []byte) error {
	switch types.CheckerSchedulerType(name) {
	case types.EvictSlowStoreScheduler, types.EvictSlowTrendScheduler, types.EvictStoppingStoreScheduler:
	default:
		return s.StorageEndpoint.SaveSchedulerConfig(name, data)
	}
	if existing, err := s.LoadSchedulerConfig(name); err == nil && existing == string(data) {
		return nil
	}
	resp, err := etcdutil.EtcdKVGetWithContext(s.ctx, s.leadership.GetClient(), keypath.SchedulerConfigPath(name))
	if err != nil {
		return err
	}
	if len(resp.Kvs) == 0 {
		if name == types.EvictSlowTrendScheduler.String() {
			var cfg struct {
				Stores []uint64 `json:"evict-by-trend-stores"`
			}
			if err = json.Unmarshal(data, &cfg); err == nil && len(cfg.Stores) > 0 {
				err = s.putSchedulerConfig(name, data, 0)
			}
			if err != nil {
				return err
			}
		}
		return s.StorageEndpoint.SaveSchedulerConfig(name, data)
	}
	current := resp.Kvs[0]
	// A PD parameter update may have committed before its watch event arrives.
	data, err = config.MergeSchedulerEvictions(name, current.Value, data)
	if err != nil {
		return err
	}
	if string(data) != string(current.Value) {
		if err := s.putSchedulerConfig(name, data, current.ModRevision); err != nil {
			return err
		}
	}
	return s.StorageEndpoint.SaveSchedulerConfig(name, data)
}

func (s *schedulingStorage) putSchedulerConfig(name string, data []byte, revision int64) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	key := keypath.SchedulerConfigPath(name)
	resp, err := s.leadership.LeaderTxn(clientv3.Compare(clientv3.ModRevision(key), "=", revision)).
		Then(clientv3.OpPut(key, string(data))).Commit()
	if err != nil {
		return err
	}
	if !resp.Succeeded {
		return errs.ErrEtcdTxnConflict.FastGenByArgs()
	}
	return nil
}
