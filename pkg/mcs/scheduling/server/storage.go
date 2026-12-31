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

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	sc "github.com/tikv/pd/pkg/schedule/config"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/keypath"
)

// schedulingStorage leaves watched metadata in memory and reads automatic
// eviction configs directly from the backend that the PD handlers update.
type schedulingStorage struct {
	*endpoint.StorageEndpoint
	etcd *endpoint.StorageEndpoint
	term election.LeadershipTerm
}

// LoadSchedulerConfig reads automatic eviction configs directly from etcd.
func (s *schedulingStorage) LoadSchedulerConfig(name string) (string, error) {
	if types.CheckerSchedulerType(name).IsAutomaticEviction() {
		return s.etcd.LoadSchedulerConfig(name)
	}
	return s.StorageEndpoint.LoadSchedulerConfig(name)
}

// UpdateSchedulerConfig guards automatic eviction config writes with the scheduling leadership term.
func (s *schedulingStorage) UpdateSchedulerConfig(ctx context.Context, name string, update func(string, int64) ([]byte, error)) (endpoint.SchedulerConfigRevision, error) {
	if types.CheckerSchedulerType(name).IsAutomaticEviction() {
		return s.etcd.UpdateSchedulerConfigWithConditions(ctx, name, update, s.term.Comparisons()...)
	}
	return s.StorageEndpoint.UpdateSchedulerConfig(ctx, name, update)
}

// InitSchedulerConfig restores an automatic eviction config while PD still enables its scheduler.
func (s *schedulingStorage) InitSchedulerConfig(ctx context.Context, name string, update func(string, int64) ([]byte, error)) (endpoint.SchedulerConfigRevision, error) {
	var cfg struct {
		Schedule struct {
			Schedulers sc.SchedulerConfigs `json:"schedulers-v2"`
		} `json:"schedule"`
	}
	revision, err := s.etcd.LoadConfigWithRevision(ctx, &cfg)
	if err != nil {
		return endpoint.SchedulerConfigRevision{}, err
	}
	if revision == 0 {
		return endpoint.SchedulerConfigRevision{}, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	typ := types.SchedulerTypeCompatibleMap[types.CheckerSchedulerType(name)]
	enabled := sc.IsDefaultScheduler(typ)
	for _, scheduler := range cfg.Schedule.Schedulers {
		if scheduler.Type == typ {
			enabled = !scheduler.Disable
			if enabled {
				break
			}
		}
	}
	if !enabled {
		return endpoint.SchedulerConfigRevision{}, errs.ErrSchedulerNotFound.FastGenByArgs()
	}
	// A delete changes the schedule list before removing the independent key.
	// Guard its revision even when the independent key was already missing.
	conditions := append(s.term.Comparisons(), clientv3.Compare(clientv3.ModRevision(keypath.ConfigPath()), "=", revision))
	return s.etcd.UpdateSchedulerConfigWithConditions(ctx, name, update, conditions...)
}
