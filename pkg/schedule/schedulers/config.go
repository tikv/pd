// Copyright 2024 TiKV Project Authors.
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

package schedulers

import (
	"context"
	"encoding/json"
	"sync"

	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

type schedulerConfig interface {
	init(name string, storage endpoint.ConfigStorage, data any)
	save() error
	patchConfig(map[string]any) error
	initFromStorage(context.Context, bool) error
	load(any) error
	loadWatched([]byte, endpoint.SchedulerConfigRevision, any) (bool, error)
}

var _ schedulerConfig = &baseSchedulerConfig{}

type baseSchedulerConfig struct {
	name    string
	storage endpoint.ConfigStorage

	// createRevision identifies the persisted key bound at registration.
	createRevision int64
	// Watched parameters may lag registration, and watched eviction sets may
	// also lag this instance's own writes. Track the two revisions separately.
	loadedRevision int64
	savedRevision  int64

	// data is the config of the scheduler.
	data any
}

func (b *baseSchedulerConfig) init(name string, storage endpoint.ConfigStorage, data any) {
	b.name = name
	b.storage = storage
	b.data = data
}

func (b *baseSchedulerConfig) save() error {
	if conf, ok := b.data.(interface{ evictionFields() map[string]any }); ok {
		return b.patchConfig(conf.evictionFields())
	}
	if conf, ok := b.data.(lockedEvictionConfig); ok && conf.evictionState().closing {
		return errSchedulerShuttingDown
	}
	data, err := EncodeConfig(b.data)
	failpoint.Inject("persistFail", func() {
		err = errors.New("fail to persist")
	})
	if err != nil {
		return err
	}
	return b.storage.SaveSchedulerConfig(b.name, data)
}

// patchConfig updates only the fields owned by the caller and leaves the in-memory
// eviction set to the scheduler that acquired its store marks.
func (b *baseSchedulerConfig) patchConfig(fields map[string]any) error {
	if b.data.(lockedEvictionConfig).evictionState().closing {
		return errSchedulerShuttingDown
	}
	failpoint.Inject("persistFail", func() {
		failpoint.Return(errors.New("fail to persist"))
	})
	creationRevision := b.createRevision
	update := func(current string, revision int64) ([]byte, error) {
		if revision == 0 || (creationRevision != 0 && revision != creationRevision) {
			return nil, errs.ErrSchedulerNotFound.FastGenByArgs()
		}
		creationRevision = revision
		var config map[string]json.RawMessage
		if err := DecodeConfig([]byte(current), &config); err != nil {
			return nil, err
		}
		if config == nil {
			return nil, errs.ErrScheduleConfigNotExist.FastGenByArgs()
		}
		for field, value := range fields {
			data, err := EncodeConfig(value)
			if err != nil {
				return nil, err
			}
			config[field] = data
		}
		return EncodeConfig(config)
	}
	return retrySchedulerConfigConflict(func() error {
		revision, err := b.storage.UpdateSchedulerConfig(context.Background(), b.name, update)
		if err == nil {
			b.savedRevision = revision.ModRevision
		}
		return err
	})
}

// initFromStorage runs before registration, when no scheduler or handler can
// access the config. Existing configs are validated and restored in place.
func (b *baseSchedulerConfig) initFromStorage(ctx context.Context, fromScheduleList bool) error {
	var stored *string
	update := func(current string, creationRevision int64) ([]byte, error) {
		if creationRevision != 0 {
			stored = &current
			return nil, nil
		}
		stored = nil
		return EncodeConfig(b.data)
	}
	write := b.storage.UpdateSchedulerConfig
	if fromScheduleList {
		if storage, ok := b.storage.(interface {
			InitSchedulerConfig(context.Context, string, func(string, int64) ([]byte, error)) (endpoint.SchedulerConfigRevision, error)
		}); ok {
			write = storage.InitSchedulerConfig
		}
	}
	var revision endpoint.SchedulerConfigRevision
	if err := retrySchedulerConfigConflict(func() error {
		var err error
		revision, err = write(ctx, b.name, update)
		return err
	}); err != nil {
		return err
	}
	if stored != nil {
		if err := DecodeConfig([]byte(*stored), b.data); err != nil {
			return err
		}
	}
	b.createRevision = revision.CreateRevision
	b.loadedRevision = revision.ModRevision
	return nil
}

func retrySchedulerConfigConflict(update func() error) error {
	var err error
	for range 3 {
		err = update()
		if errors.ErrorNotEqual(err, errs.ErrEtcdTxnConflict) {
			return err
		}
	}
	return err
}

func (b *baseSchedulerConfig) load(v any) error {
	data, err := b.storage.LoadSchedulerConfig(b.name)
	if err != nil {
		return err
	}
	return DecodeConfig([]byte(data), v)
}

func (b *baseSchedulerConfig) loadWatched(data []byte, revision endpoint.SchedulerConfigRevision, v any) (bool, error) {
	if revision.CreateRevision > b.createRevision {
		return false, errSchedulerConfigRecreated
	}
	if revision.CreateRevision != b.createRevision || revision.ModRevision <= b.loadedRevision {
		return false, errSchedulerConfigStale
	}
	if err := DecodeConfig(data, v); err != nil {
		return false, err
	}
	b.loadedRevision = revision.ModRevision
	return revision.ModRevision > b.savedRevision, nil
}

// defaultSchedulerConfig is the interface to represent the default scheduler
// config. It is used in the BaseScheduler.
type defaultSchedulerConfig interface {
	schedulerConfig

	isDisable() bool
	setDisable(disabled bool) error
}

type baseDefaultSchedulerConfig struct {
	schedulerConfig
	syncutil.RWMutex

	Disabled bool `json:"disabled"`
}

func newBaseDefaultSchedulerConfig() baseDefaultSchedulerConfig {
	return baseDefaultSchedulerConfig{
		schedulerConfig: &baseSchedulerConfig{},
	}
}

func (b *baseDefaultSchedulerConfig) isDisable() bool {
	b.Lock()
	defer b.Unlock()
	if err := b.load(b); err != nil {
		log.Warn("failed to load scheduler config, maybe the config never persist", errs.ZapError(err))
	}
	return b.Disabled
}

func (b *baseDefaultSchedulerConfig) setDisable(disabled bool) error {
	b.Lock()
	defer b.Unlock()
	b.Disabled = disabled
	log.Debug("set scheduler disable", zap.Bool("disabled", disabled))
	return b.save()
}

var (
	errSchedulerShuttingDown    = errors.New("scheduler is shutting down")
	errSchedulerConfigRecreated = errors.New("scheduler config was recreated")
	errSchedulerConfigStale     = errors.New("scheduler config snapshot is stale")
)

// evictionConfigState is protected by the enclosing config lock.
type evictionConfigState struct {
	handlerOnly bool
	closing     bool
	cleaned     bool
}

type evictionConfigSource int

const (
	evictionConfigDirect evictionConfigSource = iota
	evictionConfigScheduleList
	evictionConfigHandler
)

type lockedEvictionConfig interface {
	sync.Locker
	evictionState() *evictionConfigState
}

func (s *evictionConfigState) evictionState() *evictionConfigState { return s }

func (s *evictionConfigState) startCleanup() bool {
	if s.cleaned {
		return false
	}
	s.closing = true
	s.cleaned = true
	return true
}
