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

package config

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/storage/endpoint"
)

// ServiceMiddlewarePersistOptions wraps all service middleware configurations that need to persist to storage and
// allows to access them safely.
type ServiceMiddlewarePersistOptions struct {
	persistMu sync.Mutex

	audit         atomic.Value
	rateLimit     atomic.Value
	grpcRateLimit atomic.Value
}

// NewServiceMiddlewarePersistOptions creates a new ServiceMiddlewarePersistOptions instance.
func NewServiceMiddlewarePersistOptions(cfg *ServiceMiddlewareConfig) *ServiceMiddlewarePersistOptions {
	o := &ServiceMiddlewarePersistOptions{}
	o.audit.Store(&cfg.AuditConfig)
	o.rateLimit.Store(&cfg.RateLimitConfig)
	o.grpcRateLimit.Store(&cfg.GRPCRateLimitConfig)
	return o
}

// GetAuditConfig returns PD middleware configurations.
func (o *ServiceMiddlewarePersistOptions) GetAuditConfig() *AuditConfig {
	return o.audit.Load().(*AuditConfig)
}

// SetAuditConfig sets the PD middleware configuration.
func (o *ServiceMiddlewarePersistOptions) SetAuditConfig(cfg *AuditConfig) {
	o.audit.Store(cfg)
}

// IsAuditEnabled returns whether audit middleware is enabled
func (o *ServiceMiddlewarePersistOptions) IsAuditEnabled() bool {
	return o.GetAuditConfig().EnableAudit
}

// UpdateAuditConfig serializes an audit-config read-modify-persist transaction
// with every other service-middleware persistence. The current config is
// read-only; changes must be applied to next. Returning changed=false skips the
// in-memory publication and persistence.
func (o *ServiceMiddlewarePersistOptions) UpdateAuditConfig(
	storage endpoint.ServiceMiddlewareStorage,
	update func(current, next *AuditConfig) (changed bool, err error),
) error {
	o.persistMu.Lock()
	defer o.persistMu.Unlock()

	current := o.GetAuditConfig()
	next := current.Clone()
	changed, err := update(current, next)
	if err != nil || !changed {
		return err
	}
	o.SetAuditConfig(next)
	if err := o.persistLocked(storage); err != nil {
		o.SetAuditConfig(current)
		return err
	}
	return nil
}

// GetRateLimitConfig returns PD middleware configurations.
func (o *ServiceMiddlewarePersistOptions) GetRateLimitConfig() *RateLimitConfig {
	return o.rateLimit.Load().(*RateLimitConfig)
}

// SetRateLimitConfig sets the PD middleware configuration.
func (o *ServiceMiddlewarePersistOptions) SetRateLimitConfig(cfg *RateLimitConfig) {
	o.rateLimit.Store(cfg)
}

// IsRateLimitEnabled returns whether rate limit middleware is enabled
func (o *ServiceMiddlewarePersistOptions) IsRateLimitEnabled() bool {
	return o.GetRateLimitConfig().EnableRateLimit
}

// UpdateRateLimitConfig serializes a rate-limit read-modify-persist transaction
// with every other service-middleware persistence. The current config is
// read-only; changes must be applied to next. Returning changed=false skips the
// in-memory publication and persistence.
func (o *ServiceMiddlewarePersistOptions) UpdateRateLimitConfig(
	storage endpoint.ServiceMiddlewareStorage,
	update func(current, next *RateLimitConfig) (changed bool, err error),
) error {
	o.persistMu.Lock()
	defer o.persistMu.Unlock()

	current := o.GetRateLimitConfig()
	next := current.Clone()
	changed, err := update(current, next)
	if err != nil || !changed {
		return err
	}
	o.SetRateLimitConfig(next)
	if err := o.persistLocked(storage); err != nil {
		o.SetRateLimitConfig(current)
		return err
	}
	return nil
}

// GetGRPCRateLimitConfig returns PD middleware configurations.
func (o *ServiceMiddlewarePersistOptions) GetGRPCRateLimitConfig() *GRPCRateLimitConfig {
	return o.grpcRateLimit.Load().(*GRPCRateLimitConfig)
}

// SetGRPCRateLimitConfig sets the PD middleware configuration.
func (o *ServiceMiddlewarePersistOptions) SetGRPCRateLimitConfig(cfg *GRPCRateLimitConfig) {
	o.grpcRateLimit.Store(cfg)
}

// IsGRPCRateLimitEnabled returns whether rate limit middleware is enabled
func (o *ServiceMiddlewarePersistOptions) IsGRPCRateLimitEnabled() bool {
	return o.GetGRPCRateLimitConfig().EnableRateLimit
}

// UpdateGRPCRateLimitConfig serializes a gRPC rate-limit read-modify-persist
// transaction with every other service-middleware persistence. The current
// config is read-only; changes must be applied to next. Returning changed=false
// skips the in-memory publication and persistence.
func (o *ServiceMiddlewarePersistOptions) UpdateGRPCRateLimitConfig(
	storage endpoint.ServiceMiddlewareStorage,
	update func(current, next *GRPCRateLimitConfig) (changed bool, err error),
) error {
	o.persistMu.Lock()
	defer o.persistMu.Unlock()

	current := o.GetGRPCRateLimitConfig()
	next := current.Clone()
	changed, err := update(current, next)
	if err != nil || !changed {
		return err
	}
	o.SetGRPCRateLimitConfig(next)
	if err := o.persistLocked(storage); err != nil {
		o.SetGRPCRateLimitConfig(current)
		return err
	}
	return nil
}

// Persist saves the configuration to the storage.
func (o *ServiceMiddlewarePersistOptions) Persist(storage endpoint.ServiceMiddlewareStorage) error {
	o.persistMu.Lock()
	defer o.persistMu.Unlock()
	return o.persistLocked(storage)
}

func (o *ServiceMiddlewarePersistOptions) persistLocked(storage endpoint.ServiceMiddlewareStorage) error {
	cfg := &ServiceMiddlewareConfig{
		AuditConfig:         *o.GetAuditConfig(),
		RateLimitConfig:     *o.GetRateLimitConfig(),
		GRPCRateLimitConfig: *o.GetGRPCRateLimitConfig(),
	}
	err := storage.SaveServiceMiddlewareConfig(cfg)
	failpoint.Inject("persistServiceMiddlewareFail", func() {
		err = errors.New("fail to persist")
	})
	return err
}

// Reload reloads the configuration from the storage.
func (o *ServiceMiddlewarePersistOptions) Reload(storage endpoint.ServiceMiddlewareStorage) error {
	o.persistMu.Lock()
	defer o.persistMu.Unlock()

	cfg := NewServiceMiddlewareConfig()

	isExist, err := storage.LoadServiceMiddlewareConfig(cfg)
	if err != nil {
		return err
	}
	if isExist {
		o.audit.Store(&cfg.AuditConfig)
		o.rateLimit.Store(&cfg.RateLimitConfig)
		o.grpcRateLimit.Store(&cfg.GRPCRateLimitConfig)
	}
	return nil
}
