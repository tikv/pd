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
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"

	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keypath"
)

func TestRUVersionPolicyJSONSerialization(t *testing.T) {
	re := require.New(t)

	// Test with overrides.
	policy := &RUVersionPolicy{
		Default:   1,
		Overrides: map[uint32]int32{42: 2, 100: 3},
	}
	data, err := json.Marshal(policy)
	re.NoError(err)
	re.Contains(string(data), `"default":1`)
	re.Contains(string(data), `"overrides"`)

	var loaded RUVersionPolicy
	err = json.Unmarshal(data, &loaded)
	re.NoError(err)
	re.Equal(int32(1), loaded.Default)
	re.Equal(int32(2), loaded.Overrides[42])
	re.Equal(int32(3), loaded.Overrides[100])

	// Test without overrides (omitempty).
	policy2 := &RUVersionPolicy{Default: 1}
	data, err = json.Marshal(policy2)
	re.NoError(err)
	re.NotContains(string(data), `"overrides"`)

	// Test nil policy.
	var nilPolicy *RUVersionPolicy
	data, err = json.Marshal(nilPolicy)
	re.NoError(err)
	re.Equal("null", string(data))
}

func TestRUVersionPolicyInControllerConfig(t *testing.T) {
	re := require.New(t)

	// Test ControllerConfig with embedded policy serializes correctly.
	config := &ControllerConfig{
		RUVersionPolicy: &RUVersionPolicy{
			Default:   1,
			Overrides: map[uint32]int32{42: 2},
		},
	}
	data, err := json.Marshal(config)
	re.NoError(err)
	re.Contains(string(data), `"ru-version-policy"`)

	var loaded ControllerConfig
	err = json.Unmarshal(data, &loaded)
	re.NoError(err)
	re.NotNil(loaded.RUVersionPolicy)
	re.Equal(int32(1), loaded.RUVersionPolicy.Default)
	re.Equal(int32(2), loaded.RUVersionPolicy.Overrides[42])

	// Test ControllerConfig without policy (nil).
	config2 := &ControllerConfig{}
	data, err = json.Marshal(config2)
	re.NoError(err)
	re.NotContains(string(data), `"ru-version-policy"`)

	var loaded2 ControllerConfig
	err = json.Unmarshal(data, &loaded2)
	re.NoError(err)
	re.Nil(loaded2.RUVersionPolicy)
}

func TestManagerSetKeyspaceRUVersion(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)

	// Initially no policy.
	re.Nil(m.GetRUVersionPolicy())

	// Set RU version for keyspace 1.
	err = m.SetKeyspaceRUVersion(1, 2)
	re.NoError(err)

	policy := m.GetRUVersionPolicy()
	re.NotNil(policy)
	re.Equal(int32(1), policy.Default)
	re.Equal(int32(2), policy.Overrides[1])

	// Verify persistence by reloading.
	s := m.storage
	m2 := NewManager[*mockConfigProvider](&mockConfigProvider{})
	m2.storage = s
	err = m2.Init(ctx)
	re.NoError(err)
	policy = m2.GetRUVersionPolicy()
	re.NotNil(policy)
	re.Equal(int32(2), policy.Overrides[1])
}

// TestReelectedManagerDropsDeletedRUVersionOverride transfers the leadership A -> B -> A and
// checks that A doesn't restore the override deleted by B.
func TestReelectedManagerDropsDeletedRUVersionOverride(t *testing.T) {
	withMetadataLoopWatcherFactory(t, func(
		context.Context, *sync.WaitGroup, *clientv3.Client, string, string,
		func([]*clientv3.Event) error, func(*mvccpb.KeyValue) error, func(*mvccpb.KeyValue) error,
		func([]*clientv3.Event) error, bool,
	) metadataLoopWatcher {
		return &fakeMetadataLoopWatcher{}
	})
	for name, newManager := range map[string]func() *Manager{
		"embedded":   prepareManager,
		"standalone": prepareMetadataWatcherManager,
	} {
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			a, b := newManager(), newManager()
			b.storage = a.storage
			t.Cleanup(a.close)
			t.Cleanup(b.close)

			re.NoError(a.Init(ctx))
			re.NoError(a.SetKeyspaceRUVersion(42, RUVersionV2))
			re.NoError(a.SetKeyspaceRUVersion(43, RUVersionV2))

			re.NoError(b.Init(ctx))
			re.Equal(map[uint32]RUVersion{42: RUVersionV2, 43: RUVersionV2}, b.GetRUVersionPolicy().Overrides)
			re.NoError(b.SetKeyspaceRUVersion(42, RUVersionV1))
			re.NoError(b.SetKeyspaceRUVersion(43, RUVersionV1))

			re.NoError(a.Init(ctx))
			re.Empty(a.GetRUVersionPolicy().Overrides)
			consumption := &rmpb.Consumption{RRU: 3, TikvRUV2: 17}
			re.InDelta(3.0, calculateActiveRU(consumption, a.GetControllerConfig(), 42), 1e-9)
			raw, err := a.storage.LoadControllerConfig()
			re.NoError(err)
			re.NotContains(raw, "overrides")
		})
	}
}

// TestInitControllerConfigFromStartupConfig checks that every initialization starts from the startup config
// instead of the config of the previous term.
func TestInitControllerConfigFromStartupConfig(t *testing.T) {
	startup := func() *ControllerConfig {
		return &ControllerConfig{
			PushMetricsAddress: "startup",
			RequestUnit:        RequestUnitConfig{ReadBaseCost: 0.25, WriteBaseCost: 1},
			RUVersionPolicy:    &RUVersionPolicy{Default: RUVersionV2},
		}
	}
	for _, tc := range []struct {
		name   string
		raw    string
		expect func(*ControllerConfig)
	}{
		{name: "missing config", raw: "", expect: func(*ControllerConfig) {}},
		{name: "missing fields", raw: `{"request-unit":{"read-base-cost":9}}`, expect: func(cfg *ControllerConfig) {
			cfg.RequestUnit.ReadBaseCost = 9
		}},
		{name: "invalid field", raw: `{"push-metrics-address":1,"request-unit":{"read-base-cost":9}}`, expect: func(cfg *ControllerConfig) {
			cfg.RequestUnit.ReadBaseCost = 9
		}},
		{name: "stored policy", raw: `{"ru-version-policy":{"default":1,"overrides":{"42":2}}}`, expect: func(cfg *ControllerConfig) {
			cfg.RUVersionPolicy = &RUVersionPolicy{Default: RUVersionV1, Overrides: map[uint32]RUVersion{42: RUVersionV2}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			serverConfig := startup()
			m := newManagerBase(serverConfig, ResourceGroupWriteRoleLegacyAll)
			m.storage = storage.NewStorageWithMemoryBackend()
			// Leave a config of the previous term in the memory.
			re.NoError(m.initControllerConfig(t.Context()))
			re.NoError(m.UpdateControllerConfigItem("request-unit.write-base-cost", 5.0))
			re.NoError(m.SetKeyspaceRUVersion(7, RUVersionV1))

			re.NoError(m.storage.(kv.Base).Save(keypath.ControllerConfigPath(), tc.raw))
			re.NoError(m.initControllerConfig(t.Context()))

			expected := startup()
			tc.expect(expected)
			re.Equal(expected, m.GetControllerConfig())
			re.Equal(startup(), serverConfig)
			raw, err := m.storage.LoadControllerConfig()
			re.NoError(err)
			expectedRaw, err := json.Marshal(expected)
			re.NoError(err)
			re.JSONEq(string(expectedRaw), raw)
		})
	}
}

func TestManagerSetKeyspaceRUVersionWriteDisabled(t *testing.T) {
	re := require.New(t)
	s := storage.NewStorageWithMemoryBackend()
	m := NewManager[*mockRoleConfigProvider](&mockRoleConfigProvider{
		role: ResourceGroupWriteRoleRMTokenOnly,
	})
	m.storage = s

	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)

	err = m.SetKeyspaceRUVersion(1, 2)
	re.Error(err)
	re.True(IsMetadataWriteDisabledError(err))
}

func TestManagerSetKeyspaceRUVersionMultipleKeyspaces(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)

	// Set different versions for different keyspaces.
	err = m.SetKeyspaceRUVersion(1, 2)
	re.NoError(err)
	err = m.SetKeyspaceRUVersion(2, 3)
	re.NoError(err)
	err = m.SetKeyspaceRUVersion(3, 4)
	re.NoError(err)

	policy := m.GetRUVersionPolicy()
	re.NotNil(policy)
	re.Equal(int32(2), policy.Overrides[1])
	re.Equal(int32(3), policy.Overrides[2])
	re.Equal(int32(4), policy.Overrides[3])
}

func TestUpdateControllerConfigRUVersionPolicy(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)

	// Valid policy: update via generic config endpoint should succeed.
	err = m.UpdateControllerConfigItem("ru-version-policy", map[string]any{
		"default":   float64(1),
		"overrides": map[string]any{"42": float64(2)},
	})
	re.NoError(err)
	policy := m.GetRUVersionPolicy()
	re.NotNil(policy)
	re.Equal(int32(1), policy.Default)
	re.Equal(int32(2), policy.Overrides[42])

	// Invalid: negative default should be rejected.
	err = m.UpdateControllerConfigItem("ru-version-policy", map[string]any{
		"default": float64(-1),
	})
	re.Error(err)
	re.Contains(err.Error(), "default must be positive")

	// Invalid: negative override should be rejected.
	err = m.UpdateControllerConfigItem("ru-version-policy", map[string]any{
		"default":   float64(1),
		"overrides": map[string]any{"10": float64(-5)},
	})
	re.Error(err)
	re.Contains(err.Error(), "must be positive")

	// Invalid: zero default should be rejected.
	err = m.UpdateControllerConfigItem("ru-version-policy", map[string]any{
		"default": float64(0),
	})
	re.Error(err)
	re.Contains(err.Error(), "default must be positive")

	// After rejections, original valid policy should remain unchanged.
	policy = m.GetRUVersionPolicy()
	re.NotNil(policy)
	re.Equal(int32(1), policy.Default)
	re.Equal(int32(2), policy.Overrides[42])
}

func TestUpdateControllerConfigNilRUVersionPolicy(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)

	// Initially RUVersionPolicy is nil.
	re.Nil(m.GetRUVersionPolicy())

	// Updating a non-RUVersionPolicy field should succeed when policy is nil.
	err = m.UpdateControllerConfigItem("enable-controller-trace-log", "true")
	re.NoError(err)
	// Policy should still be nil after updating an unrelated field.
	re.Nil(m.GetRUVersionPolicy())
}

func TestUpdateControllerConfigValidationViaDefaultPath(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)

	// First set a valid policy via the dedicated API.
	err = m.SetKeyspaceRUVersion(1, 2)
	re.NoError(err)
	policy := m.GetRUVersionPolicy()
	re.NotNil(policy)
	re.Equal(int32(2), policy.Overrides[1])

	// Updating an unrelated config item should not break the existing valid policy.
	err = m.UpdateControllerConfigItem("enable-controller-trace-log", "true")
	re.NoError(err)
	policy = m.GetRUVersionPolicy()
	re.NotNil(policy)
	re.Equal(int32(2), policy.Overrides[1])
}

func TestManagerSetKeyspaceRUVersionResetToDefault(t *testing.T) {
	re := require.New(t)
	m := prepareManager()

	ctx := t.Context()
	err := m.Init(ctx)
	re.NoError(err)

	// Set and then unset.
	err = m.SetKeyspaceRUVersion(1, 2)
	re.NoError(err)
	policy := m.GetRUVersionPolicy()
	re.Equal(int32(2), policy.Overrides[1])

	// Setting ruVersion=1 removes the override.
	err = m.SetKeyspaceRUVersion(1, 1)
	re.NoError(err)
	policy = m.GetRUVersionPolicy()
	re.NotNil(policy)
	_, exists := policy.Overrides[1]
	re.False(exists)
}
