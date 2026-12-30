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

package storage

import (
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"

	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

func TestResourceGroupStorage(t *testing.T) {
	re := require.New(t)
	storage := NewStorageWithMemoryBackend()

	keyspaceGroups := map[uint32][]string{
		constant.NullKeyspaceID:    generateRandomResourceGroupNames(),
		constant.DefaultKeyspaceID: generateRandomResourceGroupNames(),
		1:                          generateRandomResourceGroupNames(),
		2:                          generateRandomResourceGroupNames(),
	}
	// Test legacy and keyspace resource group settings.
	for keyspaceID, names := range keyspaceGroups {
		for _, name := range names {
			err := storage.SaveResourceGroupSetting(keyspaceID, name, &rmpb.ResourceGroup{Name: name})
			re.NoError(err)
		}
	}
	err := storage.LoadResourceGroupSettings(func(keyspaceID uint32, name, _ string) {
		re.Contains(keyspaceGroups[keyspaceID], name)
	})
	re.NoError(err)
	for keyspaceID, names := range keyspaceGroups {
		for _, name := range names {
			err := storage.DeleteResourceGroupSetting(keyspaceID, name)
			re.NoError(err)
		}
	}
	err = storage.LoadResourceGroupSettings(func(_ uint32, _, _ string) {
		re.Fail("should not load any resource group setting")
	})
	re.NoError(err)

	// Test legacy and keyspace resource group states.
	for keyspaceID, names := range keyspaceGroups {
		for _, name := range names {
			err := storage.SaveResourceGroupStates(keyspaceID, name, nil)
			re.NoError(err)
		}
	}
	err = storage.LoadResourceGroupStates(func(keyspaceID uint32, name, _ string) {
		re.Contains(keyspaceGroups[keyspaceID], name)
	})
	re.NoError(err)
	for keyspaceID, names := range keyspaceGroups {
		for _, name := range names {
			err := storage.DeleteResourceGroupStates(keyspaceID, name)
			re.NoError(err)
		}
	}
	err = storage.LoadResourceGroupStates(func(_ uint32, _, _ string) {
		re.Fail("should not load any resource group state")
	})
	re.NoError(err)
}

func TestResourceGroupSettingsGeneration(t *testing.T) {
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	for _, backend := range []struct {
		name string
		base kv.Base
	}{
		{name: "memory", base: kv.NewMemoryKV()},
		{name: "etcd", base: kv.NewEtcdKVBase(client)},
	} {
		t.Run(backend.name, func(t *testing.T) {
			re := require.New(t)
			store := endpoint.NewStorageEndpoint(backend.base, nil)
			expected := make(map[string]int64)
			for _, keyspaceID := range []uint32{constant.NullKeyspaceID, 10} {
				// Exercise pagination in both the legacy and keyspace paths.
				for i := range endpoint.MinKVRangeLimit + 1 {
					name := "group-" + strconv.Itoa(i)
					group := &rmpb.ResourceGroup{Name: name}
					re.NoError(store.SaveResourceGroupSetting(keyspaceID, name, group))
					var revision int64
					if backend.name == "etcd" {
						resp, err := client.Get(t.Context(), keypath.KeyspaceResourceGroupSettingPath(keyspaceID, name))
						re.NoError(err)
						re.Len(resp.Kvs, 1)
						revision = resp.Kvs[0].CreateRevision
						re.Positive(revision)
					} else {
						re.Zero(revision)
					}
					expected[keypath.KeyspaceResourceGroupSettingPath(keyspaceID, name)] = revision
					// An update changes the modification revision, but not the generation.
					re.NoError(store.SaveResourceGroupSetting(keyspaceID, name, group))
				}
			}
			re.NoError(store.LoadResourceGroupSettingsWithCreateRevision(func(keyspaceID uint32, name, rawValue string, revision int64) {
				key := keypath.KeyspaceResourceGroupSettingPath(keyspaceID, name)
				re.Contains(expected, key)
				re.Equal(expected[key], revision)
				group := &rmpb.ResourceGroup{}
				re.NoError(proto.Unmarshal([]byte(rawValue), group))
				re.Equal(name, group.Name)
				delete(expected, key)
			}))
			re.Empty(expected)
		})
	}
}

const (
	n       = 100
	charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!@#$%^&*()-_=+[]{}|;:,.<>?/"
)

// generateRandomResourceGroupNames generates n random resource group names with letters, numbers and symbols.
func generateRandomResourceGroupNames() []string {
	names := make([]string, n)
	for i := range n {
		// Generate a random length between 1 and 100 characters.
		length := 1 + rand.IntN(100)
		name := make([]byte, length)
		for j := range length {
			name[j] = charset[rand.IntN(len(charset))]
		}
		names[i] = string(name)
	}
	return names
}
