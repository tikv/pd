// Copyright 2026 TiKV Project Authors.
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

package discovery_test

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/mcs/discovery"
	"github.com/tikv/pd/pkg/mcs/scheduling/server"
	"github.com/tikv/pd/pkg/mcs/scheduling/server/config"
	"github.com/tikv/pd/pkg/mcs/utils"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

func TestServiceRegistryEntryLegacyJSON(t *testing.T) {
	var entry discovery.ServiceRegistryEntry
	require.NoError(t, entry.Deserialize([]byte(`{"service-addr":"http://127.0.0.1:3379"}`)))
	require.Equal(t, "http://127.0.0.1:3379", entry.ServiceAddr)
	require.Zero(t, entry.MaxRecvMsgSize)
}

func TestServiceRegistryEntryRegister(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	_, err := endpoint.InitClusterID(client)
	re.NoError(err)
	t.Cleanup(keypath.ResetClusterID)

	const addr = "http://127.0.0.1:3379"
	s := server.CreateServer(t.Context(), &config.Config{AdvertiseListenAddr: addr})
	s.SetEtcdClient(client)
	entry, registration, err := utils.Register(s, constant.SchedulingServiceName)
	re.NoError(err)
	defer func() { re.NoError(registration.Deregister()) }()
	re.Equal(utils.DefaultGRPCMaxRecvMsgSize, entry.MaxRecvMsgSize)

	resp, err := client.Get(t.Context(), keypath.RegistryPath(constant.SchedulingServiceName, addr))
	re.NoError(err)
	re.Len(resp.Kvs, 1)
	var stored discovery.ServiceRegistryEntry
	re.NoError(stored.Deserialize(resp.Kvs[0].Value))
	re.Equal(*entry, stored)
}

func TestSchedulingRunDoesNotRegisterBeforeBind(t *testing.T) {
	re := require.New(t)
	servers, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	_, err := endpoint.InitClusterID(client)
	re.NoError(err)
	t.Cleanup(keypath.ResetClusterID)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	re.NoError(err)
	defer lis.Close()
	occupiedAddr := "http://" + lis.Addr().String()

	regKey := keypath.RegistryPath(constant.SchedulingServiceName, occupiedAddr)
	cfg := config.NewConfig()
	cfg.BackendEndpoints = servers[0].Config().ListenClientUrls[0].String()
	cfg.ListenAddr = occupiedAddr
	cfg.AdvertiseListenAddr = occupiedAddr
	s := server.CreateServer(t.Context(), cfg)
	re.Error(s.Run())

	resp, err := client.Get(t.Context(), regKey)
	re.NoError(err)
	re.Empty(resp.Kvs)
}
