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

package cluster_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/metering_sdk/common"
	mconfig "github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/metering_sdk/storage"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/metering"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
	"github.com/tikv/pd/server/cluster"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

const columnarSyncCategory = "columnar-sync"

func TestColumnarSyncStoreHeartbeatWiring(t *testing.T) {
	re := require.New(t)
	env := newColumnarSyncHeartbeatEnv(t)
	defer env.close()

	keyspaceID, keyspaceName := billableKeyspace()
	collector := env.collector(re)

	// An empty report with a non-zero start time only sets a zero baseline.
	env.heartbeat(re, &pdpb.ColumnarSyncReport{}, nil)
	re.Empty(collector.Aggregate())

	// The first conversion after that baseline is billed in full.
	env.heartbeat(re, columnarReport(keyspaceID, 80), nil)
	re.Equal(uint64(80), aggregateColumnarBytes(t, collector, keyspaceName))

	env.heartbeat(re, columnarReport(keyspaceID, 110), nil)
	re.Equal(uint64(30), aggregateColumnarBytes(t, collector, keyspaceName))

	// StoreReport skips stats handling, but the columnar totals still apply.
	env.heartbeat(re, columnarReport(keyspaceID, 150), &pdpb.StoreReport{})
	re.Equal(uint64(40), aggregateColumnarBytes(t, collector, keyspaceName))
}

func TestColumnarSyncStoreHeartbeatRejectsTombstone(t *testing.T) {
	re := require.New(t)
	env := newColumnarSyncHeartbeatEnv(t)
	defer env.close()

	keyspaceID, keyspaceName := billableKeyspace()
	collector := env.collector(re)

	env.heartbeat(re, &pdpb.ColumnarSyncReport{}, nil)
	env.heartbeat(re, columnarReport(keyspaceID, 80), nil)

	store := env.rc.GetStore(1)
	re.NotNil(store)
	env.rc.GetBasicCluster().PutStore(store.Clone(core.SetStoreState(metapb.StoreState_Tombstone)))

	resp, err := env.client.StoreHeartbeat(context.Background(), env.request(columnarReport(keyspaceID, 200), nil))
	re.NoError(err)
	re.Equal(pdpb.ErrorType_STORE_TOMBSTONE, resp.GetHeader().GetError().GetType())
	re.Equal(uint64(80), aggregateColumnarBytes(t, collector, keyspaceName))
}

type columnarSyncHeartbeatEnv struct {
	cluster   *tests.TestCluster
	client    pdpb.PDClient
	conn      *grpc.ClientConn
	rc        *cluster.RaftCluster
	clusterID uint64
}

func newColumnarSyncHeartbeatEnv(t *testing.T) *columnarSyncHeartbeatEnv {
	t.Helper()
	re := require.New(t)
	ctx := t.Context()
	tc, err := tests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.Metering = mconfig.MeteringConfig{
			Type:   storage.ProviderTypeS3,
			Region: "us-west-2",
			Bucket: "test-bucket",
		}
	})
	re.NoError(err)

	re.NoError(tc.RunInitialServers())
	tc.WaitLeader()
	leader := tc.GetLeaderServer()
	re.NotNil(leader)
	re.NoError(leader.BootstrapCluster())

	client, conn := testutil.MustNewGRPCClient(t.Context(), re, leader.GetAddr())
	rc := leader.GetRaftCluster()
	re.NotNil(rc)
	writer := leader.GetServer().GetMeteringWriter()
	re.NotNil(writer)
	_, ok := writer.GetCollectors()[columnarSyncCategory]
	re.True(ok)
	// Stop before any heartbeat so the minute loop cannot drain pending
	// between a report and the test's own Aggregate call. Stop itself
	// flushes once, which is safe here because nothing has been accepted yet.
	writer.Stop()
	return &columnarSyncHeartbeatEnv{
		cluster:   tc,
		client:    client,
		conn:      conn,
		rc:        rc,
		clusterID: leader.GetClusterID(),
	}
}

func (e *columnarSyncHeartbeatEnv) close() {
	e.conn.Close()
	e.cluster.Destroy()
}

func (e *columnarSyncHeartbeatEnv) collector(re *require.Assertions) metering.Collector {
	writer := e.cluster.GetLeaderServer().GetServer().GetMeteringWriter()
	re.NotNil(writer)
	collector, ok := writer.GetCollectors()[columnarSyncCategory]
	re.True(ok)
	return collector
}

func (e *columnarSyncHeartbeatEnv) request(report *pdpb.ColumnarSyncReport, storeReport *pdpb.StoreReport) *pdpb.StoreHeartbeatRequest {
	return &pdpb.StoreHeartbeatRequest{
		Header: testutil.NewRequestHeader(e.clusterID),
		Stats: &pdpb.StoreStats{
			StoreId:   1,
			StartTime: 10,
		},
		ColumnarSync: report,
		StoreReport:  storeReport,
	}
}

func (e *columnarSyncHeartbeatEnv) heartbeat(re *require.Assertions, report *pdpb.ColumnarSyncReport, storeReport *pdpb.StoreReport) {
	resp, err := e.client.StoreHeartbeat(context.Background(), e.request(report, storeReport))
	re.NoError(err)
	re.Nil(resp.GetHeader().GetError())
}

func billableKeyspace() (uint32, string) {
	if kerneltype.IsNextGen() {
		return constant.SystemKeyspaceID, constant.SystemKeyspaceName
	}
	return constant.DefaultKeyspaceID, constant.DefaultKeyspaceName
}

func columnarReport(keyspaceID uint32, bytes uint64) *pdpb.ColumnarSyncReport {
	return &pdpb.ColumnarSyncReport{
		Stats: []*pdpb.ColumnarSyncStat{{
			KeyspaceId:       keyspaceID,
			ColumnWriteBytes: bytes,
		}},
	}
}

func aggregateColumnarBytes(t *testing.T, collector metering.Collector, keyspaceName string) uint64 {
	t.Helper()
	re := require.New(t)
	for _, record := range collector.Aggregate() {
		if record[metering.DataClusterIDField] != keyspaceName {
			continue
		}
		value, ok := record["column_write_bytes"].(common.MeteringValue)
		re.True(ok)
		re.Equal(metering.UnitBytes, value.Unit)
		return value.Value
	}
	re.Failf("missing metering record", "keyspace %s", keyspaceName)
	return 0
}
