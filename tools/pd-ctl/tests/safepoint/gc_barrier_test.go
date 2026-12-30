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

package safepoint_test

import (
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/server/config"
	pdTests "github.com/tikv/pd/tests"
	ctl "github.com/tikv/pd/tools/pd-ctl/pdctl"
	"github.com/tikv/pd/tools/pd-ctl/tests"
)

type gcBarrierCommandResult struct {
	ClusterID           uint64                 `json:"cluster_id"`
	RequestedKeyspaceID uint32                 `json:"requested_keyspace_id"`
	EffectiveKeyspaceID uint32                 `json:"effective_keyspace_id"`
	Barrier             gcStateCommandBarrier  `json:"barrier"`
	CurrentBarrier      *gcStateCommandBarrier `json:"current_barrier"`
	RequestedBarrier    *gcStateCommandBarrier `json:"requested_barrier"`
	DeletedBarrier      *gcStateCommandBarrier `json:"deleted_barrier"`
}

func TestGCBarrier(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := pdTests.NewTestCluster(ctx, 1, func(conf *config.Config, _ string) {
		conf.Keyspace.WaitRegionSplit = false
	})
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	leader := cluster.GetLeaderServer()
	re.NoError(leader.BootstrapCluster())

	// Historical metadata lets both Classic and NextGen exercise both GC modes.
	createKeyspace := func(name, mode string) uint32 {
		t.Helper()
		meta, err := pdTests.CreateKeyspaceWithHistoricalGCMode(ctx, leader.GetServer(), &keyspace.CreateKeyspaceRequest{
			Name:       name,
			Config:     map[string]string{keyspace.GCManagementType: mode},
			CreateTime: time.Now().Unix(),
		})
		re.NoError(err)
		return meta.GetId()
	}
	localID := createKeyspace("local", keyspace.KeyspaceLevelGC)
	otherID := createKeyspace("other", keyspace.KeyspaceLevelGC)
	sharedID := createKeyspace("shared", keyspace.UnifiedGC)
	local := fmt.Sprintf("--keyspace-id=%d", localID)
	other := fmt.Sprintf("--keyspace-id=%d", otherID)
	shared := fmt.Sprintf("--keyspace-id=%d", sharedID)

	base := []string{"-u", cluster.GetConfig().GetClientURL(), "gc", "barrier"}
	run := func(args ...string) gcBarrierCommandResult {
		t.Helper()
		var result gcBarrierCommandResult
		tests.MustExec(re, ctl.GetRootCmd(), append(base, args...), &result)
		re.Equal(leader.GetClusterID(), result.ClusterID)
		return result
	}
	set := func(id, scope string, ts uint64, ttl string) gcStateCommandBarrier {
		t.Helper()
		result := run("set", id, scope, "--ts", strconv.FormatUint(ts, 10), "--ttl", ttl, "--execute")
		re.Equal(id, result.Barrier.BarrierID)
		return result.Barrier
	}
	removeTiCDC := func(scope string, ts uint64) {
		t.Helper()
		deleted := run("delete", "ticdc", scope, "--execute").DeletedBarrier
		re.NotNil(deleted)
		re.Equal("ticdc", deleted.BarrierID)
		re.Equal(ts, deleted.BarrierTS)
		re.Nil(run("delete", "ticdc", scope, "--execute").DeletedBarrier)
	}

	// PD chooses a TS for a zero global request. Local and unified zeros are literal.
	preview := run("set", "ticdc", "--global", "--ts", "0", "--ttl", "1h")
	re.Nil(preview.CurrentBarrier)
	re.NotNil(preview.RequestedBarrier)
	re.Zero(preview.RequestedBarrier.BarrierTS)
	globalTS := set("ticdc", "--global", 0, "1h").BarrierTS
	re.NotZero(globalTS)
	re.Equal(globalTS, run("show", "ticdc", "--global").Barrier.BarrierTS)
	re.Zero(set("ticdc", local, 0, "1h").BarrierTS)
	re.Zero(set("ticdc", "--unified", 0, "1h").BarrierTS)

	// Change each TS and then renew just that record, leaving a shorter lease alongside it.
	for _, tc := range []struct {
		scope string
		ts    uint64
	}{
		{local, 100},
		{"--unified", 150},
		{"--global", globalTS + 1},
	} {
		set("expiring", tc.scope, 0, "1h")
		set("ticdc", tc.scope, tc.ts, "1h")
		set("ticdc", tc.scope, tc.ts, "2h")
		shown := run("show", "ticdc", tc.scope).Barrier
		re.Equal(tc.ts, shown.BarrierTS)
		re.Greater(shown.TTLSeconds, int64(3600))
	}
	set("ticdc", other, 250, "2h")

	redirected := run("show", "ticdc", shared)
	re.Equal(sharedID, redirected.RequestedKeyspaceID)
	re.Equal(constant.NullKeyspaceID, redirected.EffectiveKeyspaceID)
	re.Equal(uint64(150), redirected.Barrier.BarrierTS)
	for _, args := range [][]string{
		{"set", "ticdc", shared, "--ts", "200", "--ttl", "2h"},
		{"delete", "ticdc", shared},
	} {
		command := slices.Concat(base, args)
		_, err := tests.ExecuteCommand(ctl.GetRootCmd(), command...)
		re.ErrorContains(err, "--unified")
		_, err = tests.ExecuteCommand(ctl.GetRootCmd(), append(command, "--execute")...)
		re.ErrorContains(err, "--unified")
	}

	// Stage the release at 200 before removing the old hold at 100.
	preview = run("set", "emergency", local, "--ts", "200", "--ttl", "2h")
	re.Nil(preview.CurrentBarrier)
	_, err = tests.ExecuteCommand(ctl.GetRootCmd(), append(base, "show", "emergency", local)...)
	re.Error(err)
	run("set", "emergency", local, "--ts", "200", "--ttl", "2h",
		"--expect-cluster-id", strconv.FormatUint(preview.ClusterID, 10), "--execute")
	re.Equal(uint64(200), run("show", "emergency", local).Barrier.BarrierTS)
	current := run("delete", "ticdc", local).CurrentBarrier
	re.NotNil(current)
	re.Equal(uint64(100), current.BarrierTS)

	// Only the test drives GC. A fixed future time expires the short leases without sleeping.
	manager := leader.GetServer().GetGCStateManager()
	now := time.Now().Add(90 * time.Minute)
	advance := func(id uint32, target, expected uint64) {
		t.Helper()
		result, err := manager.AdvanceTxnSafePoint(ctx, id, target, now)
		re.NoError(err)
		re.Equal(expected, result.NewTxnSafePoint)
	}
	advance(localID, 300, 100)
	// A rejected update must preserve the existing hold. The CLI forwards even
	// a zero TS to PD and reports a definitive rejection separately from a timeout.
	_, err = tests.ExecuteCommand(ctl.GetRootCmd(), append(base, "set", "ticdc", local, "--ts", "0", "--ttl", "1h", "--execute")...)
	re.ErrorContains(err, "behind the txn safe point")
	re.NotContains(err.Error(), "outcome is unknown")
	removeTiCDC(local, 100)
	advance(localID, 300, 200)
	run("delete", "emergency", local, "--execute")
	advance(localID, 300, 300)
	advance(otherID, 300, 250)
	advance(constant.NullKeyspaceID, 300, 150)
	for _, scope := range []string{local, "--unified", "--global"} {
		re.Nil(run("delete", "expiring", scope).CurrentBarrier)
	}

	// The global record still constrains both scopes after the local holds are gone.
	removeTiCDC("--unified", 150)
	advance(localID, globalTS+2, globalTS+1)
	advance(constant.NullKeyspaceID, globalTS+2, globalTS+1)
	removeTiCDC("--global", globalTS+1)
	advance(localID, globalTS+2, globalTS+2)
	advance(constant.NullKeyspaceID, globalTS+2, globalTS+2)
}
