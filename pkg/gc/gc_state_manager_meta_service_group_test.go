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

package gc

import (
	"context"
	"crypto/tls"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	pingcaperrors "github.com/pingcap/errors"
	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/server/config"
)

func newRoutingTestBackend(t *testing.T) (*clientv3.Client, func()) {
	t.Helper()
	servers, client, cleanup := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(cleanup)
	return client, servers[0].Close
}

func newRoutingTestManager(t *testing.T, opt newGCStateManagerForTestOptions) (*endpoint.StorageEndpoint, endpoint.GCStateProvider, *GCStateManager) {
	t.Helper()
	storage, provider, manager, clean, cancel := newGCStateManagerForTest(t, opt)
	t.Cleanup(clean)
	t.Cleanup(cancel)
	return storage, provider, manager
}

func newMetaServiceGroupGCFixture(t *testing.T) (*endpoint.StorageEndpoint, *GCStateManager, *clientv3.Client, func()) {
	t.Helper()
	groupClient, stopGroup := newRoutingTestBackend(t)
	opt := newGCStateManagerForTestOptions{metaServiceGroups: map[string]string{"group1": strings.Join(groupClient.Endpoints(), ",")}}
	opt.generateKeyspacesByCount(2)
	storage, _, manager := newRoutingTestManager(t, opt)
	meta, err := manager.keyspaceManager.LoadKeyspaceByID(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, "group1", meta.Config[keyspace.MetaServiceGroupIDKey])
	return storage, manager, groupClient, stopGroup
}

// advanceTestSafePoint adapts the two APIs so concurrent tests can assert their results after joining.
func advanceTestSafePoint(ctx context.Context, manager *GCStateManager, id uint32, legacy bool, target uint64, now time.Time) (uint64, bool, error) {
	if legacy {
		minimum, updated, err := manager.CompatibleUpdateServiceGCSafePoint(ctx, id, keypath.GCWorkerServiceSafePointID, target, math.MaxInt64, now)
		if err != nil {
			return 0, updated, err
		}
		return minimum.SafePoint, updated, nil
	}
	result, err := manager.AdvanceTxnSafePoint(ctx, id, target, now)
	return result.NewTxnSafePoint, result.OldTxnSafePoint != result.NewTxnSafePoint, err
}

const (
	txnSafePointMetadataHook = "github.com/tikv/pd/pkg/gc/txnSafePointKeyspaceLoaded"
	txnSafePointReportHook   = "github.com/tikv/pd/pkg/gc/txnSafePointMinStartTSLoaded"
)

func pauseFirstTxnSafePointReport(t *testing.T) (reached <-chan struct{}, release func()) {
	t.Helper()
	paused, resume := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	require.NoError(t, failpoint.EnableCall(txnSafePointReportHook, func() {
		if first.CompareAndSwap(false, true) {
			close(paused)
			<-resume
		}
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(txnSafePointReportHook)) })
	return paused, sync.OnceFunc(func() { close(resume) })
}

// startPausedReportOperation releases the paused operation before joining during cleanup.
func startPausedReportOperation(t *testing.T, release func(), run func()) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		run()
	}()
	t.Cleanup(func() {
		release()
		<-done
	})
	return done
}

func waitForRoutingStep(t *testing.T, reached <-chan struct{}, message string) {
	t.Helper()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal(message)
	}
}

// advanceRoutingTestSafePoint advances keyspace 1 toward 200 through the selected API.
func advanceRoutingTestSafePoint(t *testing.T, manager *GCStateManager, legacy bool, now time.Time) (uint64, error) {
	t.Helper()
	if legacy {
		minimum, updated, err := manager.CompatibleUpdateServiceGCSafePoint(t.Context(), 1, keypath.GCWorkerServiceSafePointID, 200, math.MaxInt64, now)
		if err != nil {
			require.False(t, updated)
			require.Nil(t, minimum)
			return 0, err
		}
		return minimum.SafePoint, nil
	}
	result, err := manager.AdvanceTxnSafePoint(t.Context(), 1, 200, now)
	return result.NewTxnSafePoint, err
}

func putLeasedRoutingReport(t *testing.T, client *clientv3.Client, key string) clientv3.LeaseID {
	t.Helper()
	lease, err := client.Grant(t.Context(), 60)
	require.NoError(t, err)
	_, err = client.Put(t.Context(), key, "100", clientv3.WithLease(lease.ID))
	require.NoError(t, err)
	return lease.ID
}

func watchRoutingTestGCStates(t *testing.T, manager *GCStateManager) *GCStateWatcher {
	t.Helper()
	watcher, err := manager.WatchGCStates(t.Context(), true)
	require.NoError(t, err)
	t.Cleanup(watcher.Close)
	return watcher
}

func requireNoRoutingPublication(t *testing.T, watcher *GCStateWatcher) {
	t.Helper()
	_, published, err := watcher.receiveOne(false)
	require.NoError(t, err)
	require.False(t, published, "a rejected advancement must not publish a GC state")
}

func requirePersistedRoutingSafePoint(t *testing.T, provider endpoint.GCStateProvider, id uint32, expected uint64) {
	t.Helper()
	safePoint, err := provider.LoadTxnSafePoint(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, expected, safePoint)
}

func TestMetaServiceGroupMinStartTS(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	storage, manager, groupClient, _ := newMetaServiceGroupGCFixture(t)
	provider := storage.GetGCStateProvider()

	reportKey := keypath.CompatibleTiDBMinStartTSPrefix(1) + "tidb-group"
	lease := putLeasedRoutingReport(t, groupClient, reportKey)
	result, err := manager.AdvanceTxnSafePoint(ctx, 1, 200, time.Now())
	re.NoError(err)
	re.Equal(uint64(100), result.NewTxnSafePoint)
	re.Contains(result.BlockerDescription, "tidb-group")
	requirePersistedRoutingSafePoint(t, provider, 1, 100)
	revision, err := storage.Load(keypath.GCStateRevisionPath())
	re.NoError(err)
	re.NotEmpty(revision)
	for _, path := range []string{keypath.TxnSafePointPath(1), keypath.GCStateRevisionPath()} {
		response, err := groupClient.Get(ctx, path)
		re.NoError(err)
		re.Empty(response.Kvs)
	}
	_, err = groupClient.Revoke(ctx, lease)
	re.NoError(err)
	response, err := groupClient.Get(ctx, reportKey)
	re.NoError(err)
	re.Empty(response.Kvs)
	result, err = manager.AdvanceTxnSafePoint(ctx, 1, 200, time.Now())
	re.NoError(err)
	re.Equal(uint64(200), result.NewTxnSafePoint)
}

func TestMetaServiceGroupMinStartTSWithTrailingComma(t *testing.T) {
	re := require.New(t)
	groupClient, _ := newRoutingTestBackend(t)
	opt := newGCStateManagerForTestOptions{
		metaServiceGroups: map[string]string{"group1": strings.Join(groupClient.Endpoints(), ",") + ","},
	}
	opt.generateKeyspacesByCount(1)
	storage, provider, manager := newRoutingTestManager(t, opt)
	putLeasedRoutingReport(t, groupClient, keypath.CompatibleTiDBMinStartTSPrefix(1)+"tidb-group")
	for _, legacy := range []bool{false, true} {
		safePoint, err := advanceRoutingTestSafePoint(t, manager, legacy, time.Now())
		re.NoError(err)
		re.Equal(uint64(100), safePoint)
		requirePersistedRoutingSafePoint(t, provider, 1, 100)
	}
	// The initial file configuration remains usable without a persisted config key.
	cfg, err := storage.Load(keypath.ConfigPath())
	re.NoError(err)
	re.Empty(cfg)
}

func TestMetaServiceGroupMinStartTSIsolation(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	storage, manager, groupClient, _ := newMetaServiceGroupGCFixture(t)
	setTestTSOWindow(t, storage, 90)
	// Reports on PD and under another keyspace must not substitute for the assigned group's report.
	re.NoError(storage.Save(keypath.CompatibleTiDBMinStartTSPrefix(1)+"wrong-backend", strconv.FormatUint(gcTestTS(30), 10)))
	_, err := groupClient.Put(ctx, keypath.CompatibleTiDBMinStartTSPrefix(2)+"other-keyspace", strconv.FormatUint(gcTestTS(20), 10))
	re.NoError(err)
	reportKey := keypath.CompatibleTiDBMinStartTSPrefix(1) + "tidb-group"
	_, err = groupClient.Put(ctx, reportKey, strconv.FormatUint(gcTestTS(100), 10))
	re.NoError(err)
	disabled := false
	re.NoError(manager.metaServiceGroupManager.PatchStatus(ctx, "group1", &keyspace.MetaServiceGroupStatusPatch{Enabled: &disabled}))
	now := time.Now()
	_, err = manager.SetGCBarrier(ctx, 1, "backup", gcTestTS(80), time.Hour, now)
	re.NoError(err)
	result, err := manager.AdvanceTxnSafePoint(ctx, 1, gcTestTS(200), now)
	re.NoError(err)
	re.Equal(gcTestTS(80), result.NewTxnSafePoint)
	re.Contains(result.BlockerDescription, "backup")
	_, err = manager.DeleteGCBarrier(ctx, 1, "backup")
	re.NoError(err)
	_, err = manager.SetGlobalGCBarrier(ctx, "global-backup", gcTestTS(90), time.Hour, now)
	re.NoError(err)
	result, err = manager.AdvanceTxnSafePoint(ctx, 1, gcTestTS(200), now)
	re.NoError(err)
	re.Equal(gcTestTS(90), result.NewTxnSafePoint)
	re.Contains(result.BlockerDescription, "global-backup")
	_, err = manager.DeleteGlobalGCBarrier(ctx, "global-backup")
	re.NoError(err)
	minimum, updated, err := manager.CompatibleUpdateServiceGCSafePoint(ctx, 1, keypath.GCWorkerServiceSafePointID, gcTestTS(200), math.MaxInt64, now)
	re.NoError(err)
	re.True(updated)
	re.Equal(gcTestTS(100), minimum.SafePoint)
	re.Equal("tidb_min_start_ts_tidb-group", minimum.ServiceID)

	// Reading a changed report must not reuse a cached result or decrease an existing safe point.
	for _, tc := range []struct{ report, safePoint int64 }{{50, 100}, {150, 150}} {
		_, err := groupClient.Put(ctx, reportKey, strconv.FormatUint(gcTestTS(tc.report), 10))
		re.NoError(err)
		result, err := manager.AdvanceTxnSafePoint(ctx, 1, gcTestTS(200), now)
		re.NoError(err)
		re.Equal(gcTestTS(tc.safePoint), result.NewTxnSafePoint)
	}
}

func TestMetaServiceGroupReportReadDoesNotBlockOtherScopes(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		name := "modern"
		if legacy {
			name = "legacy"
		}
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			storage, manager, groupClient, _ := newMetaServiceGroupGCFixture(t)
			setTestTSOWindow(t, storage, 140)
			_, err := groupClient.Put(ctx, keypath.CompatibleTiDBMinStartTSPrefix(1)+"tidb-group", strconv.FormatUint(gcTestTS(160), 10))
			re.NoError(err)
			now := time.Now()
			reached, release := pauseFirstTxnSafePointReport(t)
			var blockedSafePoint uint64
			var blockedErr error
			blockedDone := startPausedReportOperation(t, release, func() {
				blockedSafePoint, _, blockedErr = advanceTestSafePoint(ctx, manager, 1, legacy, gcTestTS(200), now)
			})
			waitForRoutingStep(t, reached, "group report read did not reach the pause")

			var healthyResult AdvanceTxnSafePointResult
			var healthyErr error
			healthyDone := startPausedReportOperation(t, release, func() {
				_, healthyErr = manager.SetGCBarrier(ctx, constant.NullKeyspaceID, "healthy-local", gcTestTS(120), time.Hour, now)
				if healthyErr != nil {
					return
				}
				_, healthyErr = manager.SetGlobalGCBarrier(ctx, "healthy-global", gcTestTS(140), time.Hour, now)
				if healthyErr != nil {
					return
				}
				healthyResult, healthyErr = manager.AdvanceTxnSafePoint(ctx, constant.NullKeyspaceID, gcTestTS(200), now)
			})
			waitForRoutingStep(t, healthyDone, "group report read blocked unrelated GC barrier updates and advancement")
			re.NoError(healthyErr)
			re.Equal(gcTestTS(120), healthyResult.NewTxnSafePoint)
			release()
			<-blockedDone
			re.NoError(blockedErr)
			re.Equal(gcTestTS(140), blockedSafePoint, "the global barrier installed during preparation must block group A")
		})
	}
}

func TestLocalTxnSafePointSerializesReportReads(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		legacy, unified, noOp bool
		null                  bool
	}{
		{name: "modern-null", null: true},
		{name: "legacy-null", legacy: true, null: true},
		{name: "modern-unassigned"},
		{name: "legacy-unassigned", legacy: true},
		{name: "legacy-unified", legacy: true, unified: true},
		{name: "legacy-unified-no-op", legacy: true, unified: true, noOp: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			scope, source := uint32(1), uint32(1)
			if tc.null || tc.unified {
				scope = constant.NullKeyspaceID
			}
			if tc.null {
				source = scope
			}
			var rejectPreparation atomic.Bool
			opt := newGCStateManagerForTestOptions{
				etcdClientCfgModifier: withGCClientInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
					// Ordinary local GC reads remain available while the extra standalone
					// revision read used for preparing external reports is unavailable.
					if txn, ok := req.(*etcdserverpb.TxnRequest); ok && rejectPreparation.Load() && len(txn.Compare) == 0 && len(txn.Success) == 1 {
						if read := txn.Success[0].GetRequestRange(); read != nil && string(read.Key) == keypath.TxnSafePointPath(scope) {
							return errors.New("scope revision preparation unavailable")
						}
					}
					return invoke(ctx, method, req, reply, cc, opts...)
				}),
			}
			opt.generateKeyspacesByCount(1)
			if tc.unified {
				opt.specifyInitialKeyspaces[0].Config[keyspace.GCManagementType] = keyspace.UnifiedGC
			}
			storage, provider, manager := newRoutingTestManager(t, opt)
			now := time.Now()
			_, err := manager.AdvanceTxnSafePoint(t.Context(), scope, 50, now)
			re.NoError(err)
			reportKey := keypath.CompatibleTiDBMinStartTSPrefix(scope) + "tidb-local"
			re.NoError(storage.Save(reportKey, "100"))
			if tc.unified {
				re.NoError(storage.Save(keypath.CompatibleTiDBMinStartTSPrefix(source)+"wrong-scope", "20"))
			}
			watcher := watchRoutingTestGCStates(t, manager)

			queued := make(chan struct{})
			var metadataReads atomic.Int32
			re.NoError(failpoint.EnableCall(txnSafePointMetadataHook, func() {
				if metadataReads.Add(1) == 2 {
					close(queued)
				}
			}))
			t.Cleanup(func() { re.NoError(failpoint.Disable(txnSafePointMetadataHook)) })
			reached, release := pauseFirstTxnSafePointReport(t)

			var first, second uint64
			var firstErr, secondErr error
			firstDone := startPausedReportOperation(t, release, func() {
				first, _, firstErr = advanceTestSafePoint(t.Context(), manager, source, tc.legacy, 200, now)
			})
			waitForRoutingStep(t, reached, "first local report did not reach the pause")
			rejectPreparation.Store(true)
			secondTarget := uint64(200)
			wantSecond := uint64(150)
			if tc.noOp {
				secondTarget, wantSecond = 100, 100
			}
			secondDone := startPausedReportOperation(t, release, func() {
				second, _, secondErr = advanceTestSafePoint(t.Context(), manager, scope, !tc.legacy, secondTarget, now)
			})
			waitForRoutingStep(t, queued, "overlapping local advancement did not load its routing")
			// The queued request must read this report after the first advancement,
			// and must not acquire an extra prepared-report revision dependency.
			re.NoError(storage.Save(reportKey, "150"))
			release()
			<-firstDone
			<-secondDone
			re.NoError(firstErr)
			re.NoError(secondErr)
			re.Equal(uint64(100), first)
			re.Equal(wantSecond, second)
			requirePersistedRoutingSafePoint(t, provider, scope, wantSecond)
			for _, expected := range []uint64{100, wantSecond} {
				change, published, err := watcher.receiveOne(false)
				re.NoError(err)
				re.True(published, "both local calls must publish, including a successful no-op")
				state, upsert := change.Upsert()
				re.True(upsert)
				re.Equal(expected, state.TxnSafePoint)
			}
			if tc.unified {
				persisted, err := provider.LoadTxnSafePoint(t.Context(), source)
				re.NoError(err)
				re.Zero(persisted, "the redirected request must only write unified GC state")
			}
		})
	}
}

func TestTxnSafePointRejectsStalePreparedReport(t *testing.T) {
	for _, tc := range []struct {
		name         string
		legacy, noOp bool
		initial      uint64
	}{
		{name: "modern-after-legacy-advance", initial: 50},
		{name: "legacy-after-modern-advance", legacy: true, initial: 50},
		{name: "modern-after-legacy-no-op", noOp: true, initial: 50},
		{name: "legacy-after-modern-no-op", legacy: true, noOp: true, initial: 50},
		{name: "missing-safe-point"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			scope := uint32(1)
			storage, manager, groupClient, _ := newMetaServiceGroupGCFixture(t)
			provider := storage.GetGCStateProvider()
			now := time.Now()
			if tc.initial != 0 {
				_, err := manager.AdvanceTxnSafePoint(ctx, scope, tc.initial, now)
				re.NoError(err)
			}
			reportKey := keypath.CompatibleTiDBMinStartTSPrefix(scope) + "tidb-group"
			_, err := groupClient.Put(ctx, reportKey, "200")
			re.NoError(err)
			watcher := watchRoutingTestGCStates(t, manager)
			reached, release := pauseFirstTxnSafePointReport(t)
			var staleErr error
			done := startPausedReportOperation(t, release, func() {
				_, _, staleErr = advanceTestSafePoint(ctx, manager, scope, tc.legacy, 200, now)
			})
			waitForRoutingStep(t, reached, "stale report read did not reach the pause")

			// A newer report and a successful advancement invalidate the pending report,
			// even if the advancement writes the same txn safe point.
			_, err = groupClient.Put(ctx, reportKey, "100")
			re.NoError(err)
			current := uint64(100)
			if tc.noOp {
				current = tc.initial
			}
			var competingSafePoint uint64
			var competingUpdated bool
			var competingErr error
			competingDone := startPausedReportOperation(t, release, func() {
				competingSafePoint, competingUpdated, competingErr = advanceTestSafePoint(ctx, manager, scope, !tc.legacy, current, now)
			})
			waitForRoutingStep(t, competingDone, "pending report blocked the competing advancement")
			re.NoError(competingErr)
			re.Equal(current, competingSafePoint)
			re.Equal(!tc.noOp, competingUpdated)
			_, published, err := watcher.receiveOne(false)
			re.NoError(err)
			re.True(published, "the competing advancement must publish, including a successful no-op")
			checkUnchanged := snapshotExpiredRoutingBarrier(t, storage, manager, scope, 150, now)

			release()
			<-done
			re.True(pingcaperrors.ErrorEqual(staleErr, errs.ErrEtcdTxnConflict), "stale report must conflict, got %v", staleErr)
			requirePersistedRoutingSafePoint(t, provider, scope, current)
			checkUnchanged()
			requireNoRoutingPublication(t, watcher)
		})
	}
}

func TestMetaServiceGroupMinStartTSLocalFallback(t *testing.T) {
	re := require.New(t)
	storage, manager, groupClient, _ := newMetaServiceGroupGCFixture(t)
	for _, id := range []uint32{1, 2, constant.NullKeyspaceID} {
		if id != constant.NullKeyspaceID {
			op := keyspace.OpDel
			if id == 2 {
				op = keyspace.OpPut
			}
			meta, err := manager.keyspaceManager.LoadKeyspaceByID(t.Context(), id)
			re.NoError(err)
			_, err = manager.keyspaceManager.UpdateKeyspaceConfig(meta.Name, []*keyspace.Mutation{{Op: op, Key: keyspace.MetaServiceGroupIDKey, Value: ""}})
			re.NoError(err)
		}
		re.NoError(storage.Save(keypath.CompatibleTiDBMinStartTSPrefix(id)+"tidb-local", "100"))
		_, err := groupClient.Put(context.Background(), keypath.CompatibleTiDBMinStartTSPrefix(id)+"wrong-backend", "20")
		re.NoError(err)
		result, err := manager.AdvanceTxnSafePoint(t.Context(), id, 200, time.Now())
		re.NoError(err)
		re.Equal(uint64(100), result.NewTxnSafePoint)
		re.Contains(result.BlockerDescription, "tidb-local")
	}
}

func TestMetaServiceGroupMinStartTSFailure(t *testing.T) {
	for _, failure := range []string{"missing-group", "invalid-group-id", "missing-manager", "TLS", "unavailable-backend", "malformed-report"} {
		t.Run(failure, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			storage, manager, groupClient, stopGroup := newMetaServiceGroupGCFixture(t)
			now := time.Now()
			_, err := manager.AdvanceTxnSafePoint(ctx, 1, 40, now)
			re.NoError(err)
			checkUnchanged := snapshotExpiredRoutingBarrier(t, storage, manager, 1, 60, now)
			groupID := "group1"
			addresses := strings.Join(groupClient.Endpoints(), ",")
			var tlsLoader func() (*tls.Config, error)
			switch failure {
			case "missing-group", "invalid-group-id":
				groupID = "missing"
				if failure == "invalid-group-id" {
					groupID = "invalid/id"
				}
				// Simulate inconsistent persisted metadata that the normal config API rejects.
				re.NoError(storage.RunInTxn(ctx, func(txn kv.Txn) error {
					meta, err := storage.LoadKeyspaceMeta(txn, 1)
					if err != nil {
						return err
					}
					meta.Config[keyspace.MetaServiceGroupIDKey] = groupID
					return storage.SaveKeyspaceMeta(txn, meta)
				}))
			case "TLS":
				tlsLoader = func() (*tls.Config, error) { return nil, errors.New("TLS unavailable") }
			case "unavailable-backend":
				stopGroup()
			case "malformed-report":
				_, err = groupClient.Put(ctx, keypath.CompatibleTiDBMinStartTSPrefix(1)+"broken", "not-a-timestamp")
				re.NoError(err)
			}
			groups := keyspace.NewMetaServiceGroupManager(storage, map[string]string{"group1": addresses}, tlsLoader)
			t.Cleanup(func() { re.NoError(groups.Close()) })
			manager.metaServiceGroupManager = groups
			if failure == "missing-manager" {
				manager.metaServiceGroupManager = nil
			}
			watcher := watchRoutingTestGCStates(t, manager)
			for _, legacy := range []bool{false, true} {
				_, _, err = advanceTestSafePoint(ctx, manager, 1, legacy, 200, now)
				re.Error(err)
				requirePersistedRoutingSafePoint(t, storage.GetGCStateProvider(), 1, 40)
				checkUnchanged()
				requireNoRoutingPublication(t, watcher)
			}
		})
	}
}

func snapshotExpiredRoutingBarrier(t *testing.T, storage *endpoint.StorageEndpoint, manager *GCStateManager, id uint32, ts uint64, now time.Time, extraPaths ...string) func() {
	t.Helper()
	re := require.New(t)
	_, err := manager.SetGCBarrier(t.Context(), id, "expired", ts, time.Second, now.Add(-time.Minute))
	re.NoError(err)
	path := keypath.GCBarrierPath(id, "expired")
	barrier, err := storage.Load(path)
	re.NoError(err)
	re.NotEmpty(barrier)
	before := map[string]string{path: barrier}
	for _, path := range append(extraPaths, keypath.GCStateRevisionPath()) {
		value, err := storage.Load(path)
		re.NoError(err)
		before[path] = value
	}
	return func() {
		t.Helper()
		for path, expected := range before {
			value, err := storage.Load(path)
			re.NoError(err)
			re.Equal(expected, value, path)
		}
	}
}

func checkRoutingConflictAndRetry(t *testing.T, storage *endpoint.StorageEndpoint, manager *GCStateManager, hook string, legacy bool, now time.Time, update, beforeRetry func()) {
	t.Helper()
	re := require.New(t)
	checkUnchanged := snapshotExpiredRoutingBarrier(t, storage, manager, 1, 60, now,
		keypath.TxnSafePointPath(1), keypath.GCBarrierPath(1, keypath.GCWorkerServiceSafePointID))
	watcher := watchRoutingTestGCStates(t, manager)
	mutated := false
	re.NoError(failpoint.EnableCall(hook, func() {
		mutated = true
		update()
	}))
	disable := sync.OnceFunc(func() { re.NoError(failpoint.Disable(hook)) })
	defer disable()

	_, err := advanceRoutingTestSafePoint(t, manager, legacy, now)
	re.True(mutated, "the routing mutation must run before commit")
	re.True(pingcaperrors.ErrorEqual(err, errs.ErrEtcdTxnConflict), "stale routing must conflict, got %v", err)
	disable()
	requirePersistedRoutingSafePoint(t, storage.GetGCStateProvider(), 1, 50)
	checkUnchanged()
	requireNoRoutingPublication(t, watcher)

	if beforeRetry != nil {
		beforeRetry()
	}
	point, err := advanceRoutingTestSafePoint(t, manager, legacy, now)
	re.NoError(err)
	re.Equal(uint64(100), point)
	change, published, err := watcher.receiveOne(false)
	re.NoError(err)
	re.True(published)
	state, upsert := change.Upsert()
	re.True(upsert)
	re.Equal(uint64(100), state.TxnSafePoint)
}

func TestMetaServiceGroupRoutingRevision(t *testing.T) {
	for _, tc := range []struct {
		name, hook, initialGroup, finalGroup string
		legacy, restoreGroup                 bool
	}{
		{name: "after-metadata", hook: txnSafePointMetadataHook, initialGroup: "group-a", finalGroup: "group-b"},
		{name: "after-report", hook: txnSafePointReportHook, initialGroup: "group-a", finalGroup: "group-b"},
		{name: "legacy-after-report", hook: txnSafePointReportHook, initialGroup: "group-a", finalGroup: "group-b", legacy: true},
		{name: "ABA", hook: txnSafePointReportHook, initialGroup: "group-a", finalGroup: "group-a", restoreGroup: true},
		{name: "unassigned-to-assigned", hook: txnSafePointMetadataHook, finalGroup: "group-b"},
		{name: "assigned-to-unassigned", hook: txnSafePointReportHook, initialGroup: "group-a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			groups := make(map[string]string)
			clients := make(map[string]*clientv3.Client)
			for _, group := range []string{"group-a", "group-b"} {
				client, _ := newRoutingTestBackend(t)
				groups[group] = strings.Join(client.Endpoints(), ",")
				clients[group] = client
			}
			opt := newGCStateManagerForTestOptions{metaServiceGroups: groups}
			opt.generateKeyspacesByCount(1)
			storage, _, manager := newRoutingTestManager(t, opt)
			assign := func(group string) {
				_, err := manager.keyspaceManager.UpdateKeyspaceConfig("ks1", []*keyspace.Mutation{{Op: keyspace.OpPut, Key: keyspace.MetaServiceGroupIDKey, Value: group}})
				re.NoError(err)
			}
			assign(tc.initialGroup)
			now := time.Now()
			_, err := manager.AdvanceTxnSafePoint(ctx, 1, 50, now)
			re.NoError(err)
			reportKey := keypath.CompatibleTiDBMinStartTSPrefix(1) + "tidb-routing"
			if tc.finalGroup == "" {
				re.NoError(storage.Save(reportKey, "100"))
			} else {
				putLeasedRoutingReport(t, clients[tc.finalGroup], reportKey)
			}
			checkRoutingConflictAndRetry(t, storage, manager, tc.hook, tc.legacy, now, func() {
				if tc.restoreGroup {
					assign("group-b")
				}
				assign(tc.finalGroup)
			}, nil)
		})
	}
}

func TestMetaServiceGroupConfigRevision(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		legacy, restore, initialAbsent bool
	}{
		{name: "replacement"},
		{name: "legacy-replacement", legacy: true},
		{name: "ABA", restore: true},
		{name: "initial-config-absent", initialAbsent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			storage, manager, original, _ := newMetaServiceGroupGCFixture(t)
			replacement, _ := newRoutingTestBackend(t)
			cfg := &config.Config{Keyspace: config.KeyspaceConfig{MetaServiceGroups: manager.metaServiceGroupManager.GetGroups()}}
			if !tc.initialAbsent {
				re.NoError(storage.SaveConfig(cfg))
			}
			now := time.Now()
			_, err := manager.AdvanceTxnSafePoint(ctx, 1, 50, now)
			re.NoError(err)
			if tc.legacy {
				// An existing worker barrier enables downgrade-compatible writes.
				re.NoError(storage.GetGCStateProvider().RunInGCStateTransaction(ctx, func(wb *endpoint.GCStateWriteBatch) error {
					return wb.SetGCBarrier(1, endpoint.NewGCBarrier(keypath.GCWorkerServiceSafePointID, 50, nil))
				}))
			}
			putLeasedRoutingReport(t, replacement, keypath.CompatibleTiDBMinStartTSPrefix(1)+"active-tidb")
			update := func(client *clientv3.Client) {
				cfg.Keyspace.MetaServiceGroups = map[string]string{"group1": strings.Join(client.Endpoints(), ",")}
				re.NoError(manager.metaServiceGroupManager.UpdateGroupsSafely(ctx, cfg.Keyspace.MetaServiceGroups, nil, func() error {
					return storage.SaveConfig(cfg)
				}, nil))
			}
			checkRoutingConflictAndRetry(t, storage, manager, txnSafePointReportHook, tc.legacy, now, func() {
				update(replacement)
				if tc.restore {
					update(original)
				}
			}, func() {
				if tc.restore {
					update(replacement)
				}
			})
			if tc.legacy {
				worker, err := storage.GetGCStateProvider().LoadGCBarrier(ctx, 1, keypath.GCWorkerServiceSafePointID)
				re.NoError(err)
				re.NotNil(worker)
				re.Equal(uint64(100), worker.BarrierTS)
			}
		})
	}
}

func TestMetaServiceGroupPersistedRouting(t *testing.T) {
	for _, invalid := range []string{"missing-keyspace-config", "missing-group", "empty-endpoints", "malformed-config", "stale-cache"} {
		t.Run(invalid, func(t *testing.T) {
			re := require.New(t)
			ctx := t.Context()
			storage, manager, _, _ := newMetaServiceGroupGCFixture(t)
			replacement, _ := newRoutingTestBackend(t)
			putLeasedRoutingReport(t, replacement, keypath.CompatibleTiDBMinStartTSPrefix(1)+"active-tidb")
			groups := map[string]string{"group1": strings.Join(replacement.Endpoints(), ",")}
			cfg := &config.Config{Keyspace: config.KeyspaceConfig{MetaServiceGroups: groups}}
			switch invalid {
			case "missing-keyspace-config":
				re.NoError(storage.Save(keypath.ConfigPath(), `{}`))
			case "missing-group":
				cfg.Keyspace.MetaServiceGroups = nil
				re.NoError(storage.SaveConfig(cfg))
			case "empty-endpoints":
				cfg.Keyspace.MetaServiceGroups = map[string]string{"group1": ""}
				re.NoError(storage.SaveConfig(cfg))
			case "malformed-config":
				re.NoError(storage.Save(keypath.ConfigPath(), `{`))
			case "stale-cache":
				re.NoError(storage.SaveConfig(cfg))
			}
			for _, legacy := range []bool{false, true} {
				_, _, err := advanceTestSafePoint(ctx, manager, 1, legacy, 200, time.Now())
				re.Error(err)
				requirePersistedRoutingSafePoint(t, storage.GetGCStateProvider(), 1, 0)
			}
			// Applying the persisted route resolves a stale cache; unchanged config is usable.
			cfg.Keyspace.MetaServiceGroups = groups
			re.NoError(manager.metaServiceGroupManager.UpdateGroupsSafely(ctx, groups, nil, func() error { return storage.SaveConfig(cfg) }, nil))
			result, err := manager.AdvanceTxnSafePoint(ctx, 1, 200, time.Now())
			re.NoError(err)
			re.Equal(uint64(100), result.NewTxnSafePoint)
		})
	}
}

func TestTxnSafePointRoutingRevisionScopes(t *testing.T) {
	t.Run("direct-null-without-keyspace-manager", func(t *testing.T) {
		re := require.New(t)
		client, _ := newRoutingTestBackend(t)
		storage := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil)
		manager := NewGCStateManager(storage.GetGCStateProvider(), config.PDServerConfig{}, nil, nil, nil, 0)
		defer manager.CloseBarrierMetrics()
		re.NoError(storage.Save(keypath.CompatibleTiDBMinStartTSPrefix(constant.NullKeyspaceID)+"tidb-local", "100"))
		for _, id := range []uint32{constant.NullKeyspaceID, constant.ValidKeyspaceIDMask + 1} {
			result, err := manager.AdvanceTxnSafePoint(t.Context(), id, 200, time.Now())
			re.NoError(err)
			re.Equal(uint64(100), result.NewTxnSafePoint)
			minimum, _, err := manager.CompatibleUpdateServiceGCSafePoint(t.Context(), id, keypath.GCWorkerServiceSafePointID, 200, math.MaxInt64, time.Now())
			re.NoError(err)
			re.Equal(uint64(100), minimum.SafePoint)
		}
	})
	t.Run("legacy-unified-guards-source-keyspace", func(t *testing.T) {
		re := require.New(t)
		opt := newGCStateManagerForTestOptions{}
		opt.generateKeyspacesByCount(1)
		opt.specifyInitialKeyspaces[0].Config[keyspace.GCManagementType] = keyspace.UnifiedGC
		storage, provider, manager := newRoutingTestManager(t, opt)
		now := time.Now()
		_, err := manager.AdvanceTxnSafePoint(t.Context(), constant.NullKeyspaceID, 50, now)
		re.NoError(err)
		re.NoError(storage.Save(keypath.CompatibleTiDBMinStartTSPrefix(constant.NullKeyspaceID)+"tidb-local", "100"))
		re.NoError(storage.Save(keypath.CompatibleTiDBMinStartTSPrefix(1)+"wrong-scope", "20"))
		beforeRevision, err := storage.Load(keypath.GCStateRevisionPath())
		re.NoError(err)
		mutated := false
		re.NoError(failpoint.EnableCall(txnSafePointReportHook, func() {
			mutated = true
			_, err := manager.keyspaceManager.UpdateKeyspaceConfig("ks1", []*keyspace.Mutation{{Op: keyspace.OpPut, Key: "unrelated", Value: "updated"}})
			re.NoError(err)
		}))
		defer func() { re.NoError(failpoint.Disable(txnSafePointReportHook)) }()
		_, updated, err := manager.CompatibleUpdateServiceGCSafePoint(t.Context(), 1, keypath.GCWorkerServiceSafePointID, 200, math.MaxInt64, now)
		re.True(mutated)
		re.False(updated)
		re.True(pingcaperrors.ErrorEqual(err, errs.ErrEtcdTxnConflict), "%v", err)
		re.NoError(failpoint.Disable(txnSafePointReportHook))
		requirePersistedRoutingSafePoint(t, provider, constant.NullKeyspaceID, 50)
		revision, err := storage.Load(keypath.GCStateRevisionPath())
		re.NoError(err)
		re.Equal(beforeRevision, revision)
		minimum, updated, err := manager.CompatibleUpdateServiceGCSafePoint(t.Context(), 1, keypath.GCWorkerServiceSafePointID, 200, math.MaxInt64, now)
		re.NoError(err)
		re.True(updated)
		re.Equal(uint64(100), minimum.SafePoint)
		safePoint, err := provider.LoadTxnSafePoint(t.Context(), 1)
		re.NoError(err)
		re.Zero(safePoint, "the redirected request must only write unified GC state")
	})
}
