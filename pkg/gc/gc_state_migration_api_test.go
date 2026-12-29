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
	"math"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pingcaperrors "github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/utils/keypath"
)

func TestGCMigrationFirstGCOperation(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()
	const count = 5
	manager, destination, source, cutoff := newDefaultGCMigrationFixture(t, count)
	now := time.Now()

	_, err := manager.SetGCBarrier(t.Context(), 1, "cdc", 80, time.Hour, now)
	re.ErrorIs(err, errs.ErrGCBarrierTSBehindTxnSafePoint)

	_, gcSafePoint, err := manager.AdvanceGCSafePoint(t.Context(), 2, 80)
	re.NoError(err)
	re.Equal(uint64(80), gcSafePoint)

	_, err = manager.AdvanceTxnSafePoint(t.Context(), 3, 80, now)
	re.ErrorIs(err, errs.ErrDecreasingTxnSafePoint)

	pin, _, err := manager.CompatibleUpdateServiceGCSafePoint(t.Context(), 4, "cdc", 0, 0, now)
	re.NoError(err)
	re.Equal(uint64(104), pin.SafePoint)

	state, _, err := manager.GetGCStateWithGlobalGCBarriers(ctx, 5, false)
	re.NoError(err)
	re.Equal(uint64(105), state.TxnSafePoint)

	for i := 1; i <= count; i++ {
		resp, err := destination.Get(ctx, keypath.TxnSafePointPath(uint32(i)))
		re.NoError(err)
		re.Len(resp.Kvs, 1)
		re.Greater(resp.Kvs[0].ModRevision, cutoff)
		re.Equal(strconv.Itoa(100+i), string(resp.Kvs[0].Value))
	}
	// A new GC leader must serve the initialized T without consulting the old source.
	putMigrationValue(t, ctx, source, keypath.TxnSafePointPath(1), "invalid")
	t.Cleanup(manager.OnNodeBecomesLeader())
	requireGCStateTxnSafePoint(t, ctx, manager, 1, 101)
}

func TestGCMigrationRejectsInvalidBarrierID(t *testing.T) {
	re := require.New(t)
	manager, destination, source, cutoff := newDefaultGCMigrationFixture(t, 1)
	group, _ := recordMigrationSourceGroups(t, manager, destination, source)
	txn, revision := readLocalTxnSafePoint(t, manager, 1)
	re.Less(revision, cutoff)
	now := time.Now()

	_, err := manager.SetGCBarrier(t.Context(), 1, "", 200, time.Hour, now)
	re.ErrorIs(err, errs.ErrInvalidArgument)
	_, err = manager.SetGCBarrier(t.Context(), 1, keypath.GCWorkerServiceSafePointID, 200, time.Hour, now)
	re.ErrorIs(err, errs.ErrReservedGCBarrierID)
	for _, ttl := range []int64{1, 0} {
		_, _, err = manager.CompatibleUpdateServiceGCSafePoint(t.Context(), 1, "", 200, ttl, now)
		re.ErrorIs(err, errs.ErrInvalidArgument)
	}
	// TTL and keyspace errors retain precedence over barrier ID validation.
	_, err = manager.SetGCBarrier(t.Context(), 2, keypath.GCWorkerServiceSafePointID, 200, 0, now)
	re.ErrorIs(err, errs.ErrInvalidArgument)
	_, err = manager.SetGCBarrier(t.Context(), 2, keypath.GCWorkerServiceSafePointID, 200, time.Hour, now)
	re.ErrorIs(err, errs.ErrKeyspaceNotFound)

	re.Empty(group.requests)
	afterTxn, afterRevision := readLocalTxnSafePoint(t, manager, 1)
	re.Equal(txn, afterTxn)
	re.Equal(revision, afterRevision)
}

func TestGCMigrationFirstWatch(t *testing.T) {
	re := require.New(t)
	const modeFlag = "github.com/tikv/pd/pkg/versioninfo/kerneltype/mockNextGenBuildFlag"
	re.NoError(failpoint.Enable(modeFlag, "return(true)"))
	t.Cleanup(func() { re.NoError(failpoint.Disable(modeFlag)) })
	manager, _, source, cutoff := newDefaultGCMigrationFixture(t, 1)
	// A keyspace allocated after the cutoff has no old T to inherit.
	id := uint32(2)
	_, err := manager.keyspaceManager.CreateKeyspaceByID(&keyspace.CreateKeyspaceByIDRequest{
		ID: &id, Name: "new-tenant", CreateTime: time.Now().Unix(),
		Config: map[string]string{keyspace.GCManagementType: keyspace.KeyspaceLevelGC},
	})
	re.NoError(err)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	putMigrationValue(t, ctx, source, keypath.TxnSafePointPath(id), "invalid")

	startIndexedGCMigrationWatch(t, manager)
	watcher, err := manager.WatchGCStates(ctx, false)
	re.NoError(err)
	defer watcher.Close()
	initial := make(map[uint32]uint64)
	for {
		batch, err := watcher.RecvBatch(32)
		re.NoError(err)
		for _, change := range batch {
			state := mustUpsert(t, change)
			initial[state.KeyspaceID] = state.TxnSafePoint
		}
		_, gotOld := initial[1]
		_, gotNew := initial[id]
		if gotOld && gotNew {
			break
		}
	}
	re.Equal(uint64(101), initial[1])
	re.Zero(initial[id])
	ts, rev := readLocalTxnSafePoint(t, manager, id)
	re.Zero(ts)
	re.Greater(rev, cutoff)
}

func TestGCMigrationWatchSkipsInvalidKeyspaces(t *testing.T) {
	re := require.New(t)
	const (
		badLegacyT uint32 = iota + 1
		emptyLocalT
		badLocalT
		badLocalG
		gAboveCandidates
		gAboveVerifiedT
		invalidGroup
		unknownGroup
		healthy
	)
	m, dest, source, _ := newDefaultGCMigrationFixture(t, int(healthy))
	putMigrationValue(t, t.Context(), source, keypath.TxnSafePointPath(badLegacyT), "invalid")
	putMigrationValue(t, t.Context(), dest, keypath.TxnSafePointPath(emptyLocalT), "")
	putMigrationValue(t, t.Context(), dest, keypath.TxnSafePointPath(badLocalT), "invalid")
	putMigrationValue(t, t.Context(), dest, keypath.GCSafePointPath(badLocalG), "invalid")
	putMigrationValue(t, t.Context(), dest, keypath.GCSafePointPath(gAboveCandidates), `{"safe_point":150}`)
	// Writing T after the cutoff exercises validation of an already verified keyspace.
	putMigrationValue(t, t.Context(), dest, keypath.TxnSafePointPath(gAboveVerifiedT), "110")
	putMigrationValue(t, t.Context(), dest, keypath.GCSafePointPath(gAboveVerifiedT), `{"safe_point":150}`)
	setKeyspaceConfigField(t, dest, invalidGroup, keyspace.MetaServiceGroupIDKey, "bad/group")
	setKeyspaceConfigField(t, dest, unknownGroup, keyspace.MetaServiceGroupIDKey, "missing")

	// Each failed keyspace still reports the underlying error to its own readers.
	failures := map[uint32]struct {
		message string
		cause   error
	}{
		badLegacyT:       {`invalid transaction safe point for keyspace 1 in meta-service group "group1"`, strconv.ErrSyntax},
		emptyLocalT:      {"empty transaction safe point", nil},
		badLocalT:        {"invalid syntax", nil},
		badLocalG:        {"invalid character", errs.ErrJSONUnmarshal},
		gAboveCandidates: {"exceeds selected transaction safe point", nil},
		gAboveVerifiedT:  {"exceeds transaction safe point", nil},
		invalidGroup:     {"invalid meta-service group", nil},
		unknownGroup:     {"unknown meta-service group", errs.ErrUnknownMetaServiceGroup},
	}
	skipped := make([]uint32, 0, len(failures))
	for id, failure := range failures {
		skipped = append(skipped, id)
		_, err := m.GetGCState(t.Context(), id, true)
		re.ErrorContains(err, failure.message, "keyspace %d", id)
		if failure.cause != nil {
			re.ErrorIs(err, failure.cause)
		}
	}
	startIndexedGCMigrationWatch(t, m)
	requireMigratedGCWatchUpdates(t, m, healthy, skipped...)
}

func requireMigratedGCWatchUpdates(t *testing.T, m *GCStateManager, healthy uint32, skipped ...uint32) {
	t.Helper()
	re := require.New(t)
	_, _, err := m.AdvanceGCSafePoint(t.Context(), healthy, 80)
	re.NoError(err)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	watcher, err := m.WatchGCStates(ctx, false)
	re.NoError(err)
	defer watcher.Close()
	requireMigratedGCWatchState(t, watcher, healthy, 80, skipped...)
	_, _, err = m.AdvanceGCSafePoint(t.Context(), healthy, 90)
	re.NoError(err)
	requireMigratedGCWatchState(t, watcher, healthy, 90, skipped...)
}

func requireMigratedGCWatchState(t *testing.T, watcher *GCStateWatcher, id uint32, wantG uint64, skipped ...uint32) {
	t.Helper()
	re := require.New(t)
	for {
		changes, err := watcher.RecvBatch(1)
		re.NoError(err)
		state := mustUpsert(t, changes[0])
		re.NotContains(skipped, state.KeyspaceID)
		if state.KeyspaceID == id {
			re.Equal(uint64(100+id), state.TxnSafePoint)
			re.Equal(wantG, state.GCSafePoint)
			return
		}
	}
}

func requireOnlySecondMigrationScopeCached(t *testing.T, m *GCStateManager) gcStateCacheEntry {
	t.Helper()
	_, ok := m.gcStateCache.load(1)
	require.False(t, ok)
	cached, ok := m.gcStateCache.load(2)
	require.True(t, ok)
	require.Equal(t, uint64(102), cached.TxnSafePoint)
	return cached
}

func TestGCMigrationWithInvalidSource(t *testing.T) {
	re := require.New(t)
	const failing, healthy uint32 = 1, 2
	m, _, source, _ := newDefaultGCMigrationFixture(t, 2)
	putMigrationValue(t, t.Context(), source, keypath.TxnSafePointPath(failing), "invalid")
	requireGCStateTxnSafePoint(t, t.Context(), m, healthy, 102)

	// A scan fails before visiting the healthy keyspace and must retain its cached value.
	for _, exclude := range []bool{false, true} {
		states, err := m.GetAllKeyspacesGCStates(t.Context(), exclude)
		re.ErrorContains(err, "invalid transaction safe point")
		re.Nil(states)
		requireOnlySecondMigrationScopeCached(t, m)
	}

	t.Cleanup(startSingleWorkerWarmup(m))
	gcWarmupWait(t, m.activeGeneration.Load().warmup.done)
	requireOnlySecondMigrationScopeCached(t, m)
	_, err := m.GetGCState(t.Context(), failing, true)
	var parseErr *strconv.NumError
	re.ErrorAs(err, &parseErr)
	re.Same(parseErr, pingcaperrors.Cause(err))

	putMigrationValue(t, t.Context(), source, keypath.TxnSafePointPath(failing), "101")
	requireGCStateTxnSafePoint(t, t.Context(), m, failing, 101)
}

func TestGCMigrationWatchAndWarmupKeepUnifiedScopeErrors(t *testing.T) {
	re := require.New(t)
	m, dest, _, _ := newDefaultGCMigrationFixture(t, 1)
	key := keypath.TxnSafePointPath(constant.NullKeyspaceID)
	putMigrationValue(t, t.Context(), dest, key, "invalid")
	stopWatch := startIndexedGCMigrationWatch(t, m)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	watcher, err := m.WatchGCStates(ctx, false)
	re.NoError(err)
	defer watcher.Close()
	_, err = watcher.RecvBatch(1)
	re.ErrorContains(err, "invalid syntax")

	stopWatch()
	t.Cleanup(startSingleWorkerWarmup(m))
	// One worker visits the unified scope first. Once tenant 1 is cached the
	// first read of the malformed unified record has already failed.
	re.Eventually(func() bool {
		_, ok := m.gcStateCache.load(1)
		return ok
	}, 5*time.Second, 10*time.Millisecond)
	putMigrationValue(t, t.Context(), dest, key, "120")
	gcWarmupWait(t, m.activeGeneration.Load().warmup.done)
	cached, ok := m.gcStateCache.load(constant.NullKeyspaceID)
	re.True(ok)
	re.Equal(uint64(120), cached.TxnSafePoint)
}

func TestGCMigrationWatchAndWarmupSkipUnavailableSource(t *testing.T) {
	re := require.New(t)
	const pending, migrated uint32 = 1, 2
	m, dest, source, cutoff := newDefaultGCMigrationFixture(t, 2)
	_, _, err := m.AdvanceGCSafePoint(t.Context(), migrated, 80)
	re.NoError(err)
	group, _ := recordMigrationSourceGroups(t, m, dest, source)
	var unavailable atomic.Bool
	unavailable.Store(true)
	group.beforeRead = func() error {
		if unavailable.Load() {
			return context.DeadlineExceeded
		}
		return nil
	}

	// Start the leader with a cold cache while only the external source is down.
	t.Cleanup(startSingleWorkerWarmup(m))
	gcWarmupWait(t, m.activeGeneration.Load().warmup.finished)
	cached := requireOnlySecondMigrationScopeCached(t, m)
	re.Equal(uint64(80), cached.GCSafePoint)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	watcher, err := m.WatchGCStates(ctx, false)
	re.NoError(err)
	defer watcher.Close()
	requireMigratedGCWatchState(t, watcher, migrated, 80, pending)
	_, _, err = m.AdvanceGCSafePoint(t.Context(), migrated, 90)
	re.NoError(err)
	requireMigratedGCWatchState(t, watcher, migrated, 90, pending)

	_, err = m.GetGCState(t.Context(), pending, true)
	re.ErrorIs(err, context.DeadlineExceeded)
	re.ErrorContains(err, `read meta-service group "group1"`)
	re.NoError(ctx.Err())
	value, revision := readLocalTxnSafePoint(t, m, pending)
	re.Equal(uint64(10), value)
	re.LessOrEqual(revision, cutoff)

	unavailable.Store(false)
	requireGCStateTxnSafePoint(t, t.Context(), m, pending, 101)
	value, revision = readLocalTxnSafePoint(t, m, pending)
	re.Equal(uint64(101), value)
	re.Greater(revision, cutoff)
	_, _, err = m.AdvanceGCSafePoint(t.Context(), pending, 70)
	re.NoError(err)
	requireMigratedGCWatchState(t, watcher, pending, 70)
}

func TestGCMigrationWatchAndWarmupSkipKeyspacesWithInvalidGroupConfig(t *testing.T) {
	re := require.New(t)
	const pending, migrated uint32 = 1, 2
	m, dest, _, cutoff := newDefaultGCMigrationFixture(t, 2)
	_, err := m.GetGCState(t.Context(), migrated, true)
	re.NoError(err)
	putMigrationValue(t, t.Context(), dest, keypath.ConfigPath(), "{")
	_, err = m.GetGCState(t.Context(), pending, true)
	re.ErrorIs(err, errs.ErrJSONUnmarshal)
	stopWatch := startIndexedGCMigrationWatch(t, m)
	requireMigratedGCWatchUpdates(t, m, migrated, pending)

	// A new generation clears the cache. Only the migrated tenant can reload locally.
	stopWatch()
	t.Cleanup(startSingleWorkerWarmup(m))
	gcWarmupWait(t, m.activeGeneration.Load().warmup.done)
	requireOnlySecondMigrationScopeCached(t, m)
	ts, rev := readLocalTxnSafePoint(t, m, pending)
	re.Equal(uint64(10), ts)
	re.LessOrEqual(rev, cutoff)
}

func TestGCMigrationWarmupAndReenabledTenant(t *testing.T) {
	re := require.New(t)
	manager, _, _, cutoff := newDefaultGCMigrationFixture(t, 2)
	now := time.Now()
	_, err := manager.keyspaceManager.UpdateKeyspaceStateByID(2, keyspacepb.KeyspaceState_DISABLED, now.Unix())
	re.NoError(err)
	t.Cleanup(startSingleWorkerWarmup(manager))
	gcWarmupWait(t, manager.activeGeneration.Load().warmup.done)
	states, err := manager.GetAllKeyspacesGCStates(t.Context(), true)
	re.NoError(err)
	re.Equal(uint64(101), states[1].TxnSafePoint)
	re.NotContains(states, uint32(2))
	txn, rev := readLocalTxnSafePoint(t, manager, 2)
	re.Equal(uint64(10), txn)
	re.LessOrEqual(rev, cutoff)

	// Re-enabling a preexisting tenant changes its metadata's ModRevision.
	// Its first legacy gc_worker request must still inherit the frozen T.
	_, err = manager.keyspaceManager.UpdateKeyspaceStateByID(2, keyspacepb.KeyspaceState_ENABLED, now.Unix())
	re.NoError(err)
	pin, changed, err := manager.CompatibleUpdateServiceGCSafePoint(t.Context(), 2, keypath.GCWorkerServiceSafePointID, 102, math.MaxInt64, now)
	re.NoError(err)
	re.False(changed)
	re.Equal(uint64(102), pin.SafePoint)
	txn, rev = readLocalTxnSafePoint(t, manager, 2)
	re.Equal(uint64(102), txn)
	re.Greater(rev, cutoff)
}
