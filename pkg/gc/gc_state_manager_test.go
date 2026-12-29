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

package gc

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sasha-s/go-deadlock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/goleak"
	"go.uber.org/zap/zapcore"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/id"
	"github.com/tikv/pd/pkg/keyspace"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/pkg/versioninfo/kerneltype"
	"github.com/tikv/pd/server/config"
)

func TestMain(m *testing.M) {
	// Deadlock detection stays enabled, but pooled timers cannot cross synctest
	// bubble boundaries. Set this once before any tests start acquiring locks.
	deadlock.Opts.TimerPool = deadlock.TimerPoolDisabled
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

type gcStateManagerTestSuite struct {
	suite.Suite

	storage  *endpoint.StorageEndpoint
	provider endpoint.GCStateProvider
	manager  *GCStateManager
	clean    func()
	cancel   context.CancelFunc

	keyspacePresets struct {
		// A set of shortcuts for different kinds of keyspaces. Initialized in SetupTest.
		// Tests are suggested to iterate over all these possibilities.

		// All valid keyspaces.
		all []uint32
		// Subset of `all` that can manage their own GC. Includes NullKeyspace and keyspaces configured keyspace-level GC.
		manageable []uint32
		// all - manageable.
		unmanageable []uint32
		// Subset of `all` that uses unified GC (equals to unmanageable + NullKeyspace).
		unifiedGC []uint32
		// A set of not existing keyspace IDs. GC methods are mostly expected to fail on them.
		notExisting []uint32
		// A set of different keyspaceIDs that are expected to be regarded the same as NullKeyspaceID (0xffffffff).
		// NullKeyspaceID is included.
		nullSynonyms []uint32
	}
}

func TestGCStateManager(t *testing.T) {
	suite.Run(t, new(gcStateManagerTestSuite))
}

type newGCStateManagerForTestOptions struct {
	// Nil for generating initial keyspaces by the default preset
	// Non-nil (including empty) for generating specified keyspaces
	specifyInitialKeyspaces []*keyspace.CreateKeyspaceByIDRequest
	serverNodes             int
	etcdServerCfgModifier   func(cfg *embed.Config)
	etcdClientCfgModifier   etcdutil.CreateEtcdClientOpt
	useNextGenGC            bool
	warmupConcurrency       int
	beforeLeader            func(*clientv3.Client)
	metaServiceGroups       map[string]string
}

func (opt *newGCStateManagerForTestOptions) generateKeyspacesByCount(count int) {
	createTime := time.Now().Unix()
	for i := range count {
		id := new(uint32)
		*id = uint32(i + 1)
		opt.specifyInitialKeyspaces = append(opt.specifyInitialKeyspaces, &keyspace.CreateKeyspaceByIDRequest{
			ID:         id,
			Name:       fmt.Sprintf("ks%d", *id),
			Config:     map[string]string{keyspace.GCManagementType: keyspace.KeyspaceLevelGC},
			CreateTime: createTime,
		})
	}
}

func newGCStateManagerForTest(t testing.TB, opt newGCStateManagerForTestOptions) (storage *endpoint.StorageEndpoint, provider endpoint.GCStateProvider, gcStateManager *GCStateManager, clean func(), cancel context.CancelFunc) {
	cfg := config.NewConfig()
	re := require.New(t)
	re.NoError(cfg.Adjust(nil, false))

	var etcdClusterOpt etcdutil.TestEtcdClusterOptions
	etcdClusterOpt.ServerCfgModifier = opt.etcdServerCfgModifier
	etcdClusterOpt.ClientCfgModifier = opt.etcdClientCfgModifier

	numNodes := opt.serverNodes
	if numNodes <= 0 {
		numNodes = 1
	}
	_, client, closeEtcd := etcdutil.NewTestEtcdCluster(t, numNodes, &etcdClusterOpt)
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		// The caller only takes ownership after setup succeeds.
		if clean == nil {
			cancel()
			closeEtcd()
		}
	}()
	kvBase := kv.NewEtcdKVBase(client)

	// Simulate a member which id.Allocator may need to check.
	err := kvBase.Save(keypath.ElectionPath(nil), "member1")
	re.NoError(err)

	s := endpoint.NewStorageEndpoint(kvBase, nil)
	allocator := id.NewAllocator(&id.AllocatorParams{
		Client: client,
		Label:  id.KeyspaceLabel,
		Member: "member1",
		Step:   keyspace.AllocStep,
	})
	kgm := keyspace.NewKeyspaceGroupManager(ctx, s, client)
	var mgm *keyspace.MetaServiceGroupManager
	if len(opt.metaServiceGroups) > 0 {
		mgm = keyspace.NewMetaServiceGroupManager(s, opt.metaServiceGroups, nil)
		t.Cleanup(func() { re.NoError(mgm.Close()) })
		for groupID := range opt.metaServiceGroups {
			enabled := true
			re.NoError(mgm.PatchStatus(ctx, groupID, &keyspace.MetaServiceGroupStatusPatch{Enabled: &enabled}))
		}
	}
	keyspaceManager := keyspace.NewKeyspaceManager(ctx, s, mockcluster.NewCluster(ctx, config.NewPersistOptions(cfg)), allocator, &config.KeyspaceConfig{}, kgm, mgm)
	err = kgm.Bootstrap(ctx)
	re.NoError(err)
	err = keyspaceManager.Bootstrap()
	re.NoError(err)

	// The bootstrap keyspace (DefaultKeyspaceID or SystemKeyspaceID) exists automatically after bootstrapping.
	if opt.specifyInitialKeyspaces == nil {
		for keyspaceID := uint32(1); keyspaceID <= 4; keyspaceID++ {
			req := &keyspace.CreateKeyspaceByIDRequest{
				ID:         new(keyspaceID),
				Name:       fmt.Sprintf("ks%d", keyspaceID),
				CreateTime: time.Now().Unix(),
			}
			var meta *keyspacepb.KeyspaceMeta
			if keyspaceID == 2 {
				req.Config = map[string]string{keyspace.GCManagementType: keyspace.KeyspaceLevelGC}
				meta, err = createHistoricalGCKeyspaceByID(t, s, keyspaceManager, req)
			} else {
				meta, err = keyspaceManager.CreateKeyspaceByID(req)
			}
			re.NoError(err)
			if keyspaceID == 4 {
				_, err = keyspaceManager.UpdateKeyspaceState(req.Name, keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
				re.NoError(err)
			}
			re.Equal(keyspaceID, meta.GetId())
		}
	} else {
		for _, req := range opt.specifyInitialKeyspaces {
			_, err := createHistoricalGCKeyspaceByID(t, s, keyspaceManager, req)
			re.NoError(err)
		}
	}

	if opt.beforeLeader != nil {
		opt.beforeLeader(client)
	}
	var gcClient *clientv3.Client
	var cutoff int64
	if opt.useNextGenGC {
		gcClient = client
		cutoff, err = LoadMigrationCutoff(ctx, client)
		re.NoError(err)
	}
	cfg.PDServerCfg.GCStateCacheWarmupConcurrency = opt.warmupConcurrency
	gcStateManager = NewGCStateManager(s.GetGCStateProvider(), cfg.PDServerCfg, keyspaceManager, mgm, gcClient, cutoff)
	t.Cleanup(gcStateManager.CloseBarrierMetrics)
	stopGCStateManager := gcStateManager.OnNodeBecomesLeader()
	clean = func() {
		stopGCStateManager()
		closeEtcd()
	}

	return s, s.GetGCStateProvider(), gcStateManager, clean, cancel
}

func gcTestTS(physicalMillis int64) uint64 {
	return tsoutil.ComposeTS(physicalMillis, 0)
}

func setTestTSOWindow(t testing.TB, storage *endpoint.StorageEndpoint, physicalMillis int64) {
	t.Helper()
	window := typeutil.Uint64ToBytes(uint64(time.UnixMilli(physicalMillis).UnixNano()))
	require.NoError(t, storage.Save(keypath.TimestampPath(constant.DefaultKeyspaceGroupID), string(window)))
}

// createHistoricalGCKeyspaceByID preserves mixed-mode fixtures without weakening public creation.
func createHistoricalGCKeyspaceByID(t testing.TB, storage endpoint.KeyspaceStorage, manager *keyspace.Manager, req *keyspace.CreateKeyspaceByIDRequest) (*keyspacepb.KeyspaceMeta, error) {
	t.Helper()
	original := req.Config
	requestCopy := *req
	requestCopy.Config = maps.Clone(original)
	delete(requestCopy.Config, keyspace.GCManagementType)
	delete(requestCopy.Config, "safe_point_version")
	meta, err := manager.CreateKeyspaceByID(&requestCopy)
	if err != nil {
		return nil, err
	}
	if mode, ok := original[keyspace.GCManagementType]; ok {
		meta.Config[keyspace.GCManagementType] = mode
	}
	if legacy, ok := original["safe_point_version"]; ok {
		if _, present := original[keyspace.GCManagementType]; !present {
			delete(meta.Config, keyspace.GCManagementType)
		}
		meta.Config["safe_point_version"] = legacy
	}
	err = storage.RunInTxn(t.Context(), func(txn kv.Txn) error { return storage.SaveKeyspaceMeta(txn, meta) })
	return meta, err
}

// persistHistoricalGCKeyspace models metadata written before GC mode validation.
func persistHistoricalGCKeyspace(t testing.TB, storage endpoint.KeyspaceStorage, meta *keyspacepb.KeyspaceMeta) {
	t.Helper()
	require.NoError(t, storage.RunInTxn(context.Background(), func(txn kv.Txn) error {
		if err := storage.SaveKeyspaceID(txn, meta.GetId(), meta.Name); err != nil {
			return err
		}
		return storage.SaveKeyspaceMeta(txn, meta)
	}))
}

func TestLegacyGCModeRouting(t *testing.T) {
	storage, _, m, clean, cancel := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{specifyInitialKeyspaces: []*keyspace.CreateKeyspaceByIDRequest{}})
	defer clean()
	defer cancel()
	meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42}, Name: "legacy", State: keyspacepb.KeyspaceState_ENABLED, Config: map[string]string{"safe_point_version": "v2"}}
	persistHistoricalGCKeyspace(t, storage, meta)
	// Historical v2 paths must be reused without copying or changing unified state.
	provider := storage.GetGCStateProvider()
	require.NoError(t, provider.RunInGCStateTransaction(t.Context(), func(wb *endpoint.GCStateWriteBatch) error {
		if err := wb.SetTxnSafePoint(constant.NullKeyspaceID, 100); err != nil {
			return err
		}
		if err := wb.SetGCSafePoint(constant.NullKeyspaceID, 90); err != nil {
			return err
		}
		if err := wb.SetGCBarrier(constant.NullKeyspaceID, endpoint.NewGCBarrier("unified-barrier", 120, nil)); err != nil {
			return err
		}
		if err := wb.SetTxnSafePoint(42, 20); err != nil {
			return err
		}
		if err := wb.SetGCSafePoint(42, 15); err != nil {
			return err
		}
		return wb.SetGCBarrier(42, endpoint.NewGCBarrier("legacy-barrier", 25, nil))
	}))
	state, err := m.GetGCState(context.Background(), 42, false)
	require.NoError(t, err)
	require.Equal(t, uint64(20), state.TxnSafePoint)
	require.Equal(t, uint64(15), state.GCSafePoint)
	require.Len(t, state.GCBarriers, 1)
	require.Equal(t, "legacy-barrier", state.GCBarriers[0].BarrierID)

	for _, exclude := range []bool{false, true} {
		states, err := m.GetAllKeyspacesGCStates(context.Background(), exclude)
		require.NoError(t, err)
		require.True(t, states[42].IsKeyspaceLevel)
		require.Equal(t, uint64(20), states[42].TxnSafePoint)
		if !exclude {
			require.Len(t, states[42].GCBarriers, 1)
		}
	}
	scope, _, source, err := m.loadTxnSafePointKeyspace(context.Background(), 42, true)
	require.NoError(t, err)
	require.Equal(t, uint32(42), scope)
	require.Equal(t, uint32(42), source.sourceID)
	result, err := m.AdvanceTxnSafePoint(t.Context(), 42, 22, time.Now())
	require.NoError(t, err)
	require.Equal(t, uint64(22), result.NewTxnSafePoint)
	unified, err := m.GetGCState(context.Background(), constant.NullKeyspaceID, false)
	require.NoError(t, err)
	require.Equal(t, uint64(100), unified.TxnSafePoint)
	require.Equal(t, uint64(90), unified.GCSafePoint)
	require.Len(t, unified.GCBarriers, 1)
	require.Equal(t, "unified-barrier", unified.GCBarriers[0].BarrierID)

	// A legacy keyspace without state keeps the existing zero/empty defaults.
	meta.Keyspace = &keyspacepb.KeyspaceMeta_Id{Id: 43}
	meta.Name = "legacy-empty"
	persistHistoricalGCKeyspace(t, storage, meta)
	empty, err := m.GetGCState(context.Background(), 43, false)
	require.NoError(t, err)
	require.True(t, empty.IsKeyspaceLevel)
	require.Zero(t, empty.TxnSafePoint)
	require.Zero(t, empty.GCSafePoint)
	require.Empty(t, empty.GCBarriers)
}

func TestGCNormalizationRejectsStaleMetadataRevision(t *testing.T) {
	for _, legacy := range []string{"v1", "v2"} {
		t.Run(legacy, func(t *testing.T) {
			storage, _, m, clean, cancel := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{specifyInitialKeyspaces: []*keyspace.CreateKeyspaceByIDRequest{}})
			defer clean()
			defer cancel()
			meta := &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42}, Name: "legacy", State: keyspacepb.KeyspaceState_ENABLED, Config: map[string]string{"safe_point_version": legacy}}
			persistHistoricalGCKeyspace(t, storage, meta)
			scope, _, source, err := m.loadTxnSafePointKeyspace(context.Background(), 42, true)
			require.NoError(t, err)
			require.Equal(t, uint32(42), source.sourceID)
			if legacy == "v1" {
				require.Equal(t, constant.NullKeyspaceID, scope)
			} else {
				require.Equal(t, uint32(42), scope)
			}
			// Normalize metadata while the GC transaction is in flight, after scope selection.
			hook := "github.com/tikv/pd/pkg/gc/txnSafePointMinStartTSLoaded"
			mutated := false
			require.NoError(t, failpoint.EnableCall(hook, func() {
				mutated = true
				_, err := m.keyspaceManager.UpdateKeyspaceConfig("legacy", []*keyspace.Mutation{{Op: keyspace.OpPut, Key: "unrelated", Value: "value"}})
				require.NoError(t, err)
			}))
			defer func() { require.NoError(t, failpoint.Disable(hook)) }()
			_, updated, err := m.CompatibleUpdateServiceGCSafePoint(t.Context(), 42, keypath.GCWorkerServiceSafePointID, 100, math.MaxInt64, time.Now())
			require.True(t, mutated)
			require.False(t, updated)
			require.ErrorIs(t, err, errs.ErrEtcdTxnConflict)
			require.NoError(t, failpoint.Disable(hook))
			_, revision, err := m.keyspaceManager.LoadKeyspaceByIDWithRevision(context.Background(), 42)
			require.NoError(t, err)
			require.Greater(t, revision, source.revision)
			current, err := m.gcMetaStorage.LoadTxnSafePoint(t.Context(), scope)
			require.NoError(t, err)
			require.Zero(t, current)
			_, updated, err = m.CompatibleUpdateServiceGCSafePoint(t.Context(), 42, keypath.GCWorkerServiceSafePointID, 100, math.MaxInt64, time.Now())
			require.NoError(t, err)
			require.True(t, updated)
			current, err = m.gcMetaStorage.LoadTxnSafePoint(t.Context(), scope)
			require.NoError(t, err)
			require.Equal(t, uint64(100), current)
		})
	}
}

func (s *gcStateManagerTestSuite) SetupTest() {
	s.storage, s.provider, s.manager, s.clean, s.cancel = newGCStateManagerForTest(s.T(), newGCStateManagerForTestOptions{})
	setTestTSOWindow(s.T(), s.storage, 1)

	bootstrapKeyspaceID := keyspace.GetBootstrapKeyspaceID()
	s.keyspacePresets.all = []uint32{constant.NullKeyspaceID, bootstrapKeyspaceID, 1, 2, 3}

	// In NextGen builds, bootstrapKeyspaceID is SystemKeyspaceID (0xFFFFFE) with KeyspaceLevelGC config, so it's manageable.
	// In Classic builds, bootstrapKeyspaceID is DefaultKeyspaceID (0) without KeyspaceLevelGC config, so it's unmanageable.
	if kerneltype.IsNextGen() {
		// NextGen: all keyspaces default to KeyspaceLevelGC
		s.keyspacePresets.manageable = []uint32{constant.NullKeyspaceID, bootstrapKeyspaceID, 1, 2, 3}
		s.keyspacePresets.unmanageable = []uint32{}
		s.keyspacePresets.unifiedGC = []uint32{} // NextGen has no unified GC
	} else {
		s.keyspacePresets.manageable = []uint32{constant.NullKeyspaceID, 2}
		s.keyspacePresets.unmanageable = []uint32{bootstrapKeyspaceID, 1, 3}
		s.keyspacePresets.unifiedGC = []uint32{constant.NullKeyspaceID, bootstrapKeyspaceID, 1, 3}
	}
	s.keyspacePresets.notExisting = []uint32{5, 0xffffff}
	s.keyspacePresets.nullSynonyms = []uint32{constant.NullKeyspaceID, 0x1000000, 0xfffffffe}
}

func (s *gcStateManagerTestSuite) TearDownTest() {
	s.cancel()
	s.clean()
}

// These tests exercise leadership and cache transitions without storage I/O.
func newGCStateLeaderWithoutStorage(t *testing.T) *GCStateManager {
	t.Helper()
	m := NewGCStateManager(endpoint.GCStateProvider{}, config.PDServerConfig{}, nil, nil, nil, 0)
	t.Cleanup(m.CloseBarrierMetrics)
	t.Cleanup(m.OnNodeBecomesLeader())
	return m
}

func (s *gcStateManagerTestSuite) TestGCStateWatchRequiresActiveLeadership() {
	follower := NewGCStateManager(s.provider, s.manager.cfg, s.manager.keyspaceManager, nil, nil, 0)
	_, err := follower.WatchGCStates(context.Background(), true)
	s.Require().ErrorIs(err, errs.ErrNotLeader)
}

func (s *gcStateManagerTestSuite) TestGCStateWatchLeadershipGeneration() {
	re := s.Require()
	stopFirst := s.manager.OnNodeBecomesLeader()
	first, err := s.manager.WatchGCStates(context.Background(), true)
	re.NoError(err)

	stopSecond := s.manager.OnNodeBecomesLeader()
	re.ErrorIs(first.Err(), errs.ErrNotLeader)
	second, err := s.manager.WatchGCStates(context.Background(), true)
	re.NoError(err)

	stopFirst()
	re.NoError(second.Err())
	stopSecond()
	re.ErrorIs(second.Err(), errs.ErrNotLeader)
}

func TestGCStateCachePreservesSafePointPair(t *testing.T) {
	cache := newGCStateCache()
	const id = uint32(2)
	current := gcStateCacheEntry{TxnSafePoint: 100, GCSafePoint: 80}
	cache.store(id, current)
	for _, older := range []gcStateCacheEntry{
		{TxnSafePoint: 90, GCSafePoint: 85},
		{TxnSafePoint: 110, GCSafePoint: 70},
	} {
		cache.store(id, older)
		cached, ok := cache.load(id)
		require.True(t, ok)
		require.Equal(t, current, cached)
	}
}

func TestGCStateLeadershipClearsCacheBeforeEnablingReads(t *testing.T) {
	for _, name := range []string{"follower-promotion", "leader-replacement"} {
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			_, client, closeEtcd := etcdutil.NewTestEtcdCluster(t, 1, nil)
			t.Cleanup(closeEtcd)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			provider := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil).GetGCStateProvider()
			m := NewGCStateManager(provider, config.PDServerConfig{}, nil, nil, nil, 0)
			t.Cleanup(m.CloseBarrierMetrics)
			if name == "leader-replacement" {
				t.Cleanup(m.OnNodeBecomesLeader())
			}

			const id = constant.NullKeyspaceID
			writeSafePoints := func(gc uint64) {
				re.NoError(provider.RunInGCStateTransaction(ctx, func(wb *endpoint.GCStateWriteBatch) error {
					if err := wb.SetTxnSafePoint(id, gc+1); err != nil {
						return err
					}
					return wb.SetGCSafePoint(id, gc)
				}))
			}
			writeSafePoints(100)
			state, err := m.GetGCState(ctx, id, true)
			re.NoError(err)
			re.Equal(uint64(100), state.GCSafePoint)
			writeSafePoints(200)

			resetting, release := make(chan struct{}), make(chan struct{})
			resume := sync.OnceFunc(func() { close(release) })
			const hook = "github.com/tikv/pd/pkg/gc/beforeLeaderGCStateCacheReset"
			re.NoError(failpoint.EnableCall(hook, func() { close(resetting); <-release }))
			t.Cleanup(func() { re.NoError(failpoint.Disable(hook)) })
			ready := make(chan func(), 1)
			go func() { ready <- m.OnNodeBecomesLeader() }()
			t.Cleanup(func() { resume(); (<-ready)() })
			gcWarmupWait(t, resetting)

			safePoint, err := m.CompatibleLoadGCSafePoint(ctx, id)
			re.NoError(err)
			re.Equal(uint64(200), safePoint)
			read := make(chan gcStateReadResult, 1)
			go func() {
				state, err := m.GetGCState(ctx, id, true)
				read <- gcStateReadResult{state: state, err: err}
			}()
			select {
			case got := <-read:
				t.Fatalf("read returned during cache reset: %+v", got)
			case <-time.After(20 * time.Millisecond):
			}
			resume()
			select {
			case got := <-read:
				re.NoError(got.err)
				re.Equal(uint64(201), got.state.TxnSafePoint)
				re.Equal(uint64(200), got.state.GCSafePoint)
			case <-ctx.Done():
				t.Fatal("read did not finish after cache reset")
			}
			re.True(m.nodeIsLeader())
			safePoint, err = m.CompatibleLoadGCSafePoint(ctx, id)
			re.NoError(err)
			re.Equal(uint64(200), safePoint)
		})
	}
}

func (s *gcStateManagerTestSuite) TestGCStateWatchLoadsInitialStatesIncrementally() {
	re := s.Require()
	w, err := s.manager.registerGCStateWatcher(context.Background(), false, gcStateWatchConfig{
		initialBatchSize:    2,
		initChannelCapacity: 1,
		liveChannelCapacity: 1,
	})
	re.NoError(err)
	defer w.Close()

	want := make(map[uint32]struct{}, len(s.keyspacePresets.all))
	for _, keyspaceID := range s.keyspacePresets.all {
		want[keyspaceID] = struct{}{}
	}
	got := make(map[uint32]struct{}, len(want))
	var batchSizes []int
	for len(got) < len(want) {
		changes, err := w.RecvBatch(2)
		re.NoError(err)
		batchSizes = append(batchSizes, len(changes))
		for _, change := range changes {
			state := mustUpsert(s.T(), change)
			re.Nil(state.GCBarriers)
			got[state.KeyspaceID] = struct{}{}
		}
	}
	re.Equal([]int{2, 2, 1}, batchSizes)
	re.Equal(want, got)
}

func (s *gcStateManagerTestSuite) TestGCStateWatchSkipsInitialLoading() {
	re := s.Require()
	w, err := s.manager.WatchGCStates(context.Background(), true)
	re.NoError(err)
	defer w.Close()
	re.True(w.initDone)
	select {
	case batch := <-w.initCh:
		re.Fail("initial channel was used", "batch: %+v", batch)
	default:
	}
}

func (s *gcStateManagerTestSuite) TestGCStateWatchCanceledBeforeInitialLoaderDoesNotIterate() {
	re := s.Require()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var iterationStarted atomic.Bool
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart", func() {
		iterationStarted.Store(true)
	}))
	defer func() { re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart")) }()
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/gc/watchGCStatesRegistered", cancel))
	defer func() { re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/watchGCStatesRegistered")) }()

	// Suppress the automatic loader so this test can model a loader goroutine that
	// starts only after registration has synchronously canceled its watcher.
	w, err := s.manager.registerGCStateWatcher(ctx, true, gcStateWatchConfig{initialBatchSize: 1, liveChannelCapacity: 1})
	re.NoError(err)
	defer w.Close()
	re.ErrorIs(w.Err(), context.Canceled)

	s.manager.loadInitialGCStates(w, 1)
	re.False(iterationStarted.Load())
}

func (s *gcStateManagerTestSuite) TestGCStateWatchLiveSuppressesPausedInitial() {
	re := s.Require()
	const keyspaceID = uint32(2)
	_, err := s.manager.AdvanceTxnSafePoint(s.T().Context(), keyspaceID, 10, time.Now())
	re.NoError(err)

	reached := make(chan struct{})
	release := make(chan struct{})
	var reachedOnce, releaseOnce sync.Once
	releaseLoader := func() { releaseOnce.Do(func() { close(release) }) }
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/gc/watchGCStatesInitialStateLoaded", func(id uint32) {
		if id == keyspaceID {
			reachedOnce.Do(func() { close(reached) })
			<-release
		}
	}))
	defer func() { re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/watchGCStatesInitialStateLoaded")) }()
	defer releaseLoader()

	w, err := s.manager.registerGCStateWatcher(context.Background(), false, gcStateWatchConfig{initialBatchSize: 1, initChannelCapacity: 16, liveChannelCapacity: 4})
	re.NoError(err)
	defer w.Close()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		re.FailNow("initial loader did not reach keyspace 2")
	}

	_, err = s.manager.AdvanceTxnSafePoint(s.T().Context(), keyspaceID, 20, time.Now())
	re.NoError(err)
	for {
		changes, err := w.RecvBatch(1)
		re.NoError(err)
		state, ok := changes[0].Upsert()
		if ok && state.KeyspaceID == keyspaceID && state.TxnSafePoint == 20 {
			break
		}
	}
	releaseLoader()

	re.Eventually(func() bool {
		for {
			change, ok, err := w.receiveOne(false)
			re.NoError(err)
			if !ok {
				return w.initDone
			}
			state, upsert := change.Upsert()
			re.False(upsert && state.KeyspaceID == keyspaceID && state.TxnSafePoint == 10)
		}
	}, 5*time.Second, 10*time.Millisecond)
}

func (s *gcStateManagerTestSuite) TestGCStateWatchInitialFailureTerminatesWatcher() {
	re := s.Require()
	const errorMessage = "injected initial watch failure"
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/gc/iterateAllKeyspacesGCStatesError", fmt.Sprintf(`return(%q)`, errorMessage)))
	defer func() { re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/iterateAllKeyspacesGCStatesError")) }()

	w, err := s.manager.WatchGCStates(context.Background(), false)
	re.NoError(err)
	_, err = w.RecvBatch(1)
	re.ErrorContains(err, errorMessage)
	re.NotContains(registeredGCStateWatchers(s.manager), w.id)
}

func (s *gcStateManagerTestSuite) TestGCStateWatchFullInitChannelDoesNotHoldManagerMutex() {
	re := s.Require()
	stop := s.manager.OnNodeBecomesLeader()
	w, err := s.manager.registerGCStateWatcher(context.Background(), false, gcStateWatchConfig{
		initialBatchSize:    1,
		initChannelCapacity: 1,
		liveChannelCapacity: 1,
	})
	re.NoError(err)
	re.Eventually(func() bool { return len(w.initCh) == cap(w.initCh) }, 5*time.Second, 10*time.Millisecond)

	mutationDone := make(chan error, 1)
	go func() {
		_, err := s.manager.AdvanceTxnSafePoint(s.T().Context(), 2, 1, time.Now())
		mutationDone <- err
	}()
	select {
	case err := <-mutationDone:
		re.NoError(err)
	case <-time.After(5 * time.Second):
		re.FailNow("manager mutation blocked behind the initial state loader")
	}

	teardownDone := make(chan struct{})
	go func() {
		stop()
		close(teardownDone)
	}()
	select {
	case <-teardownDone:
	case <-time.After(5 * time.Second):
		re.FailNow("leadership teardown blocked behind the initial state loader")
	}
	w.Close()
	re.NotContains(registeredGCStateWatchers(s.manager), w.id)
}

func (s *gcStateManagerTestSuite) TestGCStateWatchConcurrentCloseIsIdempotent() {
	re := s.Require()
	stop := s.manager.OnNodeBecomesLeader()
	w, err := s.manager.WatchGCStates(context.Background(), false)
	re.NoError(err)

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		w.Close()
	}()
	go func() {
		defer wg.Done()
		s.manager.terminateGCStateWatcher(w, errors.New("initial load failed"), watcherTerminationInitError)
	}()
	go func() {
		defer wg.Done()
		stop()
	}()
	wg.Wait()
	re.Error(w.Err())
	re.NotContains(registeredGCStateWatchers(s.manager), w.id)
}

func collectGCStateCacheAccesses(t *testing.T) func() map[string]int {
	t.Helper()
	const hook = "github.com/tikv/pd/pkg/gc/getGCStateCacheAccess"
	var mu sync.Mutex
	counts := make(map[string]int)
	require.NoError(t, failpoint.EnableCall(hook, func(result string) {
		mu.Lock()
		defer mu.Unlock()
		counts[result]++
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(hook)) })
	return func() map[string]int {
		mu.Lock()
		defer mu.Unlock()
		collected := counts
		counts = make(map[string]int)
		return collected
	}
}

func (s *gcStateManagerTestSuite) checkTxnSafePoint(keyspaceID uint32, expectedTxnSafePoint uint64) {
	re := s.Require()
	state, err := s.manager.GetGCState(context.Background(), keyspaceID, true)
	re.NoError(err)
	re.Equal(expectedTxnSafePoint, state.TxnSafePoint)
}

func (s *gcStateManagerTestSuite) setTiDBMinStartTS(keyspaceID uint32, instance string, ts uint64) {
	re := s.Require()
	keyspaceID, _, err := s.manager.redirectKeyspace(s.T().Context(), keyspaceID, true)
	re.NoError(err)
	prefix := keypath.CompatibleTiDBMinStartTSPrefix(keyspaceID)
	key := prefix + instance
	err = s.storage.Save(key, strconv.FormatUint(ts, 10))
	re.NoError(err)
}

func (s *gcStateManagerTestSuite) deleteTiDBMinStartTS(keyspaceID uint32, instance string) {
	re := s.Require()
	keyspaceID, _, err := s.manager.redirectKeyspace(s.T().Context(), keyspaceID, true)
	re.NoError(err)
	prefix := keypath.CompatibleTiDBMinStartTSPrefix(keyspaceID)
	key := prefix + instance
	err = s.storage.Remove(key)
	re.NoError(err)
}

func (s *gcStateManagerTestSuite) putLegacyGCWorkerServiceSafePoint(keyspaceID uint32, initialValue uint64) {
	re := s.Require()
	redirectedKeyspaceID, _, err := s.manager.redirectKeyspace(s.T().Context(), keyspaceID, false)
	re.NoError(err)
	re.Equal(keyspaceID, redirectedKeyspaceID, "legacy service safe point is not applicable for non-null keyspaces configured in unified GC mode")
	key := keypath.ServiceGCSafePointPath(keypath.GCWorkerServiceSafePointID)
	if keyspaceID != constant.NullKeyspaceID {
		key = keypath.ServiceSafePointV2Path(keyspaceID, keypath.GCWorkerServiceSafePointID)
	}
	ssp := &endpoint.ServiceSafePoint{
		ServiceID:  keypath.GCWorkerServiceSafePointID,
		ExpiredAt:  math.MaxInt64,
		SafePoint:  initialValue,
		KeyspaceID: keyspaceID,
	}
	sspStr, err := json.Marshal(ssp)
	re.NoError(err)
	err = s.storage.Save(key, string(sspStr))
	re.NoError(err)
}

func (s *gcStateManagerTestSuite) getLegacyGCWorkerServiceSafePoint(keyspaceID uint32) *endpoint.ServiceSafePoint {
	re := s.Require()
	// Use the reading method provided in GCStateProvider instead of reading etcd directly to avoid the potential
	// mistake to read different path from that should actually be read.
	_, ssps, err := s.provider.CompatibleLoadAllServiceGCSafePoints(s.T().Context(), keyspaceID)
	re.NoError(err)
	for _, ssp := range ssps {
		if ssp.ServiceID == keypath.GCWorkerServiceSafePointID {
			return ssp
		}
	}
	return nil
}

func (s *gcStateManagerTestSuite) TestAdvanceTxnSafePointBasic() {
	ctx := s.T().Context()
	re := s.Require()
	now := time.Now()

	for _, keyspaceID := range s.keyspacePresets.all {
		s.checkTxnSafePoint(keyspaceID, 0)
	}

	for _, keyspaceID := range s.keyspacePresets.manageable {
		res, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 10, now)
		re.NoError(err)
		re.Equal(uint64(0), res.OldTxnSafePoint)
		re.Equal(uint64(10), res.NewTxnSafePoint)
		re.Equal(uint64(10), res.Target)
		re.Empty(res.BlockerDescription)

		s.checkTxnSafePoint(keyspaceID, 10)

		// Allows updating with the same value (no effect).
		res, err = s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 10, now)
		re.NoError(err)
		re.Equal(uint64(10), res.OldTxnSafePoint)
		re.Equal(uint64(10), res.NewTxnSafePoint)
		re.Equal(uint64(10), res.Target)
		re.Empty(res.BlockerDescription)

		// Does not allow decreasing.
		_, err = s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 9, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrDecreasingTxnSafePoint)

		// Does not test blocking by GC barriers here. It will be separated in another test case.
	}

	for _, keyspaceID := range s.keyspacePresets.unmanageable {
		_, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 20, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrGCOnInvalidKeyspace)
		// Updated in previous loop when updating NullKeyspaceID.
		s.checkTxnSafePoint(keyspaceID, 10)
	}

	for _, keyspaceID := range s.keyspacePresets.notExisting {
		_, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 30, now)
		re.Error(err)
		re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	}

	for i, keyspaceID := range s.keyspacePresets.nullSynonyms {
		// Previously updated to 10. Update to 10+i+1 in i-th loop.
		res, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, uint64(10+i+1), now)
		re.NoError(err)
		re.Equal(uint64(10+i), res.OldTxnSafePoint)
		re.Equal(uint64(10+i+1), res.NewTxnSafePoint)

		for _, checkingKeyspaceID := range s.keyspacePresets.unifiedGC {
			s.checkTxnSafePoint(checkingKeyspaceID, uint64(10+i+1))
		}
		for _, checkingKeyspaceID := range s.keyspacePresets.nullSynonyms {
			s.checkTxnSafePoint(checkingKeyspaceID, uint64(10+i+1))
		}
	}
}

func (s *gcStateManagerTestSuite) TestAdvanceGCSafePointBasic() {
	ctx := s.T().Context()
	re := s.Require()

	checkGCSafePoint := func(keyspaceID uint32, expectedGCSafePoint uint64) {
		state, err := s.manager.GetGCState(context.Background(), keyspaceID, true)
		re.NoError(err)
		re.Equal(expectedGCSafePoint, state.GCSafePoint)
	}

	for _, keyspaceID := range s.keyspacePresets.all {
		checkGCSafePoint(keyspaceID, 0)
	}

	for _, keyspaceID := range slices.Concat(s.keyspacePresets.manageable, s.keyspacePresets.nullSynonyms) {
		// Txn safe point is not set yet. It should fail first.
		_, _, err := s.manager.AdvanceGCSafePoint(ctx, keyspaceID, 10)
		re.Error(err)
		re.ErrorIs(err, errs.ErrGCSafePointExceedsTxnSafePoint)

		// Check there's no effect.
		checkGCSafePoint(keyspaceID, 0)
	}

	for _, keyspaceID := range s.keyspacePresets.unmanageable {
		// Keyspace check is prior to all other errors.
		_, _, err := s.manager.AdvanceGCSafePoint(ctx, keyspaceID, 10)
		re.Error(err)
		re.ErrorIs(err, errs.ErrGCOnInvalidKeyspace)
	}

	for _, keyspaceID := range s.keyspacePresets.notExisting {
		_, _, err := s.manager.AdvanceGCSafePoint(ctx, keyspaceID, 10)
		re.Error(err)
		re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	}

	for _, keyspaceID := range s.keyspacePresets.manageable {
		_, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 10, time.Now())
		re.NoError(err)

		oldValue, newValue, err := s.manager.AdvanceGCSafePoint(ctx, keyspaceID, 5)
		re.NoError(err)
		re.Equal(uint64(0), oldValue)
		re.Equal(uint64(5), newValue)
		checkGCSafePoint(keyspaceID, 5)

		oldValue, newValue, err = s.manager.AdvanceGCSafePoint(ctx, keyspaceID, 10)
		re.NoError(err)
		re.Equal(uint64(5), oldValue)
		re.Equal(uint64(10), newValue)
		checkGCSafePoint(keyspaceID, 10)

		_, _, err = s.manager.AdvanceGCSafePoint(ctx, keyspaceID, 11)
		re.Error(err)
		re.ErrorIs(err, errs.ErrGCSafePointExceedsTxnSafePoint)

		// Allows updating with the same value (no effect).
		oldValue, newValue, err = s.manager.AdvanceGCSafePoint(ctx, keyspaceID, 10)
		re.NoError(err)
		re.Equal(uint64(10), oldValue)
		re.Equal(uint64(10), newValue)

		// Does not allow decreasing.
		_, _, err = s.manager.AdvanceGCSafePoint(ctx, keyspaceID, 9)
		re.Error(err)
		re.ErrorIs(err, errs.ErrDecreasingGCSafePoint)
	}

	_, err := s.manager.AdvanceTxnSafePoint(ctx, constant.NullKeyspaceID, 30, time.Now())
	re.NoError(err)
	for i, keyspaceID := range s.keyspacePresets.nullSynonyms {
		// The GC safe point in Already updated to 10 in previous check. So in i-th loop here, we update from 10+i to
		// 10+i+1.
		oldValue, newValue, err := s.manager.AdvanceGCSafePoint(ctx, keyspaceID, uint64(10+i+1))
		re.NoError(err)
		re.Equal(uint64(10+i), oldValue)
		re.Equal(uint64(10+i+1), newValue)
		for _, checkingKeyspaceID := range slices.Concat(s.keyspacePresets.unifiedGC, s.keyspacePresets.nullSynonyms) {
			checkGCSafePoint(checkingKeyspaceID, uint64(10+i+1))
		}
	}
}

func (s *gcStateManagerTestSuite) TestCompatibleUpdateGCSafePointSequentially() {
	ctx, re := s.T().Context(), s.Require()
	for _, keyspaceID := range s.keyspacePresets.manageable {
		checkLoads := func(expected uint64) {
			s.T().Helper()
			legacy, err := s.manager.CompatibleLoadGCSafePoint(ctx, keyspaceID)
			re.NoError(err)
			re.Equal(expected, legacy)
			state, err := s.manager.GetGCState(ctx, keyspaceID, true)
			re.NoError(err)
			re.Equal(expected, state.GCSafePoint)
		}
		var previous uint64
		for target := uint64(10); target < 20; target++ {
			checkLoads(previous)
			_, _, err := s.manager.CompatibleUpdateGCSafePoint(ctx, keyspaceID, target)
			re.ErrorIs(err, errs.ErrGCSafePointExceedsTxnSafePoint)
			_, err = s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, target, time.Now())
			re.NoError(err)
			old, next, err := s.manager.CompatibleUpdateGCSafePoint(ctx, keyspaceID, target)
			re.NoError(err)
			re.Equal(previous, old)
			re.Equal(target, next)
			previous = target
		}
		checkLoads(previous)
		old, next, err := s.manager.CompatibleUpdateGCSafePoint(ctx, keyspaceID, previous-5)
		re.NoError(err)
		re.Equal(previous, old)
		re.Equal(previous, next)
		checkLoads(previous)
	}
}

func (s *gcStateManagerTestSuite) TestCompatibleLoadGCSafePointAfterLeadershipLoss() {
	ctx, re := s.T().Context(), s.Require()
	const keyspaceID = uint32(2)
	_, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 200, time.Now())
	re.NoError(err)
	_, next, err := s.manager.CompatibleUpdateGCSafePoint(ctx, keyspaceID, 100)
	re.NoError(err)
	re.Equal(uint64(100), next)
	safePoint, err := s.manager.CompatibleLoadGCSafePoint(ctx, keyspaceID)
	re.NoError(err)
	re.Equal(uint64(100), safePoint)

	cached, ok := s.manager.gcStateCache.load(keyspaceID)
	re.True(ok)
	re.Equal(uint64(100), cached.GCSafePoint)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	safePoint, err = s.manager.CompatibleLoadGCSafePoint(canceled, keyspaceID)
	re.ErrorIs(err, context.Canceled)
	re.Zero(safePoint)

	re.NoError(s.provider.RunInGCStateTransaction(ctx, func(wb *endpoint.GCStateWriteBatch) error {
		return wb.SetGCSafePoint(keyspaceID, 101)
	}))
	generation := s.manager.activeGeneration.Swap(nil)
	defer s.manager.activeGeneration.Store(generation)
	safePoint, err = s.manager.CompatibleLoadGCSafePoint(ctx, keyspaceID)
	re.NoError(err)
	re.Equal(uint64(101), safePoint)
}

func (s *gcStateManagerTestSuite) testCompatibleGCSafePointUpdateConcurrentlyImpl(keyspaceID uint32) {
	maxGCSafePoint := uint64(1000)
	wg := sync.WaitGroup{}
	re := s.Require()

	// Advance txn safe point first, otherwise the GC safe point can't be advanced.
	_, err := s.manager.AdvanceTxnSafePoint(s.T().Context(), keyspaceID, maxGCSafePoint, time.Now())
	re.NoError(err)

	ctx, cancel := context.WithCancel(s.T().Context())
	defer cancel()

	errCh := make(chan error, 20)

	// Update GC safe point concurrently
	for id := range 20 {
		wg.Add(1)
		go func(step uint64) {
		loop:
			for gcSafePoint := step; gcSafePoint <= maxGCSafePoint; gcSafePoint += step {
				select {
				case <-ctx.Done():
					break loop
				default:
				}

				// Mix using new and legacy API
				var err error
				if (gcSafePoint/step)%2 == 0 {
					_, _, err = s.manager.AdvanceGCSafePoint(ctx, keyspaceID, gcSafePoint)
					if err != nil && errors.ErrorEqual(err, errs.ErrDecreasingGCSafePoint) {
						err = nil
					}
				} else {
					_, _, err = s.manager.CompatibleUpdateGCSafePoint(ctx, keyspaceID, gcSafePoint)
				}
				if err != nil {
					errCh <- err
					cancel()
					break
				}
			}
			wg.Done()
		}(uint64(id + 1))
	}
	wg.Wait()
	select {
	case err := <-errCh:
		re.NoError(err)
	default:
	}
	gcSafePoint, err := s.manager.CompatibleLoadGCSafePoint(ctx, keyspaceID)
	re.NoError(err)
	re.Equal(maxGCSafePoint, gcSafePoint)
}

func (s *gcStateManagerTestSuite) TestCompatibleGCSafePointUpdateConcurrently() {
	for _, keyspaceID := range s.keyspacePresets.manageable {
		s.testCompatibleGCSafePointUpdateConcurrentlyImpl(keyspaceID)
	}
}

func (s *gcStateManagerTestSuite) TestCompatibleServiceGCSafePointUpdateNullKeyspace() {
	ctx, re := s.T().Context(), s.Require()
	const worker = keypath.GCWorkerServiceSafePointID
	update := func(id string, ts uint64, ttl int64) (*endpoint.ServiceSafePoint, bool, error) {
		return s.manager.CompatibleUpdateServiceGCSafePoint(ctx, constant.NullKeyspaceID, id, ts, ttl, time.Now())
	}

	cases := []struct {
		service string
		ts      uint64
		ttl     int64
		updated bool
		fails   bool
	}{
		{"cdc", 10, 10000, true, false},
		{"br", 15, 10000, true, false},
		{worker, 8, math.MaxInt64, true, false},
		{keypath.NativeBRServiceSafePointID, gcTestTS(1), math.MaxInt64, true, false},
		{worker, 10000, 10, false, true},
		{"br", 10000, -100, false, false},
	}
	results := make([]struct {
		minimum *endpoint.ServiceSafePoint
		updated bool
		err     error
	}, len(cases))
	var wg sync.WaitGroup
	for i, tc := range cases {
		wg.Go(func() {
			result := &results[i]
			if tc.service == keypath.NativeBRServiceSafePointID {
				result.minimum, result.updated, result.err = s.manager.UpdateServiceSafePointV1(ctx, tc.service, tc.ts, tc.ttl, time.Now())
			} else {
				result.minimum, result.updated, result.err = update(tc.service, tc.ts, tc.ttl)
			}
		})
	}
	wg.Wait()
	for i, tc := range cases {
		result := results[i]
		if tc.fails {
			re.Error(result.err)
		} else {
			re.NoError(result.err)
		}
		re.Equal(tc.updated, result.updated)
		if tc.updated {
			re.NotNil(result.minimum)
			if tc.service != keypath.NativeBRServiceSafePointID {
				re.Equal(worker, result.minimum.ServiceID)
			}
			if tc.service == worker || tc.service == keypath.NativeBRServiceSafePointID {
				re.Equal(tc.ts, result.minimum.SafePoint)
			}
		}
	}

	minimum, updated, err := update(worker, 15, math.MaxInt64)
	re.NoError(err)
	re.True(updated)
	re.Equal("cdc", minimum.ServiceID)
	re.Equal(uint64(10), minimum.SafePoint)
	minimum, updated, err = update("br", minimum.SafePoint-5, 100)
	re.NoError(err)
	re.False(updated)
	_, updated, err = update("br", minimum.SafePoint+10, 100)
	re.NoError(err)
	re.True(updated)
}

func (s *gcStateManagerTestSuite) TestCompatibleServiceGCSafePointRoundingTTL() {
	re := s.Require()

	var maxTTL int64 = 9223372036

	for _, keyspaceID := range s.keyspacePresets.manageable {
		_, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(s.T().Context(), keyspaceID, "svc1", 10, maxTTL, time.Now())
		re.NoError(err)
		re.True(updated)

		state, err := s.manager.GetGCState(context.Background(), keyspaceID, false)
		re.NoError(err)
		re.Len(state.GCBarriers, 1)
		re.Equal("svc1", state.GCBarriers[0].BarrierID)
		re.NotNil(state.GCBarriers[0].ExpirationTime)
		// The given `maxTTL` is valid but super large.
		re.True(state.GCBarriers[0].ExpirationTime.After(time.Now().Add(time.Hour*24*365*10)), state.GCBarriers[0].ExpirationTime)

		_, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(s.T().Context(), keyspaceID, "svc1", 10, maxTTL+1, time.Now())
		re.NoError(err)
		re.True(updated)

		state, err = s.manager.GetGCState(context.Background(), keyspaceID, false)
		re.NoError(err)
		re.Len(state.GCBarriers, 1)
		re.Equal("svc1", state.GCBarriers[0].BarrierID)
		re.Nil(state.GCBarriers[0].ExpirationTime)
		// Nil in GCBarrier.ExpirationTime represents never expires.
		re.False(state.GCBarriers[0].IsExpired(time.Now().Add(time.Hour*24*365*10)), state.GCBarriers[0])
	}
}

func (s *gcStateManagerTestSuite) getGCBarrier(keyspaceID uint32, barrierID string) *endpoint.GCBarrier {
	re := s.Require()
	state, err := s.manager.GetGCState(context.Background(), keyspaceID, false)
	re.NoError(err)
	idx := slices.IndexFunc(state.GCBarriers, func(b *endpoint.GCBarrier) bool {
		return b.BarrierID == barrierID
	})
	if idx == -1 {
		return nil
	}
	return state.GCBarriers[idx]
}

func (s *gcStateManagerTestSuite) getAllGCBarriers(keyspaceID uint32) []*endpoint.GCBarrier {
	re := s.Require()
	state, err := s.manager.GetGCState(context.Background(), keyspaceID, false)
	re.NoError(err)
	return state.GCBarriers
}

func (s *gcStateManagerTestSuite) getGlobalGCBarrier(barrierID string) *endpoint.GlobalGCBarrier {
	re := s.Require()
	barrier, err := s.manager.gcMetaStorage.LoadGlobalGCBarrier(s.T().Context(), barrierID)
	re.NoError(err)
	return barrier
}

func (s *gcStateManagerTestSuite) getAllGlobalGCBarriers() []*endpoint.GlobalGCBarrier {
	re := s.Require()
	barriers, err := s.manager.gcMetaStorage.LoadAllGlobalGCBarriers(s.T().Context())
	re.NoError(err)
	return barriers
}

func (s *gcStateManagerTestSuite) TestGCBarriers() {
	ctx, re := s.T().Context(), s.Require()
	now := time.Date(2025, 3, 6, 11, 50, 30, 0, time.Local)
	forever := time.Duration(math.MaxInt64)
	set := func(id uint32, name string, ts uint64, ttl time.Duration) *endpoint.GCBarrier {
		s.T().Helper()
		var expiry *time.Time
		if ttl != forever {
			expiry = new(now.Add(ttl))
		}
		expected := endpoint.NewGCBarrier(name, ts, expiry)
		barrier, err := s.manager.SetGCBarrier(ctx, id, name, ts, ttl, now)
		re.NoError(err)
		re.Equal(expected, barrier)
		return expected
	}
	deleteBarrier := func(id uint32, name string, expected *endpoint.GCBarrier) {
		s.T().Helper()
		barrier, err := s.manager.DeleteGCBarrier(ctx, id, name)
		re.NoError(err)
		re.Equal(expected, barrier)
	}
	requireAdvance := func(id uint32, old, target, next uint64, at time.Time, blocker string) {
		s.T().Helper()
		result, err := s.manager.AdvanceTxnSafePoint(ctx, id, target, at)
		re.NoError(err)
		re.Equal(old, result.OldTxnSafePoint)
		re.Equal(target, result.Target)
		re.Equal(next, result.NewTxnSafePoint)
		switch blocker {
		case "":
			re.Empty(result.BlockerDescription)
		case "any":
			re.NotEmpty(result.BlockerDescription)
		default:
			re.Contains(result.BlockerDescription, fmt.Sprintf("BarrierID: %q", blocker))
		}
	}

	for _, id := range s.keyspacePresets.all {
		re.Empty(s.getAllGCBarriers(id))
	}
	for _, id := range s.keyspacePresets.manageable {
		initial := set(id, "b1", 10, time.Hour)
		re.ElementsMatch([]*endpoint.GCBarrier{initial}, s.getAllGCBarriers(id))
		for _, invalid := range []struct {
			name string
			ttl  time.Duration
		}{{"", time.Hour}, {"b1", 0}, {"b2", 0}} {
			_, err := s.manager.SetGCBarrier(ctx, id, invalid.name, 10, invalid.ttl, now)
			re.ErrorIs(err, errs.ErrInvalidArgument)
		}
		_, err := s.manager.DeleteGCBarrier(ctx, id, "")
		re.ErrorIs(err, errs.ErrInvalidArgument)
		re.ElementsMatch([]*endpoint.GCBarrier{initial}, s.getAllGCBarriers(id))

		for _, change := range []struct {
			ts  uint64
			ttl time.Duration
		}{{15, time.Hour}, {15, 2 * time.Hour}, {10, time.Hour}, {10, forever}} {
			expected := set(id, "b1", change.ts, change.ttl)
			re.ElementsMatch([]*endpoint.GCBarrier{expected}, s.getAllGCBarriers(id))
		}
		requireAdvance(id, 0, 5, 5, now, "")
		requireAdvance(id, 5, 10, 10, now, "")
		requireAdvance(id, 10, 15, 10, now, "b1")
		s.checkTxnSafePoint(id, 10)
		set(id, "b1", 15, time.Hour)
		requireAdvance(id, 10, 20, 15, now, "b1")

		for _, tc := range []struct {
			old, first, second, target uint64
			blocker                    string
		}{{15, 20, 20, 25, "any"}, {20, 25, 27, 30, "b1"}} {
			first := set(id, "b1", tc.first, time.Hour)
			second := set(id, "b2", tc.second, time.Hour)
			re.ElementsMatch([]*endpoint.GCBarrier{first, second}, s.getAllGCBarriers(id))
			requireAdvance(id, tc.old, tc.target, tc.first, now, tc.blocker)
		}
		deleteBarrier(id, "b1", endpoint.NewGCBarrier("b1", 25, new(now.Add(time.Hour))))
		re.Len(s.getAllGCBarriers(id), 1)
		requireAdvance(id, 25, 30, 27, now, "b2")
		deleteBarrier(id, "b2", endpoint.NewGCBarrier("b2", 27, new(now.Add(time.Hour))))
		re.Empty(s.getAllGCBarriers(id))
		requireAdvance(id, 27, 30, 30, now, "")
		deleteBarrier(id, "b1", nil)

		set(id, "b3", 40, time.Minute)
		set(id, "b4", 45, 2*time.Minute)
		last := set(id, "b5", 50, forever)
		farFuture := 100 * 365 * 24 * time.Hour
		for _, tc := range []struct {
			elapsed   time.Duration
			old, next uint64
			blocker   string
			remaining int
		}{
			{0, 30, 40, "b3", 3},
			{59 * time.Second, 40, 40, "b3", 3},
			{time.Minute, 40, 40, "b3", 3},
			{2 * time.Minute, 40, 45, "b4", 2},
			{farFuture, 45, 50, "b5", 1},
		} {
			requireAdvance(id, tc.old, 60, tc.next, now.Add(tc.elapsed), tc.blocker)
			s.checkTxnSafePoint(id, tc.next)
			re.Len(s.getAllGCBarriers(id), tc.remaining)
		}
		deleteBarrier(id, "b5", last)
		requireAdvance(id, 50, 60, 60, now.Add(farFuture), "")
		s.checkTxnSafePoint(id, 60)
		re.Empty(s.getAllGCBarriers(id))

		_, err = s.manager.SetGCBarrier(ctx, id, "b6", 50, time.Hour, now)
		re.ErrorIs(err, errs.ErrGCBarrierTSBehindTxnSafePoint)
		re.Empty(s.getAllGCBarriers(id))
		atFloor := set(id, "b6", 60, time.Hour)
		re.ElementsMatch([]*endpoint.GCBarrier{atFloor}, s.getAllGCBarriers(id))
		deleteBarrier(id, "b6", atFloor)
	}

	unified := slices.Concat(s.keyspacePresets.unifiedGC, s.keyspacePresets.nullSynonyms)
	for _, id := range unified {
		expected := set(id, "b1", 100, time.Hour)
		for _, alias := range unified {
			re.ElementsMatch([]*endpoint.GCBarrier{expected}, s.getAllGCBarriers(alias))
		}
		deleteBarrier(id, "b1", expected)
		re.Empty(s.getAllGCBarriers(id))
	}
	for _, id := range s.keyspacePresets.notExisting {
		_, err := s.manager.SetGCBarrier(ctx, id, "b1", 100, time.Hour, now)
		re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	}
	for _, id := range s.keyspacePresets.all {
		_, err := s.manager.SetGCBarrier(ctx, id, "gc_worker", 100, time.Hour, now)
		re.ErrorIs(err, errs.ErrReservedGCBarrierID)
		re.Nil(s.getGCBarrier(id, "gc_worker"))
		_, err = s.manager.DeleteGCBarrier(ctx, id, "gc_worker")
		re.ErrorIs(err, errs.ErrReservedGCBarrierID)
	}

	first, second := s.keyspacePresets.manageable[0], s.keyspacePresets.manageable[1]
	expected := set(first, "b1", 200, time.Hour)
	re.Equal(expected, s.getGCBarrier(first, "b1"))
	re.Nil(s.getGCBarrier(second, "b1"))
	requireAdvance(second, 60, 300, 300, now, "")
}

func (s *gcStateManagerTestSuite) TestLoadAllGlobalGCBarriersWhileManagerLocked() {
	barrier := endpoint.NewGlobalGCBarrier("backup", 100, nil)
	s.Require().NoError(s.provider.RunInGCStateTransaction(s.T().Context(), func(wb *endpoint.GCStateWriteBatch) error {
		return wb.SetGlobalGCBarrier(barrier)
	}))

	m, ctx := s.manager, s.T().Context()
	m.mu.Lock()
	defer m.mu.Unlock()

	var barriers []*endpoint.GlobalGCBarrier
	done := make(chan error, 1)
	go func() {
		var err error
		barriers, err = m.LoadAllGlobalGCBarriers(ctx)
		done <- err
	}()
	requireGCStateReadResult(s.T(), "global GC barrier reader", done, nil)
	s.Require().Equal([]*endpoint.GlobalGCBarrier{barrier}, barriers)
}

func (s *gcStateManagerTestSuite) TestGlobalGCBarrierAdmission() {
	re := s.Require()
	ctx := s.T().Context()
	now := time.Now().Truncate(time.Second)
	setTestTSOWindow(s.T(), s.storage, 100)
	floor := gcTestTS(100)
	set := func(id string, ts uint64, ttl time.Duration, at time.Time) *endpoint.GlobalGCBarrier {
		s.T().Helper()
		b, err := s.manager.SetGlobalGCBarrier(ctx, id, ts, ttl, at)
		re.NoError(err)
		re.Equal(b, s.getGlobalGCBarrier(id))
		return b
	}

	_, err := s.manager.SetGlobalGCBarrier(ctx, "", 0, time.Hour, now)
	re.ErrorIs(err, errs.ErrInvalidArgument)
	_, err = s.manager.DeleteGlobalGCBarrier(ctx, "")
	re.ErrorIs(err, errs.ErrInvalidArgument)
	_, err = s.manager.SetGlobalGCBarrier(ctx, "a", floor-1, time.Hour, now)
	re.ErrorIs(err, errs.ErrGlobalGCBarrierTSUnsafe)
	re.ErrorContains(err, fmt.Sprintf("cannot guarantee global GC protection at timestamp %d (minimum accepted timestamp %d)", floor-1, floor))
	re.Empty(s.getAllGlobalGCBarriers())
	// An explicit timestamp equal to F is admissible from the empty state.
	set("explicit", floor, time.Hour, now)
	_, err = s.manager.DeleteGlobalGCBarrier(ctx, "explicit")
	re.NoError(err)

	a := set("a", 0, time.Minute, now)
	re.Equal(endpoint.NewGlobalGCBarrier("a", floor, new(now.Add(time.Minute))), a)
	setTestTSOWindow(s.T(), s.storage, 200)
	a = set("a", 0, 2*time.Minute, now)
	re.Equal(endpoint.NewGlobalGCBarrier("a", floor, new(now.Add(2*time.Minute))), a)
	for _, ttl := range []time.Duration{0, -time.Second} {
		_, err = s.manager.SetGlobalGCBarrier(ctx, "a", floor, ttl, now)
		re.ErrorIs(err, errs.ErrInvalidArgument)
		re.Equal(a, s.getGlobalGCBarrier("a"))
	}

	b := set("b", gcTestTS(160), time.Hour, now)
	re.Equal(gcTestTS(160), b.BarrierTS)
	// A rejected change preserves both the timestamp and the expiration.
	_, err = s.manager.SetGlobalGCBarrier(ctx, "b", floor-1, time.Minute, now)
	re.ErrorIs(err, errs.ErrGlobalGCBarrierTSUnsafe)
	re.Equal(b, s.getGlobalGCBarrier("b"))
	b = set("b", 0, 3*time.Minute, now)
	re.Equal(endpoint.NewGlobalGCBarrier("b", floor, new(now.Add(3*time.Minute))), b)
	// At the exact expiration instant the source still protects its timestamp.
	c := set("c", 0, time.Duration(math.MaxInt64), *a.ExpirationTime.Time)
	re.Equal(endpoint.NewGlobalGCBarrier("c", floor, nil), c)

	afterExpiry := now.Add(4 * time.Minute)
	// The two finite barriers have expired. c guards the inherited timestamp alone.
	for _, id := range s.keyspacePresets.manageable {
		advanced, err := s.manager.AdvanceTxnSafePoint(ctx, id, gcTestTS(150), afterExpiry)
		re.NoError(err)
		re.Equal(floor, advanced.NewTxnSafePoint)
		re.Contains(advanced.BlockerDescription, `BarrierID: "c"`)
	}
	re.Equal([]string{"c"}, globalGCBarrierIDs(s.getAllGlobalGCBarriers()))
	deleted, err := s.manager.DeleteGlobalGCBarrier(ctx, "c")
	re.NoError(err)
	re.Equal(c, deleted)
	deleted, err = s.manager.DeleteGlobalGCBarrier(ctx, "c")
	re.NoError(err)
	re.Nil(deleted)

	_, err = s.manager.SetGlobalGCBarrier(ctx, "a", floor, time.Hour, afterExpiry)
	re.ErrorIs(err, errs.ErrGlobalGCBarrierTSUnsafe)
	a = set("a", 0, time.Hour, afterExpiry)
	re.Equal(gcTestTS(200), a.BarrierTS)
}

func (s *gcStateManagerTestSuite) TestGlobalGCBarrierProtectsUnifiedTxnSafePoint() {
	re := s.Require()
	ctx := s.T().Context()
	now := time.Now()
	setTestTSOWindow(s.T(), s.storage, 120)
	groupKey := keypath.TimestampPath(1)
	window := typeutil.Uint64ToBytes(uint64(time.UnixMilli(200).UnixNano()))
	re.NoError(s.storage.Save(groupKey, string(window)))

	safePoint := tsoutil.ComposeTS(150, 7)
	res, err := s.manager.AdvanceTxnSafePoint(ctx, constant.NullKeyspaceID, safePoint, now)
	re.NoError(err)
	re.Equal(safePoint, res.NewTxnSafePoint)
	// An old cleaner deleted the group's window without retaining its upper bound.
	re.NoError(s.storage.Remove(groupKey))

	_, err = s.manager.SetGlobalGCBarrier(ctx, "backup", gcTestTS(130), time.Hour, now)
	re.ErrorIs(err, errs.ErrGlobalGCBarrierTSUnsafe)
	re.Nil(s.getGlobalGCBarrier("backup"))
	b, err := s.manager.SetGlobalGCBarrier(ctx, "backup", 0, time.Hour, now)
	re.NoError(err)
	re.Equal(safePoint, b.BarrierTS)
	re.Equal(b, s.getGlobalGCBarrier("backup"))
}

func (s *gcStateManagerTestSuite) TestGlobalGCBarrierProtectsRetainedSafePoints() {
	re := s.Require()
	ctx := s.T().Context()
	now := time.Now()
	const id = uint32(2)
	setTestTSOWindow(s.T(), s.storage, 150)
	res, err := s.manager.AdvanceTxnSafePoint(ctx, id, gcTestTS(125), now)
	re.NoError(err)
	re.Equal(gcTestTS(125), res.NewTxnSafePoint)
	_, err = s.manager.keyspaceManager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_DISABLED, now.Unix())
	re.NoError(err)
	// The retained safe point cannot be reconstructed by enumerating enabled keyspaces.
	_, err = s.manager.SetGlobalGCBarrier(ctx, "backup", gcTestTS(100), time.Hour, now)
	re.ErrorIs(err, errs.ErrGlobalGCBarrierTSUnsafe)
	b, err := s.manager.SetGlobalGCBarrier(ctx, "backup", 0, time.Hour, now)
	re.NoError(err)
	re.Equal(gcTestTS(150), b.BarrierTS)
	// The frozen legacy safe point can be imported after registration. Its TSO
	// domain was included in the window used to select the barrier.
	re.NoError(s.provider.RunInGCStateTransaction(ctx, func(wb *endpoint.GCStateWriteBatch) error {
		return wb.SetTxnSafePoint(constant.NullKeyspaceID, gcTestTS(75))
	}))
	_, err = s.manager.keyspaceManager.UpdateKeyspaceStateByID(id, keyspacepb.KeyspaceState_ENABLED, now.Unix())
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(ctx, id, "local", gcTestTS(140), time.Hour, now)
	re.NoError(err)
	// The local and global barriers both participate in advancing independent scopes.
	for scope, want := range map[uint32]uint64{constant.NullKeyspaceID: b.BarrierTS, id: gcTestTS(140)} {
		res, err := s.manager.AdvanceTxnSafePoint(ctx, scope, gcTestTS(160), now)
		re.NoError(err)
		re.Equal(want, res.NewTxnSafePoint)
	}
	_, err = s.manager.DeleteGCBarrier(ctx, id, "local")
	re.NoError(err)
	res, err = s.manager.AdvanceTxnSafePoint(ctx, id, gcTestTS(160), now)
	re.NoError(err)
	re.Equal(b.BarrierTS, res.NewTxnSafePoint)
}

func (s *gcStateManagerTestSuite) TestGlobalGCBarrierSkipsKeyspaces() {
	re := s.Require()
	ctx := context.Background()
	now := time.Now()

	// Registration must work even when an individual safe point cannot be decoded.
	re.NoError(s.storage.Save(keypath.TxnSafePointPath(2), "malformed"))
	// A manager with only GC storage cannot enumerate keyspace metadata.
	manager := NewGCStateManager(s.provider, s.manager.cfg, nil, nil, nil, 0)
	s.T().Cleanup(manager.CloseBarrierMetrics)
	b, err := manager.SetGlobalGCBarrier(ctx, "backup", 0, time.Hour, now)
	re.NoError(err)
	re.Equal(gcTestTS(1), b.BarrierTS)
	// The active minimum also avoids reading the TSO window.
	re.NoError(s.storage.Remove(keypath.TimestampPath(constant.DefaultKeyspaceGroupID)))
	renewed, err := manager.SetGlobalGCBarrier(ctx, "backup", b.BarrierTS, 2*time.Hour, now)
	re.NoError(err)
	re.Equal(b.BarrierTS, renewed.BarrierTS)
	inherited, err := manager.SetGlobalGCBarrier(ctx, "other", 0, time.Hour, now)
	re.NoError(err)
	re.Equal(b.BarrierTS, inherited.BarrierTS)
}

func (s *gcStateManagerTestSuite) prepareGlobalGCBarrierRevisionConflict(ctx context.Context, now time.Time) {
	s.T().Helper()
	re := s.Require()
	initial, err := s.manager.SetGlobalGCBarrier(ctx, "source", 0, time.Hour, now)
	re.NoError(err)
	re.Equal(gcTestTS(1), initial.BarrierTS)
	setTestTSOWindow(s.T(), s.storage, 2)

	// Remove the last active barrier after the request reads it and before its first commit.
	store := &gcStateTestKV{Base: s.storage.Base}
	store.beforeCommit = sync.OnceFunc(func() {
		re.NoError(s.provider.RunInGCStateTransaction(ctx, func(wb *endpoint.GCStateWriteBatch) error {
			return wb.DeleteGlobalGCBarrier("source")
		}))
	})
	s.manager.gcMetaStorage = endpoint.NewStorageEndpoint(store, nil).GetGCStateProvider()
}

func (s *gcStateManagerTestSuite) TestGlobalGCBarrierRechecksFloorOnRevisionConflict() {
	re := s.Require()
	ctx := context.Background()
	now := time.Now()
	s.prepareGlobalGCBarrierRevisionConflict(ctx, now)

	_, err := s.manager.SetGlobalGCBarrier(ctx, "copy", gcTestTS(1), time.Hour, now)
	re.ErrorIs(err, errs.ErrGlobalGCBarrierTSUnsafe)
	re.Nil(s.getGlobalGCBarrier("copy"))
}

func (s *gcStateManagerTestSuite) TestLegacyNativeBRReturnsFloorAfterRevisionConflict() {
	re := s.Require()
	ctx := s.T().Context()
	now := time.Now()
	s.prepareGlobalGCBarrierRevisionConflict(ctx, now)

	// The rejection at the old floor conflicts with the removal of the last active barrier.
	minimum, updated, err := s.manager.UpdateServiceSafePointV1(ctx, keypath.NativeBRServiceSafePointID, gcTestTS(1)-1, 60, now)
	re.NoError(err)
	re.False(updated)
	re.Equal(gcTestTS(2), minimum.SafePoint)
	re.Nil(s.getGlobalGCBarrier(keypath.NativeBRServiceSafePointID))
}

func (s *gcStateManagerTestSuite) TestGlobalGCBarrierReselectsTSOnRevisionConflict() {
	re := s.Require()
	ctx := context.Background()
	now := time.Now()
	s.prepareGlobalGCBarrierRevisionConflict(ctx, now)

	b, err := s.manager.SetGlobalGCBarrier(ctx, "copy", 0, time.Hour, now)
	re.NoError(err)
	re.Equal(gcTestTS(2), b.BarrierTS)
	re.Equal(b, s.getGlobalGCBarrier("copy"))
}

func (s *gcStateManagerTestSuite) TestQueuedGlobalGCBarrierUsesCurrentTime() {
	re := s.Require()
	ctx := context.Background()
	old, err := s.manager.SetGlobalGCBarrier(ctx, "backup", 0, 2*time.Second, time.Now())
	re.NoError(err)
	setTestTSOWindow(s.T(), s.storage, 2)

	const hook = "github.com/tikv/pd/pkg/gc/beforeGCStateLock"
	atLock := make(chan time.Time, 1)
	re.NoError(failpoint.EnableCall(hook, func() { atLock <- time.Now() }))
	defer func() { re.NoError(failpoint.Disable(hook)) }()

	s.manager.mu.Lock()
	type result struct {
		barrier *endpoint.GlobalGCBarrier
		err     error
	}
	done := make(chan result, 1)
	go func() {
		b, err := s.manager.SetGlobalGCBarrier(ctx, "backup", 0, time.Hour, time.Time{})
		done <- result{b, err}
	}()
	select {
	case reached := <-atLock:
		s.False(old.IsExpired(reached), "source barrier already expired when the request reached the lock")
		time.Sleep(time.Until(*old.ExpirationTime.Time) + time.Millisecond)
	case <-time.After(5 * time.Second):
		s.T().Error("request did not reach the manager lock")
	}
	s.manager.mu.Unlock()
	got := <-done
	re.NoError(got.err)
	re.Equal(gcTestTS(2), got.barrier.BarrierTS)
}

func (s *gcStateManagerTestSuite) TestTiDBMinStartTS() {
	ctx, re := s.T().Context(), s.Require()

	for i, keyspaceID := range s.keyspacePresets.manageable {
		ts := func(value int64) uint64 { return gcTestTS(int64(i*100) + value) }
		now := time.Now().Truncate(time.Second)
		var previous uint64
		advance := func(target, next int64, blocker string) {
			s.T().Helper()
			result, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, ts(target), now)
			re.NoError(err)
			re.Equal(previous, result.OldTxnSafePoint)
			re.Equal(ts(target), result.Target)
			re.Equal(ts(next), result.NewTxnSafePoint)
			if blocker == "" {
				re.Empty(result.BlockerDescription)
			} else {
				re.Regexp(blocker, result.BlockerDescription)
			}
			previous = ts(next)
		}

		setTestTSOWindow(s.T(), s.storage, int64(i*100+25))
		s.setTiDBMinStartTS(keyspaceID, "instance1", ts(10))
		advance(5, 5, "")
		advance(10, 10, "")
		advance(15, 10, "TiDBMinStartTS.*instance1")
		s.checkTxnSafePoint(keyspaceID, ts(10))

		s.setTiDBMinStartTS(keyspaceID, "instance1", ts(20))
		s.setTiDBMinStartTS(keyspaceID, "instance2", ts(22))
		s.setTiDBMinStartTS(keyspaceID, "instance3", ts(28))
		_, err := s.manager.SetGCBarrier(ctx, keyspaceID, "b1", ts(24), time.Hour, now)
		re.NoError(err)
		_, err = s.manager.SetGCBarrier(ctx, keyspaceID, "b3", ts(30), time.Hour, now)
		re.NoError(err)
		_, err = s.manager.SetGlobalGCBarrier(ctx, "b2", ts(26), time.Hour, now)
		re.NoError(err)

		advance(32, 20, "TiDBMinStartTS.*instance1")
		s.deleteTiDBMinStartTS(keyspaceID, "instance1")
		advance(32, 22, "TiDBMinStartTS.*instance2")
		s.deleteTiDBMinStartTS(keyspaceID, "instance2")
		advance(32, 24, `BarrierID: "b1"`)
		_, err = s.manager.DeleteGCBarrier(ctx, keyspaceID, "b1")
		re.NoError(err)
		advance(32, 26, `BarrierID: "b2"`)
		_, err = s.manager.DeleteGlobalGCBarrier(ctx, "b2")
		re.NoError(err)
		advance(32, 28, "TiDBMinStartTS.*instance3")
		s.deleteTiDBMinStartTS(keyspaceID, "instance3")
		advance(32, 30, `BarrierID: "b3"`)
		_, err = s.manager.DeleteGCBarrier(ctx, keyspaceID, "b3")
		re.NoError(err)
		advance(32, 32, "")

		// An older TiDB can still write a report behind the txn safe point.
		s.setTiDBMinStartTS(keyspaceID, "instance1", ts(25))
		advance(35, 32, "TiDBMinStartTS.*instance1")
		s.deleteTiDBMinStartTS(keyspaceID, "instance1")
		advance(35, 35, "")
	}
}

func (s *gcStateManagerTestSuite) TestServiceGCSafePointCompatibility() {
	for _, keyspaceID := range []uint32{constant.NullKeyspaceID, 2} {
		s.Run(strconv.FormatUint(uint64(keyspaceID), 10), func() {
			ctx, re := s.T().Context(), s.Require()
			now := time.Unix(1741584577, 0)
			update := func(id string, ts uint64, ttl int64, at time.Time, updated bool, minimum uint64, blocker string) {
				s.T().Helper()
				point, changed, err := s.manager.CompatibleUpdateServiceGCSafePoint(ctx, keyspaceID, id, ts, ttl, at)
				re.NoError(err)
				re.Equal(updated, changed)
				if blocker != "" {
					re.Equal(blocker, point.ServiceID)
				}
				if ttl != 0 {
					re.Equal(minimum, point.SafePoint)
				}
			}
			requireService := func(points []*endpoint.ServiceSafePoint, index int, id string, ts uint64, expires int64) {
				s.T().Helper()
				re.Equal(id, points[index].ServiceID)
				re.Equal(ts, points[index].SafePoint)
				re.Equal(expires, points[index].ExpiredAt)
			}
			load := func(count int) []*endpoint.ServiceSafePoint {
				s.T().Helper()
				_, points, err := s.provider.CompatibleLoadAllServiceGCSafePoints(ctx, keyspaceID)
				re.NoError(err)
				re.Len(points, count)
				return points
			}

			update("svc1", 10, math.MaxInt64, now, true, 0, "gc_worker")
			result, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 15, now)
			re.NoError(err)
			re.Equal(uint64(10), result.NewTxnSafePoint)
			re.Equal(endpoint.NewGCBarrier("svc1", 10, nil), s.getGCBarrier(keyspaceID, "svc1"))

			barrier, err := s.manager.SetGCBarrier(ctx, keyspaceID, "svc1", 15, time.Hour, now)
			re.NoError(err)
			requireService(load(1), 0, "svc1", 15, now.Unix()+3600)
			update("svc1", 8, math.MaxInt64, now, false, 10, "")
			re.Equal(barrier, s.getGCBarrier(keyspaceID, "svc1"))
			update("svc2", 8, math.MaxInt64, now, false, 10, "")
			re.Nil(s.getGCBarrier(keyspaceID, "svc2"))

			update("svc1", 12, math.MaxInt64, now, true, 10, "")
			re.Equal(endpoint.NewGCBarrier("svc1", 12, nil), s.getGCBarrier(keyspaceID, "svc1"))
			for _, at := range []time.Time{now, now.Add(time.Hour)} {
				update("svc1", 12, 3600, at, true, 10, "")
				requireService(load(1), 0, "svc1", 12, at.Unix()+3600)
			}

			_, _, err = s.manager.CompatibleUpdateServiceGCSafePoint(ctx, keyspaceID, "gc_worker", 20, 3600, now)
			re.Error(err)
			update("gc_worker", 20, math.MaxInt64, now, true, 12, "svc1")
			s.checkTxnSafePoint(keyspaceID, 12)

			update("svc1", 12, 0, now, false, 0, "")
			s.setTiDBMinStartTS(keyspaceID, "instance1", 14)
			update("gc_worker", 20, math.MaxInt64, now, true, 14, "tidb_min_start_ts_instance1")
			s.checkTxnSafePoint(keyspaceID, 14)
			s.deleteTiDBMinStartTS(keyspaceID, "instance1")
			update("gc_worker", 20, math.MaxInt64, now, true, 20, "gc_worker")
			s.checkTxnSafePoint(keyspaceID, 20)

			// A persisted gc_worker record must follow the txn safe point in both layouts.
			s.putLegacyGCWorkerServiceSafePoint(keyspaceID, 20)
			update("svc1", 25, math.MaxInt64, now, true, 20, "gc_worker")
			minimum, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(ctx, keyspaceID, "gc_worker", 28, math.MaxInt64, now)
			re.NoError(err)
			re.True(updated)
			re.Equal(uint64(25), minimum.SafePoint)
			re.NotEqual("gc_worker", minimum.ServiceID)
			points := load(2)
			requireService(points, 0, "gc_worker", 25, math.MaxInt64)
			requireService(points, 1, "svc1", 25, math.MaxInt64)
			result, err = s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 29, now)
			re.NoError(err)
			re.Equal(uint64(25), result.NewTxnSafePoint)
			re.Contains(result.BlockerDescription, `BarrierID: "svc1"`)
			requireService(load(2), 0, "gc_worker", 25, math.MaxInt64)
			re.ElementsMatch([]*endpoint.GCBarrier{endpoint.NewGCBarrier("svc1", 25, nil)}, s.getAllGCBarriers(keyspaceID))

			_, err = s.manager.SetGCBarrier(ctx, keyspaceID, "gc_worker", 30, time.Hour, now)
			re.ErrorIs(err, errs.ErrReservedGCBarrierID)
			_, err = s.manager.DeleteGCBarrier(ctx, keyspaceID, "gc_worker")
			re.ErrorIs(err, errs.ErrReservedGCBarrierID)
		})
	}

	ctx, re := s.T().Context(), s.Require()
	now := time.Unix(1741584577, 0)
	for i, id := range s.keyspacePresets.manageable {
		// The next scope must advance past this scope's replacement barrier.
		target := uint64(30 + 10*i)
		_, err := s.manager.DeleteGCBarrier(ctx, id, "svc1")
		re.NoError(err)
		result, err := s.manager.AdvanceTxnSafePoint(ctx, id, target, now)
		re.NoError(err)
		re.Equal(target, result.NewTxnSafePoint)
		minimum, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(ctx, id, "gc_worker", target+5, math.MaxInt64, now)
		re.NoError(err)
		re.True(updated)
		re.Equal(target+5, minimum.SafePoint)
		_, err = s.manager.SetGCBarrier(ctx, id, "svc1", target+5, time.Hour, now)
		re.NoError(err)
	}
}

func (s *gcStateManagerTestSuite) TestLegacyGCWorkerBarrierExpiry() {
	re := s.Require()
	const keyspaceID = uint32(2)
	now := time.Unix(2_000_000_000, 0)
	global, err := s.manager.SetGlobalGCBarrier(context.Background(), "backup", 0, 2*time.Minute, now)
	re.NoError(err)
	localTS := global.BarrierTS - 1
	_, _, err = s.manager.CompatibleUpdateServiceGCSafePoint(s.T().Context(), keyspaceID, "local", localTS, 60, now)
	re.NoError(err)

	advance := func(at time.Time) uint64 {
		s.T().Helper()
		minimum, _, err := s.manager.CompatibleUpdateServiceGCSafePoint(s.T().Context(), keyspaceID, keypath.GCWorkerServiceSafePointID, global.BarrierTS+1, math.MaxInt64, at)
		re.NoError(err)
		return minimum.SafePoint
	}
	re.Equal(localTS, advance(now.Add(time.Minute)))
	re.Equal(global.BarrierTS, advance(now.Add(2*time.Minute)))
	re.Nil(s.getGCBarrier(keyspaceID, "local"))
	re.Equal(global.BarrierTS+1, advance(now.Add(2*time.Minute+time.Nanosecond)))
	re.Nil(s.getGlobalGCBarrier("backup"))
}

func (s *gcStateManagerTestSuite) TestServiceGCSafePointCompatibilityForNativeBR() {
	re := s.Require()
	const id = keypath.NativeBRServiceSafePointID
	ctx := s.T().Context()
	now := time.Now().Truncate(time.Second)
	update := func(ts uint64, ttl int64) (uint64, bool) {
		s.T().Helper()
		minimum, updated, err := s.manager.UpdateServiceSafePointV1(ctx, id, ts, ttl, now)
		re.NoError(err)
		re.Equal(keypath.GCWorkerServiceSafePointID, minimum.ServiceID)
		return minimum.SafePoint, updated
	}
	floor := gcTestTS(1)
	minimum, updated := update(0, 60)
	re.True(updated)
	re.Equal(floor, minimum)
	original := endpoint.NewGlobalGCBarrier(id, floor, new(now.Add(time.Minute)))
	re.Equal(original, s.getGlobalGCBarrier(id))

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	result, updated, err := s.manager.UpdateServiceSafePointV1(canceledCtx, id, floor, 3600, now)
	re.ErrorIs(err, context.Canceled)
	re.Nil(result)
	re.False(updated)
	re.Equal(original, s.getGlobalGCBarrier(id))

	setTestTSOWindow(s.T(), s.storage, 2)
	minimum, updated = update(floor-1, 3600)
	re.False(updated)
	re.Equal(floor, minimum)
	re.Equal(original, s.getGlobalGCBarrier(id))
	minimum, updated = update(minimum, 120)
	re.True(updated)
	re.Equal(floor, minimum)
	re.Equal(endpoint.NewGlobalGCBarrier(id, floor, new(now.Add(2*time.Minute))), s.getGlobalGCBarrier(id))

	for _, ttl := range []int64{0, -1} {
		reachedTS, updated := update(gcTestTS(2)+1, 60)
		re.True(updated)
		re.Equal(gcTestTS(2)+1, reachedTS)
		minimum, updated = update(0, ttl)
		re.False(updated)
		re.Zero(minimum)
		re.Nil(s.getGlobalGCBarrier(id))
	}

	re.NoError(s.storage.Remove(keypath.TimestampPath(constant.DefaultKeyspaceGroupID)))
	result, updated, err = s.manager.UpdateServiceSafePointV1(ctx, id, 0, 60, now)
	re.ErrorContains(err, "no persisted TSO window")
	re.Nil(result)
	re.False(updated)
}

func (s *gcStateManagerTestSuite) TestServiceSafePointV2RejectsGlobalNativeBR() {
	re := s.Require()
	const id = keypath.NativeBRServiceSafePointID
	now := time.Now().Truncate(time.Second)
	original, err := s.manager.SetGlobalGCBarrier(s.T().Context(), id, 0, time.Minute, now)
	re.NoError(err)

	for _, keyspaceID := range slices.Concat(s.keyspacePresets.nullSynonyms, s.keyspacePresets.unmanageable) {
		for _, ttl := range []int64{3600, 0} {
			_, _, err := s.manager.CompatibleUpdateServiceGCSafePoint(s.T().Context(), keyspaceID, id, original.BarrierTS+1, ttl, now)
			re.ErrorContainsf(err, "UpdateServiceSafePointV2", "keyspace %d, ttl %d", keyspaceID, ttl)
			re.Equal(original, s.getGlobalGCBarrier(id))
		}
	}
}

func (s *gcStateManagerTestSuite) TestServiceGCSafePointCompatibilityForScopedNativeBR() {
	ctx := s.T().Context()
	re := s.Require()
	now := time.Now()
	_, err := s.manager.AdvanceTxnSafePoint(ctx, 2, 32, now)
	re.NoError(err)

	// "native_br" on other keyspaces is transformed into GC barriers
	// Unlike on NullKeyspace, it has different behavior
	// txn safe point has been bump to 32, and the barrier ts cannot below it.
	minSsp, updated, err := s.manager.CompatibleUpdateServiceGCSafePoint(ctx, 2, "native_br", 16, math.MaxInt64, now)
	re.NoError(err)
	re.False(updated)
	re.Equal(uint64(32), minSsp.SafePoint)

	minSsp, updated, err = s.manager.CompatibleUpdateServiceGCSafePoint(ctx, 2, "native_br", 64, math.MaxInt64, now)
	re.NoError(err)
	re.True(updated)
	re.Equal("gc_worker", minSsp.ServiceID)
	re.Equal(uint64(32), minSsp.SafePoint)

	// CompatibleLoadAllServiceGCSafePoints will found the native_br service safe point.
	barrier := s.getGCBarrier(2, "native_br")
	re.Equal("native_br", barrier.BarrierID)
	re.Equal(uint64(64), barrier.BarrierTS)
	_, allSsp, err := s.provider.CompatibleLoadAllServiceGCSafePoints(ctx, 2)
	re.NoError(err)
	re.Len(allSsp, 1)
	re.Equal("native_br", allSsp[0].ServiceID)
	re.Equal(uint64(64), allSsp[0].SafePoint)

	// It blocks the specified keyspace, but not all keyspaces.
	for _, tc := range []struct {
		keyspaceID uint32
		block      bool
	}{
		{2, true},
		{constant.NullKeyspaceID, false},
	} {
		res, err := s.manager.AdvanceTxnSafePoint(ctx, tc.keyspaceID, 100, now)
		re.NoError(err)
		if tc.block {
			re.Equal(uint64(64), res.NewTxnSafePoint)
			re.Contains(res.BlockerDescription, `BarrierID: "native_br"`)
		} else {
			re.Equal(uint64(100), res.NewTxnSafePoint)
		}
	}
}

func (s *gcStateManagerTestSuite) TestRedirectKeyspace() {
	ctx := s.T().Context()
	re := s.Require()

	for _, keyspaceID := range s.keyspacePresets.manageable {
		for _, isUserAPI := range []bool{true, false} {
			redirected, keyspaceName, err := s.manager.redirectKeyspace(s.T().Context(), keyspaceID, isUserAPI)
			re.NoError(err, "keyspaceID: %d, isUserAPI: %v", keyspaceID, isUserAPI)
			re.Equal(keyspaceID, redirected, "keyspaceID: %d, isUserAPI: %v", keyspaceID, isUserAPI)
			switch keyspaceID {
			case constant.NullKeyspaceID:
				re.Equal("<null_keyspace>", keyspaceName)
			case constant.SystemKeyspaceID:
				re.Equal("SYSTEM", keyspaceName)
			default:
				re.Equal(fmt.Sprintf("ks%d", keyspaceID), keyspaceName)
			}
		}
	}

	for _, keyspaceID := range s.keyspacePresets.unmanageable {
		redirected, keyspaceName, err := s.manager.redirectKeyspace(s.T().Context(), keyspaceID, true)
		re.NoError(err, "keyspaceID: %d", keyspaceID)
		re.Equal(constant.NullKeyspaceID, redirected, "keyspaceID: %d", keyspaceID)
		re.Equal("<null_keyspace>", keyspaceName)

		_, _, err = s.manager.redirectKeyspace(s.T().Context(), keyspaceID, false)
		re.Error(err, "keyspaceID: %d", keyspaceID)
		re.ErrorIs(err, errs.ErrGCOnInvalidKeyspace, "keyspaceID: %d", keyspaceID)
	}

	for _, keyspaceID := range s.keyspacePresets.notExisting {
		for _, isUserAPI := range []bool{true, false} {
			_, _, err := s.manager.redirectKeyspace(s.T().Context(), keyspaceID, isUserAPI)
			re.Error(err, "keyspaceID: %d, isUserAPI: %v", keyspaceID, isUserAPI)
			re.ErrorIs(err, errs.ErrKeyspaceNotFound, "keyspaceID: %d, isUserAPI: %v", keyspaceID, isUserAPI)
		}
	}

	for _, keyspaceID := range s.keyspacePresets.nullSynonyms {
		for _, isUserAPI := range []bool{true, false} {
			redirected, keyspaceName, err := s.manager.redirectKeyspace(s.T().Context(), keyspaceID, isUserAPI)
			re.NoError(err)
			re.Equal(constant.NullKeyspaceID, redirected)
			re.Equal("<null_keyspace>", keyspaceName)
		}
	}

	// Check all public methods that accepts keyspaceID are all correctly redirected.
	testedFunc := []func(keyspaceID uint32) error{
		func(keyspaceID uint32) error {
			_, err1 := s.manager.GetGCState(context.Background(), keyspaceID, false)
			return errors.AddStack(err1)
		},
		func(keyspaceID uint32) error {
			_, err1 := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 10, time.Now())
			return errors.AddStack(err1)
		},
		func(keyspaceID uint32) error {
			_, _, err1 := s.manager.AdvanceGCSafePoint(ctx, keyspaceID, 10)
			return errors.AddStack(err1)
		},
		func(keyspaceID uint32) error {
			_, err1 := s.manager.SetGCBarrier(ctx, keyspaceID, "b", 15, time.Hour, time.Now())
			return errors.AddStack(err1)
		},
		func(keyspaceID uint32) error {
			_, err1 := s.manager.DeleteGCBarrier(ctx, keyspaceID, "b")
			return errors.AddStack(err1)
		},
	}
	isUserAPI := []bool{true, false, false, true, true}

	for funcIndex, f := range testedFunc {
		for _, keyspaceID := range s.keyspacePresets.manageable {
			err := f(keyspaceID)
			re.NoError(err)
		}

		for _, keyspaceID := range s.keyspacePresets.unmanageable {
			err := f(keyspaceID)
			if isUserAPI[funcIndex] {
				re.NoError(err)
			} else {
				re.Error(err)
				re.ErrorIs(err, errs.ErrGCOnInvalidKeyspace)
			}
		}

		for _, keyspaceID := range s.keyspacePresets.notExisting {
			err := f(keyspaceID)
			re.Error(err)
			re.ErrorIs(err, errs.ErrKeyspaceNotFound)
		}

		for _, keyspaceID := range s.keyspacePresets.nullSynonyms {
			err := f(keyspaceID)
			re.NoError(err)
		}
	}
}

func globalGCBarrierIDs(barriers []*endpoint.GlobalGCBarrier) []string {
	ids := make([]string, 0, len(barriers))
	for _, barrier := range barriers {
		ids = append(ids, barrier.BarrierID)
	}
	return ids
}

func (s *gcStateManagerTestSuite) TestGetGCStateWithGlobalGCBarriers() {
	re := s.Require()
	ctx := s.T().Context()
	now := time.Now().Truncate(time.Second)

	read := func(keyspaceID uint32, exclude bool) (GCState, []*endpoint.GlobalGCBarrier) {
		s.T().Helper()
		state, barriers, err := s.manager.GetGCStateWithGlobalGCBarriers(context.Background(), keyspaceID, exclude)
		re.NoError(err)
		return state, barriers
	}

	state, barriers := read(constant.NullKeyspaceID, true)
	re.Equal(constant.NullKeyspaceID, state.KeyspaceID)
	re.Zero(state.TxnSafePoint)
	re.Zero(state.GCSafePoint)
	re.Empty(state.GCBarriers)
	re.Empty(barriers)

	_, err := s.manager.SetGlobalGCBarrier(ctx, "active", gcTestTS(20), time.Hour, now)
	re.NoError(err)
	_, err = s.manager.SetGlobalGCBarrier(ctx, "expired", gcTestTS(25), time.Second, now.Add(-2*time.Second))
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(ctx, constant.NullKeyspaceID, "local", 25, time.Hour, now)
	re.NoError(err)

	expectedGlobal := []string{"active", "expired"}
	for _, exclude := range []bool{true, false} {
		state, barriers := read(constant.NullKeyspaceID, exclude)
		if exclude {
			re.Empty(state.GCBarriers)
		} else {
			re.Len(state.GCBarriers, 1)
			re.Equal("local", state.GCBarriers[0].BarrierID)
		}
		re.ElementsMatch(expectedGlobal, globalGCBarrierIDs(barriers))
	}

	if !kerneltype.IsNextGen() {
		state, barriers := read(1, true)
		re.Equal(constant.NullKeyspaceID, state.KeyspaceID)
		re.ElementsMatch(expectedGlobal, globalGCBarrierIDs(barriers))
	}
}

func (s *gcStateManagerTestSuite) TestBarrierReadsBypassSafePointCache() {
	ctx := s.T().Context()
	id := constant.NullKeyspaceID
	s.Require().NoError(s.provider.RunInGCStateTransaction(ctx, func(wb *endpoint.GCStateWriteBatch) error {
		if err := wb.SetTxnSafePoint(id, 200); err != nil {
			return err
		}
		return wb.SetGCSafePoint(id, 150)
	}))

	for _, tc := range []struct {
		name          string
		local, global bool
	}{
		{name: "local", local: true},
		{name: "global", global: true},
		{name: "local and global", local: true, global: true},
	} {
		s.Run(tc.name, func() {
			re := s.Require()
			read := func() {
				s.T().Helper()
				var state GCState
				var err error
				if tc.global {
					state, _, err = s.manager.GetGCStateWithGlobalGCBarriers(ctx, id, !tc.local)
				} else {
					state, err = s.manager.GetGCState(ctx, id, false)
				}
				re.NoError(err)
				re.Equal(uint64(200), state.TxnSafePoint)
				re.Equal(uint64(150), state.GCSafePoint)
			}

			s.manager.gcStateCache.remove(id)
			read()
			_, ok := s.manager.gcStateCache.load(id)
			re.False(ok)

			previous := gcStateCacheEntry{TxnSafePoint: 100, GCSafePoint: 50}
			s.manager.gcStateCache.store(id, previous)
			read()
			cached, ok := s.manager.gcStateCache.load(id)
			re.True(ok)
			re.Equal(previous, cached)
		})
	}
}

func (s *gcStateManagerTestSuite) TestGetGCStateWithGlobalGCBarriersReturnsNoPartialResult() {
	re := s.Require()
	re.NoError(s.storage.Save(
		keypath.GlobalGCBarrierPath("corrupt"),
		"{",
	))

	state, barriers, err :=
		s.manager.GetGCStateWithGlobalGCBarriers(
			context.Background(),
			constant.NullKeyspaceID,
			true,
		)
	re.Error(err)
	re.Equal(GCState{}, state)
	re.Nil(barriers)
}

func (s *gcStateManagerTestSuite) TestGetGCStateWithGlobalGCBarriersReturnsConsistentSnapshot() {
	re := s.Require()
	ctx := s.T().Context()
	id := constant.NullKeyspaceID
	writeSnapshot := func(ts uint64) {
		re.NoError(s.provider.RunInGCStateTransaction(ctx, func(wb *endpoint.GCStateWriteBatch) error {
			if err := wb.SetTxnSafePoint(id, ts); err != nil {
				return err
			}
			return wb.SetGlobalGCBarrier(endpoint.NewGlobalGCBarrier("snapshot", ts, nil))
		}))
	}
	before, after := gcTestTS(100), gcTestTS(200)
	writeSnapshot(before)

	const hook = "github.com/tikv/pd/pkg/gc/getGCStateWithGlobalGCBarriersAfterRead"
	readDone := make(chan struct{})
	continueRead := make(chan struct{})
	release := sync.OnceFunc(func() { close(continueRead) })
	re.NoError(failpoint.EnableCall(hook, sync.OnceFunc(func() {
		close(readDone)
		<-continueRead
	})))
	defer func() {
		release()
		re.NoError(failpoint.Disable(hook))
	}()

	type result struct {
		state    GCState
		barriers []*endpoint.GlobalGCBarrier
		err      error
	}
	read := make(chan result, 1)
	go func() {
		state, barriers, err := s.manager.GetGCStateWithGlobalGCBarriers(ctx, id, true)
		read <- result{state: state, barriers: barriers, err: err}
	}()
	gcWarmupWait(s.T(), readDone)

	// A separate GC writer can commit directly to etcd while this PD holds its local read lock.
	writeSnapshot(after)
	release()
	select {
	case first := <-read:
		re.NoError(first.err)
		re.Len(first.barriers, 1)
		re.Equal(before, first.state.TxnSafePoint)
		re.Equal(before, first.barriers[0].BarrierTS)
	case <-time.After(5 * time.Second):
		s.T().Fatal("combined GC state read did not return")
	}

	state, barriers, err := s.manager.GetGCStateWithGlobalGCBarriers(ctx, id, true)
	re.NoError(err)
	re.Len(barriers, 1)
	re.Equal(after, state.TxnSafePoint)
	re.Equal(after, barriers[0].BarrierTS)
}

func (s *gcStateManagerTestSuite) TestGetGCStateWithGlobalGCBarriersCanceledAfterRead() {
	re := s.Require()
	ctx, cancel := context.WithCancel(s.T().Context())
	defer cancel()
	id := constant.NullKeyspaceID
	_, err := s.manager.SetGlobalGCBarrier(ctx, "snapshot", gcTestTS(100), time.Hour, time.Now())
	re.NoError(err)
	const hook = "github.com/tikv/pd/pkg/gc/getGCStateWithGlobalGCBarriersAfterRead"
	re.NoError(failpoint.EnableCall(hook, cancel))
	defer func() { re.NoError(failpoint.Disable(hook)) }()

	state, barriers, err := s.manager.GetGCStateWithGlobalGCBarriers(ctx, id, true)
	re.ErrorIs(err, context.Canceled)
	re.Empty(state)
	re.Nil(barriers)
}

func (s *gcStateManagerTestSuite) TestGetGCState() {
	ctx := s.T().Context()
	re := s.Require()

	// Check the result of GetAllKeyspaceGCStates and GetGCState are matching.
	checkAllKeyspaceGCStates := func() {
		allStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), false)
		re.NoError(err)
		re.Len(allStates, len(s.keyspacePresets.all))
		for keyspaceID, state := range allStates {
			if slices.Contains(s.keyspacePresets.manageable, keyspaceID) {
				re.Equal(keyspaceID, state.KeyspaceID)

				s, err := s.manager.GetGCState(context.Background(), keyspaceID, false)
				re.NoError(err)
				re.Equal(s, state)
			} else {
				re.Contains(s.keyspacePresets.unmanageable, keyspaceID)
				re.Equal(keyspaceID, state.KeyspaceID)
				re.False(state.IsKeyspaceLevel)
			}
		}
	}

	checkState := func(keyspaceID uint32, exclude bool, expected GCState) {
		s.T().Helper()
		state, err := s.manager.GetGCState(context.Background(), keyspaceID, exclude)
		re.NoError(err)
		if len(expected.GCBarriers) == 0 {
			re.Empty(state.GCBarriers)
			state.GCBarriers = nil
		}
		re.Equal(expected, state)
	}

	for _, keyspaceID := range s.keyspacePresets.manageable {
		checkState(keyspaceID, false, GCState{KeyspaceID: keyspaceID, IsKeyspaceLevel: keyspaceID != constant.NullKeyspaceID})
	}
	for _, keyspaceID := range slices.Concat(s.keyspacePresets.unmanageable, s.keyspacePresets.nullSynonyms) {
		checkState(keyspaceID, false, GCState{KeyspaceID: constant.NullKeyspaceID})
	}

	for _, keyspaceID := range s.keyspacePresets.notExisting {
		_, err := s.manager.GetGCState(context.Background(), keyspaceID, false)
		re.Error(err)
		re.ErrorIs(err, errs.ErrKeyspaceNotFound)
	}

	checkAllKeyspaceGCStates()

	now := time.Now().Truncate(time.Second)

	// Do some operations to change their states.
	_, err := s.manager.AdvanceTxnSafePoint(ctx, constant.NullKeyspaceID, 20, now)
	re.NoError(err)
	_, _, err = s.manager.AdvanceGCSafePoint(ctx, constant.NullKeyspaceID, 15)
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(ctx, constant.NullKeyspaceID, "b1", 25, time.Hour, now)
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(ctx, constant.NullKeyspaceID, "b2", 25, time.Hour*2, now)
	re.NoError(err)
	_, err = s.manager.AdvanceTxnSafePoint(ctx, 2, 50, now)
	re.NoError(err)
	_, _, err = s.manager.AdvanceGCSafePoint(ctx, 2, 45)
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(ctx, 2, "b1", 55, time.Hour, now)
	re.NoError(err)
	_, err = s.manager.SetGCBarrier(ctx, 2, "b3", 60, time.Duration(math.MaxInt64), now)
	re.NoError(err)

	checkState(constant.NullKeyspaceID, false, GCState{
		KeyspaceID:   constant.NullKeyspaceID,
		TxnSafePoint: 20,
		GCSafePoint:  15,
		GCBarriers: []*endpoint.GCBarrier{
			endpoint.NewGCBarrier("b1", 25, new(now.Add(time.Hour))),
			endpoint.NewGCBarrier("b2", 25, new(now.Add(time.Hour*2))),
		},
	})

	keyspaceState := GCState{KeyspaceID: 2, IsKeyspaceLevel: true, TxnSafePoint: 50, GCSafePoint: 45}
	keyspaceState.GCBarriers = []*endpoint.GCBarrier{
		endpoint.NewGCBarrier("b1", 55, new(now.Add(time.Hour))),
		endpoint.NewGCBarrier("b3", 60, nil),
	}
	checkState(2, false, keyspaceState)
	keyspaceState.GCBarriers = nil
	checkState(2, true, keyspaceState)

	checkAllKeyspaceGCStates()
}

func (s *gcStateManagerTestSuite) TestGetAllKeyspacesGCStatesExcludingGCBarriers() {
	re := s.Require()

	for _, keyspaceID := range s.keyspacePresets.manageable {
		_, err := s.manager.SetGCBarrier(s.T().Context(), keyspaceID, fmt.Sprintf("b1-%d", keyspaceID), 25, time.Hour, time.Now())
		re.NoError(err)
	}

	for _, exclude := range []bool{false, true} {
		allStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), exclude)
		re.NoError(err)
		re.Len(allStates, len(s.keyspacePresets.all))
		for _, keyspaceID := range s.keyspacePresets.manageable {
			state, ok := allStates[keyspaceID]
			re.True(ok)
			if exclude {
				re.Empty(state.GCBarriers)
				continue
			}
			re.Len(state.GCBarriers, 1)
			re.Equal(fmt.Sprintf("b1-%d", keyspaceID), state.GCBarriers[0].BarrierID)
			re.Equal(uint64(25), state.GCBarriers[0].BarrierTS)
		}
	}
}

func (s *gcStateManagerTestSuite) TestGetAllKeyspacesGCStatesExcludingGCBarriersFiltersArchivedCachedState() {
	re := s.Require()

	const keyspaceIDArchived = uint32(2)
	_, err := s.manager.AdvanceTxnSafePoint(s.T().Context(), keyspaceIDArchived, 20, time.Now())
	re.NoError(err)
	cachedState, ok := s.manager.gcStateCache.load(keyspaceIDArchived)
	re.True(ok)
	re.Equal(uint64(20), cachedState.TxnSafePoint)

	_, err = s.manager.keyspaceManager.UpdateKeyspaceState("ks2", keyspacepb.KeyspaceState_DISABLED, time.Now().Unix())
	re.NoError(err)
	_, err = s.manager.keyspaceManager.UpdateKeyspaceState("ks2", keyspacepb.KeyspaceState_ARCHIVED, time.Now().Unix())
	re.NoError(err)

	// The keyspace state change itself does not invalidate GCStateManager's local cache.
	_, ok = s.manager.gcStateCache.load(keyspaceIDArchived)
	re.True(ok)

	for _, exclude := range []bool{false, true} {
		allStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), exclude)
		re.NoError(err)
		re.Len(allStates, len(s.keyspacePresets.all)-1)
		re.NotContains(allStates, keyspaceIDArchived)
		_, ok := s.manager.gcStateCache.load(keyspaceIDArchived)
		re.Equal(!exclude, ok)
	}
}

type gcStateReadResult struct {
	state GCState
	err   error
}

func (s *gcStateManagerTestSuite) startConcurrentCacheReads(keyspaceID uint32, count int) ([]gcStateReadResult, func()) {
	results := make([]gcStateReadResult, count)
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() {
			state, err := s.manager.GetGCState(context.Background(), keyspaceID, true)
			results[i] = gcStateReadResult{state: state, err: err}
		})
	}
	return results, wg.Wait
}

func (s *gcStateManagerTestSuite) TestGetGCStateCacheMissConcurrent() {
	re := s.Require()
	const keyspaceID = uint32(2)
	cacheAccesses := collectGCStateCacheAccesses(s.T())

	// Make every worker stop after the fast-path cache miss but before it can
	// continue the slow path. Once released, every request is already past the
	// fast-path cache lookup, so each request can only end up as either a
	// slow-path miss or a slow-path cache hit, depending on scheduler
	// interleaving around the cache update.
	reachedSlowPath := make(chan struct{})
	releaseSlowPath := make(chan struct{})
	releaseWorkers := sync.OnceFunc(func() { close(releaseSlowPath) })

	const concurrency = 6
	var reachedCount atomic.Int32
	failpointName := "github.com/tikv/pd/pkg/gc/getGCStateBeforeSlowPath"
	re.NoError(failpoint.EnableCall(failpointName, func() {
		if reachedCount.Add(1) == concurrency {
			close(reachedSlowPath)
		}
		<-releaseSlowPath
	}))
	defer func() { re.NoError(failpoint.Disable(failpointName)) }()
	results, wait := s.startConcurrentCacheReads(keyspaceID, concurrency)
	defer func() {
		releaseWorkers()
		wait()
	}()

	select {
	case <-reachedSlowPath:
	case <-time.After(5 * time.Second):
		re.FailNow("not all concurrent GetGCState calls reached the slow path")
	}
	releaseWorkers()

	wait()

	first := results[0].state
	for _, res := range results {
		re.NoError(res.err)
		re.Equal(first, res.state)
	}

	accesses := cacheAccesses()
	re.Positive(accesses["miss"])
	re.Equal(concurrency, accesses["miss"]+accesses["slow_hit"])
	delete(accesses, "miss")
	delete(accesses, "slow_hit")
	re.Empty(accesses)

	cachedState, ok := s.manager.gcStateCache.load(keyspaceID)
	re.True(ok)
	re.Equal(first.TxnSafePoint, cachedState.TxnSafePoint)
	re.Equal(first.GCSafePoint, cachedState.GCSafePoint)
}

func (s *gcStateManagerTestSuite) TestGetGCStateCacheHitConcurrent() {
	re := s.Require()
	const keyspaceID = uint32(2)
	// Warm the cache once. Every concurrent request below should then stay on
	// the read-lock-protected fast path and avoid both slow hits and storage reads.
	expected, err := s.manager.GetGCState(context.Background(), keyspaceID, true)
	re.NoError(err)

	cacheAccesses := collectGCStateCacheAccesses(s.T())

	const concurrency = 6
	results, wait := s.startConcurrentCacheReads(keyspaceID, concurrency)
	wait()
	for _, res := range results {
		re.NoError(res.err)
		re.Equal(expected, res.state)
	}

	re.Equal(map[string]int{"hit": concurrency}, cacheAccesses())
}

func (s *gcStateManagerTestSuite) TestGetGCStateReadFailureDoesNotPopulateCache() {
	re := s.Require()
	const keyspaceID = uint32(2)
	cacheAccesses := collectGCStateCacheAccesses(s.T())

	// Corrupt only the persisted txn safe point. A failed load must return an
	// error and, more importantly, must not install a zero-valued partial state
	// into the cache.
	re.NoError(s.storage.Save(keypath.TxnSafePointPath(keyspaceID), "invalid-txn-safe-point"))

	_, err := s.manager.GetGCState(context.Background(), keyspaceID, true)
	re.Error(err)
	re.Contains(err.Error(), "invalid syntax")
	_, ok := s.manager.gcStateCache.load(keyspaceID)
	re.False(ok)

	re.Equal(map[string]int{"miss": 1}, cacheAccesses())

	re.NoError(s.storage.Save(keypath.TxnSafePointPath(keyspaceID), "123"))

	// After repairing storage, GetGCState must go back to storage again instead
	// of returning a stale/empty cached value from the previous failed attempt.
	state, err := s.manager.GetGCState(context.Background(), keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(123), state.TxnSafePoint)
	re.Empty(state.GCBarriers)

	cachedState, ok := s.manager.gcStateCache.load(keyspaceID)
	re.True(ok)
	re.Equal(uint64(123), cachedState.TxnSafePoint)

	re.Equal(map[string]int{"miss": 1}, cacheAccesses())
}

func (s *gcStateManagerTestSuite) TestDeleteGCBarrierWithoutCacheTriggersFreshRead() {
	ctx := s.T().Context()
	re := s.Require()
	const keyspaceID = uint32(2)
	now := time.Now().Truncate(time.Second)
	_, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 20, now)
	re.NoError(err)
	s.manager.gcStateCache.remove(keyspaceID)
	_, err = s.manager.SetGCBarrier(ctx, keyspaceID, "b1", 30, time.Hour, now)
	re.NoError(err)

	// GC barrier mutations do not populate the safe-point cache.
	_, ok := s.manager.gcStateCache.load(keyspaceID)
	re.False(ok)

	_, err = s.manager.DeleteGCBarrier(ctx, keyspaceID, "b1")
	re.NoError(err)
	_, ok = s.manager.gcStateCache.load(keyspaceID)
	re.False(ok)

	cacheAccesses := collectGCStateCacheAccesses(s.T())

	// Since no cache exists, the first excludeGCBarriers read after deletion
	// must miss and reload the safe points from storage.
	state, err := s.manager.GetGCState(context.Background(), keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(20), state.TxnSafePoint)

	re.Equal(map[string]int{"miss": 1}, cacheAccesses())
}

func (s *gcStateManagerTestSuite) TestMutationsKeepWarmSafePointCacheUsable() {
	ctx, re := s.T().Context(), s.Require()
	const keyspaceID = uint32(2)
	now := time.Now().Truncate(time.Second)
	_, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 50, now)
	re.NoError(err)
	state, err := s.manager.GetGCState(ctx, keyspaceID, true)
	re.NoError(err)
	re.Equal(uint64(0), state.GCSafePoint)

	cacheAccesses := collectGCStateCacheAccesses(s.T())
	requireWarm := func() {
		s.T().Helper()
		cached, ok := s.manager.gcStateCache.load(keyspaceID)
		re.True(ok)
		re.Equal(uint64(50), cached.TxnSafePoint)
		re.Equal(uint64(40), cached.GCSafePoint)
		state, err := s.manager.GetGCState(ctx, keyspaceID, true)
		re.NoError(err)
		re.Equal(uint64(50), state.TxnSafePoint)
		re.Equal(uint64(40), state.GCSafePoint)
		re.Equal(map[string]int{"hit": 1}, cacheAccesses())
	}

	old, next, err := s.manager.AdvanceGCSafePoint(ctx, keyspaceID, 40)
	re.NoError(err)
	re.Zero(old)
	re.Equal(uint64(40), next)
	requireWarm()

	old, next, err = s.manager.CompatibleUpdateGCSafePoint(ctx, keyspaceID, 35)
	re.NoError(err)
	re.Equal(uint64(40), old)
	re.Equal(uint64(40), next)
	requireWarm()

	_, err = s.manager.SetGCBarrier(ctx, keyspaceID, "b1", 60, time.Hour, now)
	re.NoError(err)
	requireWarm()
	state, err = s.manager.GetGCState(ctx, keyspaceID, false)
	re.NoError(err)
	re.Equal([]*endpoint.GCBarrier{endpoint.NewGCBarrier("b1", 60, new(now.Add(time.Hour)))}, state.GCBarriers)
	cacheAccesses()

	_, err = s.manager.DeleteGCBarrier(ctx, keyspaceID, "b1")
	re.NoError(err)
	requireWarm()
}

func (s *gcStateManagerTestSuite) TestWeakenedConstraints() {
	ctx := s.T().Context()
	re := s.Require()

	// In some cases the constraints to GC barrier can be violated. Test that the GCStateManager handles these case in
	// proper way.
	for _, keyspaceID := range s.keyspacePresets.manageable {
		_, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 20, time.Now())
		re.NoError(err)
		// Force writing a GC barrier with a barrierTS that is smaller than the current txn safe point.
		err = s.provider.RunInGCStateTransaction(ctx, func(wb *endpoint.GCStateWriteBatch) error {
			return wb.SetGCBarrier(keyspaceID, endpoint.NewGCBarrier("b1", 10, nil))
		})
		re.NoError(err)
		// Further advancement of txn safe point takes no effect, and the txn safe point neither goes forward nor
		// backward.
		res, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 30, time.Now())
		re.NoError(err)
		re.Equal(uint64(20), res.OldTxnSafePoint)
		re.Equal(uint64(20), res.NewTxnSafePoint)
		re.Equal(uint64(30), res.Target)
		re.Contains(res.BlockerDescription, "BarrierID: \"b1\"")
		s.checkTxnSafePoint(keyspaceID, 20)

		// DeleteGCBarrier can be used to remove the barrier as usual.
		_, err = s.manager.DeleteGCBarrier(ctx, keyspaceID, "b1")
		re.NoError(err)
		// The txn safe point can be advanced then.
		res, err = s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 30, time.Now())
		re.NoError(err)
		re.Equal(uint64(20), res.OldTxnSafePoint)
		re.Equal(uint64(30), res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)
		s.checkTxnSafePoint(keyspaceID, 30)
	}
}

func (s *gcStateManagerTestSuite) checkDowngradeCompatibility(keyspaceID uint32) {
	ctx := s.T().Context()
	re := s.Require()
	now := time.Now()

	// When downgrade compatible mode of AdvanceTxnSafePoint is triggered, the "gc_worker"'s service safe point
	// will be updated synchronized with the txn safe point.
	s.putLegacyGCWorkerServiceSafePoint(keyspaceID, 0)
	for _, target := range []uint64{10, 20} {
		res, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, target, now)
		re.NoError(err)
		re.Equal(target-10, res.OldTxnSafePoint)
		re.Equal(target, res.NewTxnSafePoint)
		re.Empty(res.BlockerDescription)
		re.Equal(target, s.getLegacyGCWorkerServiceSafePoint(keyspaceID).SafePoint)
	}

	// Allow decreasing.
	s.putLegacyGCWorkerServiceSafePoint(keyspaceID, 30)
	res, err := s.manager.AdvanceTxnSafePoint(ctx, keyspaceID, 25, now)
	re.NoError(err)
	re.Equal(uint64(20), res.OldTxnSafePoint)
	re.Equal(uint64(25), res.NewTxnSafePoint)
	re.Empty(res.BlockerDescription)
	re.Equal(uint64(25), s.getLegacyGCWorkerServiceSafePoint(keyspaceID).SafePoint)

	// Not visible by GetGCStates or GetAllKeyspacesGCStates.
	gcState, err := s.manager.GetGCState(context.Background(), keyspaceID, false)
	re.NoError(err)
	re.Empty(gcState.GCBarriers)
	allGCStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), false)
	re.NoError(err)
	re.Empty(allGCStates[keyspaceID].GCBarriers)

	// And it works correctly when there are other valid GC barriers.
	_, err = s.manager.SetGCBarrier(ctx, keyspaceID, "b1", 40, time.Hour, now)
	re.NoError(err)
	gcState, err = s.manager.GetGCState(context.Background(), keyspaceID, false)
	re.NoError(err)
	re.Len(gcState.GCBarriers, 1)
	re.Equal("b1", gcState.GCBarriers[0].BarrierID)
	re.Equal(uint64(40), gcState.GCBarriers[0].BarrierTS)
	allGCStates, err = s.manager.GetAllKeyspacesGCStates(context.Background(), false)
	re.NoError(err)
	re.Len(allGCStates[keyspaceID].GCBarriers, 1)
	re.Equal("b1", allGCStates[keyspaceID].GCBarriers[0].BarrierID)
	re.Equal(uint64(40), allGCStates[keyspaceID].GCBarriers[0].BarrierTS)
}

func (s *gcStateManagerTestSuite) TestDowngradeCompatibility() {
	for _, keyspaceID := range []uint32{constant.NullKeyspaceID, 2} {
		s.Run(strconv.FormatUint(uint64(keyspaceID), 10), func() { s.checkDowngradeCompatibility(keyspaceID) })
	}
}

func (s *gcStateManagerTestSuite) TestGetAllKeyspacesGCStatesConcurrentCallSharingResult() {
	re := s.Require()

	var executionCount atomic.Int64

	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesFinish", "pause"))
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart", func() {
		executionCount.Add(1)
	}))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart"))
	}()

	type result struct {
		gcStates map[uint32]GCState
		err      error
	}
	ch := make(chan result, 10)

	callOnce := func() {
		gcStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), false)
		ch <- result{gcStates: gcStates, err: err}
	}

	go callOnce()

	// Blocked
	select {
	case res := <-ch:
		re.FailNowf("failpoint not taking effect to block the invocation to GetAllKeyspacesGCStates", "result: %v, %v", res.gcStates, res.err)
	case <-time.After(time.Millisecond * 200):
	}

	re.Equal(int64(1), executionCount.Load())

	_, err := s.manager.AdvanceTxnSafePoint(s.T().Context(), constant.NullKeyspaceID, 100, time.Now())
	re.NoError(err)
	// Start another several calls
	const concurrency = 5
	for range concurrency {
		go callOnce()
	}
	// Still blocked
	select {
	case <-ch:
		re.FailNow("expects GetAllKeyspacesGCStates to be blocked but returned")
	case <-time.After(time.Millisecond * 100):
	}

	// Resume execution
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesFinish"))
	// The first call finishes with the old result
	var res result
	select {
	case res = <-ch:
	case <-time.After(time.Second):
		re.FailNow("GetAllKeyspacesGCStates blocked while expected to return")
	}
	re.NoError(res.err)
	re.Equal(uint64(0), res.gcStates[constant.NullKeyspaceID].TxnSafePoint)
	// Following calls started strictly after the first finishes (thus also strictly after the updating), and return
	// the updated result.
	for range concurrency {
		select {
		case res = <-ch:
		case <-time.After(time.Second):
			re.FailNow("GetAllKeyspacesGCStates blocked while expected to return")
		}
		re.NoError(res.err)
		re.Equal(uint64(100), res.gcStates[constant.NullKeyspaceID].TxnSafePoint)
	}

	re.Equal(int64(2), executionCount.Load())
}

func (s *gcStateManagerTestSuite) TestGetAllKeyspacesGCStatesDifferentParametersCallsDoNotShareResult() {
	re := s.Require()

	const keyspaceID = uint32(2)
	_, err := s.manager.SetGCBarrier(s.T().Context(), keyspaceID, "b1", 25, time.Hour, time.Now())
	re.NoError(err)

	type result struct {
		caller            string
		excludeGCBarriers bool
		gcStates          map[uint32]GCState
		err               error
	}

	runScenario := func(firstExcludeGCBarriers bool) {
		var executionCount atomic.Int64
		finishFailpointEnabled := true

		g := s.manager.activeGeneration.Load()
		fullExecBefore := g.scanWithBarriers.ExecCount()
		excludeExecBefore := g.scanWithoutBarriers.ExecCount()

		re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesFinish", "pause"))
		re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart", func() {
			executionCount.Add(1)
		}))
		defer func() {
			re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesStart"))
			if finishFailpointEnabled {
				re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesFinish"))
			}
		}()

		ch := make(chan result, 3)
		callOnce := func(caller string, excludeGCBarriers bool) {
			gcStates, err := s.manager.GetAllKeyspacesGCStates(context.Background(), excludeGCBarriers)
			ch <- result{
				caller:            caller,
				excludeGCBarriers: excludeGCBarriers,
				gcStates:          gcStates,
				err:               err,
			}
		}

		go callOnce("first", firstExcludeGCBarriers)

		select {
		case res := <-ch:
			re.FailNowf("failpoint not taking effect to block the first invocation to GetAllKeyspacesGCStates", "caller: %s, excludeGCBarriers: %v, result: %v, err: %v", res.caller, res.excludeGCBarriers, res.gcStates, res.err)
		case <-time.After(200 * time.Millisecond):
		}
		re.Equal(int64(1), executionCount.Load())

		// The second call uses the other excludeGCBarriers value, so with the
		// correct implementation it must start a separate execution immediately.
		go callOnce("second", !firstExcludeGCBarriers)

		// The third call uses the same parameter as the first one. If the two
		// parameter variants were incorrectly routed to a single OrderedSingleFlight
		// instance, this third call could be merged into the second call's pending
		// batch and receive a result for the wrong parameter.
		go callOnce("third", firstExcludeGCBarriers)

		re.Eventually(func() bool { return executionCount.Load() >= 2 }, time.Second, 10*time.Millisecond)
		re.Equal(
			int64(2),
			executionCount.Load(),
			"calls with different excludeGCBarriers values should use different OrderedSingleFlight instances",
		)

		select {
		case res := <-ch:
			re.FailNowf("expected all invocations to stay blocked before finish failpoint is released", "caller: %s, excludeGCBarriers: %v, result: %v, err: %v", res.caller, res.excludeGCBarriers, res.gcStates, res.err)
		case <-time.After(100 * time.Millisecond):
		}

		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/gc/onGetAllKeyspacesGCStatesFinish"))
		finishFailpointEnabled = false

		fullCallCount := 0
		excludeCallCount := 0
		for range 3 {
			var res result
			select {
			case res = <-ch:
			case <-time.After(time.Second):
				re.FailNow("GetAllKeyspacesGCStates blocked while expected to return")
			}
			re.NoError(res.err)
			if res.excludeGCBarriers {
				excludeCallCount++
				re.Empty(res.gcStates[keyspaceID].GCBarriers)
			} else {
				fullCallCount++
				re.Len(res.gcStates[keyspaceID].GCBarriers, 1)
				re.Equal("b1", res.gcStates[keyspaceID].GCBarriers[0].BarrierID)
				re.Equal(uint64(25), res.gcStates[keyspaceID].GCBarriers[0].BarrierTS)
			}
		}

		expectedFullCalls := 1
		expectedExcludeCalls := 2
		expectedFullExecs := fullExecBefore + 1
		expectedExcludeExecs := excludeExecBefore + 2
		if !firstExcludeGCBarriers {
			expectedFullCalls = 2
			expectedExcludeCalls = 1
			expectedFullExecs = fullExecBefore + 2
			expectedExcludeExecs = excludeExecBefore + 1
		}
		re.Equal(expectedFullCalls, fullCallCount)
		re.Equal(expectedExcludeCalls, excludeCallCount)
		re.Equal(expectedFullExecs, g.scanWithBarriers.ExecCount())
		re.Equal(expectedExcludeExecs, g.scanWithoutBarriers.ExecCount())
	}

	runScenario(false)
	runScenario(true)
}

func TestGetAllKeysapcesGCStatesOnTooManyKeyspaces(t *testing.T) {
	re := require.New(t)

	const totalKeyspaces = keyspace.IteratorLoadingBatchSize * 3

	opt := newGCStateManagerForTestOptions{
		specifyInitialKeyspaces: make([]*keyspace.CreateKeyspaceByIDRequest, 0, totalKeyspaces),
	}
	opt.generateKeyspacesByCount(totalKeyspaces)

	_, _, gcStateManager, clean, cancel := newGCStateManagerForTest(t, opt)
	defer func() {
		cancel()
		clean()
	}()

	gcStates, err := gcStateManager.GetAllKeyspacesGCStates(context.Background(), false)
	re.Len(gcStates, totalKeyspaces+2) // Including the null keyspace, the default keyspace or the system keyspace.

	re.NoError(err)
	keyspaceIDs := make([]uint32, 0, len(gcStates))
	for keyspaceID, gcState := range gcStates {
		re.Equal(keyspaceID, gcState.KeyspaceID)
		keyspaceIDs = append(keyspaceIDs, keyspaceID)
	}
	slices.Sort(keyspaceIDs)

	expectedKeyspaceIDs := make([]uint32, 0, len(gcStates))
	if !kerneltype.IsNextGen() {
		expectedKeyspaceIDs = append(expectedKeyspaceIDs, constant.DefaultKeyspaceID)
	}
	for i := range totalKeyspaces {
		expectedKeyspaceIDs = append(expectedKeyspaceIDs, uint32(i+1))
	}
	if kerneltype.IsNextGen() {
		expectedKeyspaceIDs = append(expectedKeyspaceIDs, constant.SystemKeyspaceID)
	}
	expectedKeyspaceIDs = append(expectedKeyspaceIDs, constant.NullKeyspaceID)
	re.Equal(expectedKeyspaceIDs, keyspaceIDs)
}

func newGCStateBenchmarkManager(b *testing.B, keyspaces int) *GCStateManager {
	b.Helper()
	logFile := testutil.InitTempFileLogger(b, "info")
	opt := newGCStateManagerForTestOptions{
		etcdServerCfgModifier: func(cfg *embed.Config) {
			cfg.LogOutputs = []string{logFile}
			cfg.LogLevel = "error"
		},
		etcdClientCfgModifier: func(cfg *clientv3.Config) {
			cfg.LogConfig.Level.SetLevel(zapcore.ErrorLevel)
		},
	}
	opt.generateKeyspacesByCount(keyspaces)
	_, _, manager, clean, cancel := newGCStateManagerForTest(b, opt)
	b.Cleanup(clean)
	b.Cleanup(cancel)
	return manager
}

func benchmarkGCStateParallelismName(parallelism int) string {
	if parallelism == 0 {
		return "SingleThread"
	}
	return fmt.Sprintf("P%d", parallelism)
}

func benchmarkGetAllKeyspacesGCStatesImpl(b *testing.B, excludeGCBarriers bool, keyspacesCount int, parallelism int) {
	re := require.New(b)
	gcStateManager := newGCStateBenchmarkManager(b, keyspacesCount)

	if parallelism == 0 {
		for b.Loop() {
			_, err := gcStateManager.GetAllKeyspacesGCStates(context.Background(), excludeGCBarriers)
			re.NoError(err)
		}
	} else {
		b.SetParallelism(parallelism)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, err := gcStateManager.GetAllKeyspacesGCStates(context.Background(), excludeGCBarriers)
				re.NoError(err)
			}
		})
	}
	b.StopTimer()
	g := gcStateManager.activeGeneration.Load()
	execCount := g.scanWithBarriers.ExecCount()
	if excludeGCBarriers {
		execCount = g.scanWithoutBarriers.ExecCount()
	}
	b.ReportMetric(float64(execCount), "exec/op")
	b.ReportMetric(1-float64(execCount)/float64(b.N), "reusing_rate")
}

func BenchmarkGetAllKeyspacesGCStates(b *testing.B) {
	for _, include := range []bool{true, false} {
		for _, keyspaces := range []int{1, 100} {
			for _, parallelism := range []int{0, 1, 8, 128} {
				name := fmt.Sprintf("IncludeGCBarriers=%t/KS%d/%s", include, keyspaces, benchmarkGCStateParallelismName(parallelism))
				b.Run(name, func(b *testing.B) {
					benchmarkGetAllKeyspacesGCStatesImpl(b, !include, keyspaces, parallelism)
				})
			}
		}
	}
}

func benchmarkGetGCStateImpl(b *testing.B, excludeGCBarriers bool, keyspacesCount int, parallelism int, concurrentWriteThreads int) {
	re := require.New(b)
	gcStateManager := newGCStateBenchmarkManager(b, keyspacesCount)

	stopWriteCh := make(chan struct{}, 1)
	var txnSafePointAlloc atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(concurrentWriteThreads)
	for range concurrentWriteThreads {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopWriteCh:
					return
				default:
				}
				nextTxnSafePoint := txnSafePointAlloc.Add(1)
				keyspaceID := rand.Uint32N(uint32(keyspacesCount)) + 1
				_, err := gcStateManager.AdvanceTxnSafePoint(b.Context(), keyspaceID, nextTxnSafePoint, time.Now())
				if err != nil {
					if errors.ErrorEqual(err, errs.ErrDecreasingTxnSafePoint) || errors.ErrorEqual(err, errs.ErrEtcdTxnConflict) {
						continue
					}
					b.Error(err)
					return
				}
			}
		}()
	}
	defer func() {
		close(stopWriteCh)
		wg.Wait()
	}()

	if parallelism == 0 {
		for b.Loop() {
			keyspaceID := rand.Uint32N(uint32(keyspacesCount)) + 1
			_, err := gcStateManager.GetGCState(b.Context(), keyspaceID, excludeGCBarriers)
			re.NoError(err)
		}
	} else {
		b.SetParallelism(parallelism)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				keyspaceID := rand.Uint32N(uint32(keyspacesCount)) + 1
				_, err := gcStateManager.GetGCState(b.Context(), keyspaceID, excludeGCBarriers)
				re.NoError(err)
			}
		})
	}
	b.StopTimer()
}

func BenchmarkGetGCState(b *testing.B) {
	for _, include := range []bool{true, false} {
		for _, keyspaces := range []int{1, 128} {
			for _, parallelism := range []int{0, 64} {
				for _, writers := range []int{0, 10} {
					name := fmt.Sprintf("IncludeGCBarriers=%t/KS%d/%s/W%d", include, keyspaces, benchmarkGCStateParallelismName(parallelism), writers)
					b.Run(name, func(b *testing.B) {
						benchmarkGetGCStateImpl(b, !include, keyspaces, parallelism, writers)
					})
				}
			}
		}
	}
}

func TestLegacyGCModeWarmupAndIndexedWatch(t *testing.T) {
	id := uint32(42)
	_, _, m, clean, cancel := newGCStateManagerForTest(t, newGCStateManagerForTestOptions{
		specifyInitialKeyspaces: []*keyspace.CreateKeyspaceByIDRequest{{ID: &id, Name: "legacy", Config: map[string]string{"safe_point_version": "v2"}}},
		useNextGenGC:            true,
		warmupConcurrency:       4,
		beforeLeader: func(client *clientv3.Client) {
			provider := endpoint.NewStorageEndpoint(kv.NewEtcdKVBase(client), nil).GetGCStateProvider()
			require.NoError(t, provider.RunInGCStateTransaction(t.Context(), func(wb *endpoint.GCStateWriteBatch) error {
				if err := wb.SetTxnSafePoint(42, 20); err != nil {
					return err
				}
				return wb.SetGCSafePoint(42, 15)
			}))
		},
	})
	defer clean()
	defer cancel()
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	select {
	case <-m.generation.warmup.done:
	case <-ctx.Done():
		t.Fatal("legacy GC warmup timed out")
	}
	cached, ok := m.gcStateCache.load(42)
	require.True(t, ok, "warmup must recognize the legacy independent scope")
	require.Equal(t, uint64(20), cached.TxnSafePoint)
	require.Equal(t, uint64(15), cached.GCSafePoint)
	watcher, err := m.WatchGCStates(ctx, false)
	require.NoError(t, err)
	defer watcher.Close()
	found := false
	for !found {
		changes, err := watcher.RecvBatch(16)
		require.NoError(t, err)
		for _, change := range changes {
			state := mustUpsert(t, change)
			if state.KeyspaceID == 42 {
				require.True(t, state.IsKeyspaceLevel)
				require.Equal(t, uint64(20), state.TxnSafePoint)
				require.Equal(t, uint64(15), state.GCSafePoint)
				found = true
			}
		}
	}
}
