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

package tso

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

type initializationWindowStorage struct {
	loads       atomic.Int32
	mu          sync.Mutex
	window      time.Time
	loadEntered chan struct{}
	releaseLoad <-chan struct{}
}

func (s *initializationWindowStorage) LoadTimestamp(uint32) (time.Time, error) {
	s.loads.Add(1)
	s.mu.Lock()
	window, entered, release := s.window, s.loadEntered, s.releaseLoad
	s.loadEntered, s.releaseLoad = nil, nil
	s.mu.Unlock()
	if entered != nil {
		close(entered)
		<-release
	}
	return window, nil
}

func (s *initializationWindowStorage) SaveTimestamp(_ context.Context, _ uint32, window time.Time, _ *election.Leadership) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !window.After(s.window) {
		return &endpoint.TimestampWindowNotIncreasingError{Proposed: window, Previous: s.window}
	}
	s.window = window
	return nil
}

func (*initializationWindowStorage) DeleteTimestamp(context.Context, uint32) error { return nil }

func TestInitializationRejectsAdvancedWindow(t *testing.T) {
	for _, groupID := range []uint32{0, 1} {
		t.Run(strconv.FormatUint(uint64(groupID), 10), func(t *testing.T) {
			re := require.New(t)
			loaded, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			storage := &initializationWindowStorage{
				window: time.Now().Add(time.Hour), loadEntered: loaded, releaseLoad: resume,
			}
			allocator := NewAllocator(t.Context(), groupID, &mockElection{}, storage, &TestServiceConfig{
				TSOUpdatePhysicalInterval: time.Hour, TSOSaveInterval: time.Second,
			})
			defer allocator.Close()
			initialized := make(chan error, 1)
			go func() { initialized <- allocator.Initialize() }()
			defer release()
			select {
			case <-loaded:
			case <-time.After(5 * time.Second):
				re.FailNow("initialization did not load its timestamp window")
			}
			// The other mode's allocator can extend and serve this window while
			// initialization is still using the older LoadTimestamp result.
			storage.mu.Lock()
			storage.window = storage.window.Add(time.Hour)
			advanced := storage.window
			storage.mu.Unlock()
			release()
			re.Error(<-initialized, "a newer stored window must invalidate the stale initialization")
			re.False(allocator.IsInitialize())
			re.Equal(typeutil.ZeroTime, allocator.timestampOracle.getLastSavedTime())
			re.NoError(allocator.Initialize())
			physical, _ := allocator.timestampOracle.getTSO()
			re.True(physical.After(advanced), "retry must start beyond the newly loaded window")
		})
	}
}

func TestTimestampWindowRecoveryIsLimitedToNonDefaultUpdates(t *testing.T) {
	for _, groupID := range []uint32{0, 1} {
		for _, operation := range []string{"update", "reset"} {
			t.Run(fmt.Sprintf("%d/%s", groupID, operation), func(t *testing.T) {
				re := require.New(t)
				now := time.Now()
				persisted := now.Add(time.Hour)
				allocator := NewAllocator(t.Context(), groupID, &mockElection{}, &initializationWindowStorage{window: persisted}, &TestServiceConfig{
					TSOUpdatePhysicalInterval: time.Hour, TSOSaveInterval: time.Second,
				})
				defer allocator.Close()
				oracle := allocator.timestampOracle
				oracle.setTSOPhysical(now.Add(-time.Minute))
				cached := now.Add(-30 * time.Second)
				oracle.lastSavedTime.Store(cached)
				var err error
				if operation == "update" {
					_, err = oracle.updateTimestamp(t.Context(), intervalUpdate)
				} else {
					err = allocator.SetTSO(t.Context(), tsoutil.ComposeTS(now.Add(time.Minute).UnixMilli(), 0), true, true)
				}
				if groupID == 0 {
					re.Error(err)
					re.Equal(cached, oracle.getLastSavedTime())
				} else {
					re.NoError(err)
					re.Equal(persisted, oracle.getLastSavedTime())
				}
			})
		}
	}
}

func TestConcurrentFirstRequestsShareInitialization(t *testing.T) {
	re := require.New(t)
	storage := &initializationWindowStorage{}
	allocator := NewAllocator(t.Context(), 1, &mockElection{}, storage, &TestServiceConfig{
		TSOUpdatePhysicalInterval: time.Hour,
		TSOSaveInterval:           time.Second,
		MaxResetTSGap:             time.Hour,
	})
	defer allocator.Close()
	re.NoError(allocator.Initialize())
	storage.loads.Store(0)

	manager := &state{}
	manager.initialize()
	manager.allocators[1] = allocator
	loaded, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	storage.mu.Lock()
	storage.loadEntered, storage.releaseLoad = loaded, resume
	storage.mu.Unlock()
	var wg sync.WaitGroup
	defer func() {
		release()
		wg.Wait()
	}()

	const requests = 16
	allEntered := make(chan struct{})
	var entered atomic.Int32
	const fp = "github.com/tikv/pd/pkg/tso/beforeAllocatorInitialize"
	re.NoError(failpoint.EnableCall(fp, func(groupID uint32) {
		if groupID == 1 && entered.Add(1) == requests {
			close(allEntered)
		}
	}))
	t.Cleanup(func() { re.NoError(failpoint.Disable(fp)) })
	errs := make(chan error, requests)
	for range requests {
		wg.Go(func() { errs <- manager.markGroupRequested(1, allocator) })
	}
	for _, reached := range []<-chan struct{}{loaded, allEntered} {
		select {
		case <-reached:
		case <-time.After(5 * time.Second):
			re.FailNow("first requests did not reach the blocked initialization")
		}
	}
	release()
	wg.Wait()
	close(errs)
	for err := range errs {
		re.NoError(err)
	}
	re.Equal(int32(1), storage.loads.Load(), "concurrent first requests must share one storage read")
	re.NoError(manager.markGroupRequested(1, allocator))
	re.Equal(int32(1), storage.loads.Load(), "later requests must use the synchronized allocator")
	ts, err := allocator.GenerateTSO(t.Context(), 1)
	re.NoError(err)
	re.Positive(ts.Physical)
}

func TestAllocatorSerializesInitializationAndCatchUp(t *testing.T) {
	re := require.New(t)
	storage := &initializationWindowStorage{}
	allocator := NewAllocator(t.Context(), 11876, &mockElection{}, storage, &TestServiceConfig{
		TSOUpdatePhysicalInterval: time.Hour,
		TSOSaveInterval:           time.Second,
		MaxResetTSGap:             time.Hour,
	})
	defer allocator.Close()
	re.NoError(allocator.Initialize())

	loaded, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	storage.mu.Lock()
	storage.loadEntered, storage.releaseLoad = loaded, resume
	storage.mu.Unlock()
	var wg sync.WaitGroup
	defer func() {
		release()
		wg.Wait()
	}()
	var initializeErr, resetErr error
	wg.Go(func() {
		initializeErr = allocator.Initialize()
	})
	select {
	case <-loaded:
	case <-time.After(5 * time.Second):
		re.FailNow("initialization did not load the timestamp window")
	}

	// Catch-up must wait until initialization has finished using the loaded window.
	// Otherwise initialization combines that old window with catch-up's new cache
	// and attempts to persist a window older than the one catch-up just saved.
	catchUp := tsoutil.GenerateTimestamp(time.Now().Add(time.Minute), 1)
	resetStarted, resetDone := make(chan struct{}), make(chan struct{})
	wg.Go(func() {
		close(resetStarted)
		resetErr = allocator.SetTSO(t.Context(), tsoutil.GenerateTS(catchUp), true, true)
		close(resetDone)
	})
	<-resetStarted
	resetBeforeInitialization := false
	select {
	case <-resetDone:
		resetBeforeInitialization = true
	case <-time.After(100 * time.Millisecond):
	}
	release()
	wg.Wait()
	re.NoError(initializeErr, "catch-up must not invalidate a successfully loaded window")
	re.NoError(resetErr)
	re.False(resetBeforeInitialization, "catch-up completed while initialization still held an old window")
	ts, err := allocator.GenerateTSO(t.Context(), 1)
	re.NoError(err)
	re.Positive(tsoutil.CompareTimestamp(&ts, catchUp))
	persisted, err := storage.LoadTimestamp(11876)
	re.NoError(err)
	re.Greater(persisted.UnixMilli(), catchUp.Physical)
}

type staleUpdateElection struct {
	mockElection
	serving  atomic.Bool
	resigned chan struct{}
}

func (m *staleUpdateElection) IsServing() bool { return m.serving.Load() }
func (m *staleUpdateElection) PromoteSelf()    { m.serving.Store(true) }
func (m *staleUpdateElection) Resign() {
	m.serving.Store(false)
	close(m.resigned)
}

type staleUpdateStorage struct {
	failing atomic.Bool
	calls   atomic.Int32

	mu                  sync.Mutex
	finalFailureReached chan struct{}
	releaseFinalFailure <-chan struct{}
	nextSuccessfulSave  chan struct{}
}

func (*staleUpdateStorage) LoadTimestamp(uint32) (time.Time, error) {
	return typeutil.ZeroTime, nil
}

func (s *staleUpdateStorage) SaveTimestamp(context.Context, uint32, time.Time, *election.Leadership) error {
	if !s.failing.Load() {
		s.mu.Lock()
		nextSuccessfulSave := s.nextSuccessfulSave
		s.nextSuccessfulSave = nil
		s.mu.Unlock()
		if nextSuccessfulSave != nil {
			close(nextSuccessfulSave)
		}
		return nil
	}
	if s.calls.Add(1) == maxUpdateTSORetryCount {
		s.mu.Lock()
		finalFailureReached := s.finalFailureReached
		releaseFinalFailure := s.releaseFinalFailure
		s.mu.Unlock()
		close(finalFailureReached)
		if releaseFinalFailure != nil {
			<-releaseFinalFailure
		}
	}
	return errors.New("tso update failed")
}

func (*staleUpdateStorage) DeleteTimestamp(context.Context, uint32) error { return nil }

func (s *staleUpdateStorage) startFailures(releaseFinalFailure <-chan struct{}) <-chan struct{} {
	s.mu.Lock()
	s.finalFailureReached = make(chan struct{})
	s.releaseFinalFailure = releaseFinalFailure
	finalFailureReached := s.finalFailureReached
	s.mu.Unlock()
	s.calls.Store(0)
	s.failing.Store(true)
	return finalFailureReached
}

func (s *staleUpdateStorage) stopFailures() {
	s.failing.Store(false)
}

func (s *staleUpdateStorage) notifyOnNextSuccessfulSave() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextSuccessfulSave = make(chan struct{})
	return s.nextSuccessfulSave
}

func isSignaled(signal <-chan struct{}) bool {
	select {
	case <-signal:
		return true
	default:
		return false
	}
}

// TestAllocatorIgnoresStaleUpdateFailure is a regression test for #11086.
func TestAllocatorIgnoresStaleUpdateFailure(t *testing.T) {
	re := require.New(t)

	member := &staleUpdateElection{
		resigned: make(chan struct{}),
	}
	member.serving.Store(true)
	storage := &staleUpdateStorage{}
	allocator := NewAllocator(context.Background(), 11086, member, storage, &TestServiceConfig{
		TSOUpdatePhysicalInterval: time.Millisecond,
		TSOSaveInterval:           2 * time.Millisecond,
		MaxResetTSGap:             time.Hour,
	})
	defer allocator.Close()

	re.NoError(allocator.Initialize())
	releaseStaleFailure := make(chan struct{}, 1)
	defer close(releaseStaleFailure)
	staleFailure := storage.startFailures(releaseStaleFailure)
	testutil.Eventually(re, func() bool { return isSignaled(staleFailure) })

	// Reinitialize and promote before the old UpdateTSO returns its final error.
	member.serving.Store(false)
	storage.stopFailures()
	re.NoError(allocator.Initialize())
	nextSuccessfulSave := storage.notifyOnNextSuccessfulSave()
	member.PromoteSelf()
	releaseStaleFailure <- struct{}{}
	// The updater must handle the stale error before it can perform this save.
	testutil.Eventually(re, func() bool {
		return isSignaled(nextSuccessfulSave) || isSignaled(member.resigned)
	})
	re.False(isSignaled(member.resigned), "a stale update failure resigned the reinitialized allocator")
	re.True(allocator.IsInitialize(), "a stale update failure reset the reinitialized timestamp")

	_, err := allocator.GenerateTSO(context.Background(), 1)
	re.NoError(err)

	currentFailure := storage.startFailures(nil)
	testutil.Eventually(re, func() bool { return isSignaled(currentFailure) })
	testutil.Eventually(re, func() bool { return isSignaled(member.resigned) })
	re.False(allocator.IsInitialize())
}

// TestClosingAllocatorReturnsNotLeader checks that a closing allocator, which resets its timestamp
// before it resigns, fails the requests with the leader-change error, whether it starts to close
// before or while a request generates the TSO, and refuses to be initialized again.
func TestClosingAllocatorReturnsNotLeader(t *testing.T) {
	re := require.New(t)
	newAllocator := func() (*Allocator, *staleUpdateElection) {
		member := &staleUpdateElection{resigned: make(chan struct{})}
		member.serving.Store(true)
		allocator := NewAllocator(context.Background(), 1, member, &staleUpdateStorage{}, &TestServiceConfig{
			TSOUpdatePhysicalInterval: time.Millisecond,
			TSOSaveInterval:           2 * time.Millisecond,
			MaxResetTSGap:             time.Hour,
		})
		re.NoError(allocator.Initialize())
		_, err := allocator.GenerateTSO(context.Background(), 1)
		re.NoError(err)
		return allocator, member
	}

	// Closed before the request: the timestamp is reset while the member is still the primary.
	allocator, _ := newAllocator()
	allocator.Close()
	re.False(allocator.IsInitialize())
	start := time.Now()
	_, err := allocator.GenerateTSO(context.Background(), 1)
	re.ErrorContains(err, "not leader")
	// It fails at once instead of waiting for the timestamp to be initialized again.
	re.Less(time.Since(start), 200*time.Millisecond)
	// The first request of a keyspace group initializes the allocator, which a closed
	// allocator must refuse even though the member is still the primary.
	re.ErrorContains(allocator.Initialize(), "not leader")
	re.False(allocator.IsInitialize())
	re.Zero(promtestutil.ToFloat64(allocator.tsoAllocatorRoleGauge))

	// Closed and resigned after the serving check of the request.
	allocator, member := newAllocator()
	defer allocator.Close()
	fp := "github.com/tikv/pd/pkg/tso/afterGenerateTSOServingCheck"
	re.NoError(failpoint.EnableCall(fp, func() {
		allocator.Close()
		member.Resign()
	}))
	defer func() { re.NoError(failpoint.Disable(fp)) }()
	_, err = allocator.GenerateTSO(context.Background(), 1)
	re.ErrorContains(err, "not leader")
}
