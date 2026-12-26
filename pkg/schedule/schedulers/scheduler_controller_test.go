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

package schedulers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	sche "github.com/tikv/pd/pkg/schedule/core"
	"github.com/tikv/pd/pkg/schedule/types"
	"github.com/tikv/pd/pkg/storage"
)

type shutdownTestScheduler struct {
	Scheduler
	allow func() bool
	clean func()
}

func (s *shutdownTestScheduler) IsScheduleAllowed(sche.SchedulerCluster) bool {
	return s.allow()
}

func (s *shutdownTestScheduler) CleanConfig(sche.SchedulerCluster) {
	s.clean()
}

func TestRemoveSchedulerWaitsForLoopAndCleanup(t *testing.T) {
	re := require.New(t)
	clean, _, tc, oc := prepareSchedulersTest()
	t.Cleanup(clean)
	ctx, cancel := context.WithCancel(t.Context())
	store := storage.NewStorageWithMemoryBackend()
	c := NewController(ctx, tc, store, oc)
	scheduler, err := CreateScheduler(types.ShuffleLeaderScheduler, oc, store,
		ConfigSliceDecoder(types.ShuffleLeaderScheduler, []string{"", ""}))
	re.NoError(err)
	name := scheduler.GetName()

	loopEntered, resumeLoop := make(chan struct{}), make(chan struct{})
	cleanupEntered, resumeCleanup := make(chan struct{}), make(chan struct{})
	cleanupFinished := make(chan struct{})
	releaseLoop := sync.OnceFunc(func() { close(resumeLoop) })
	releaseCleanup := sync.OnceFunc(func() { close(resumeCleanup) })
	t.Cleanup(func() {
		cancel()
		releaseLoop()
		releaseCleanup()
		c.Wait()
	})
	blockLoop := sync.OnceFunc(func() {
		close(loopEntered)
		<-resumeLoop
	})
	s := &shutdownTestScheduler{
		Scheduler: scheduler,
		allow: func() bool {
			blockLoop()
			return false
		},
		clean: func() {
			defer close(cleanupFinished)
			close(cleanupEntered)
			<-resumeCleanup
		},
	}
	re.NoError(c.AddScheduler(s))
	sc := c.GetScheduler(name)
	initial, err := store.LoadSchedulerConfig(name)
	re.NoError(err)
	re.NotEmpty(initial)
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for scheduler shutdown progress")
		}
	}
	wait(loopEntered)
	type removalResult struct {
		err             error
		cleanupFinished bool
	}
	removed := make(chan removalResult, 1)
	go func() {
		result := removalResult{err: c.RemoveScheduler(name)}
		select {
		case <-cleanupFinished:
			result.cleanupFinished = true
		default:
		}
		removed <- result
	}()
	wait(sc.Ctx().Done())

	// Config deletion succeeds before the loop is canceled.
	value, err := store.LoadSchedulerConfig(name)
	re.NoError(err)
	re.Empty(value)
	releaseLoop()
	wait(cleanupEntered)
	select {
	case result := <-removed:
		t.Fatalf("removal returned before cleanup finished: %v", result.err)
	default:
	}

	// Pause requests must not mutate the old instance while its name is reserved.
	paused := make(chan [2]error, 1)
	go func() {
		paused <- [2]error{c.PauseOrResumeScheduler(name, 60), c.PauseOrResumeScheduler("all", 60)}
	}()
	select {
	case results := <-paused:
		re.ErrorIs(results[0], errs.ErrSchedulerNotFound)
		re.NoError(results[1])
		re.False(sc.IsPaused())
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for pause requests during scheduler removal")
	}

	releaseCleanup()
	select {
	case result := <-removed:
		re.NoError(result.err)
		re.True(result.cleanupFinished, "removal must wait for cleanup to finish")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for scheduler removal")
	}
	re.Nil(c.GetScheduler(name))
}

type evictionTest struct {
	*require.Assertions
	cluster *mockcluster.Cluster
	c       *Controller
}

func newEvictionTest(t *testing.T, stores int) *evictionTest {
	t.Helper()
	clean, _, cluster, oc := prepareSchedulersTest()
	t.Cleanup(clean)
	for id := 1; id <= stores; id++ {
		cluster.AddLeaderStore(uint64(id), 0)
	}
	ctx, cancel := context.WithCancel(t.Context())
	store := cluster.GetStorage()
	c := NewController(ctx, cluster, store, oc)
	t.Cleanup(func() {
		cancel()
		c.Wait()
	})
	return &evictionTest{require.New(t), cluster, c}
}

func (f *evictionTest) scheduler(typ types.CheckerSchedulerType, config string) Scheduler {
	s, err := CreateScheduler(typ, f.c.opController, f.cluster.GetStorage(), ConfigJSONDecoderForRestore([]byte(config)))
	f.NoError(err)
	return s
}

func (f *evictionTest) saved(name string) string {
	value, err := f.cluster.GetStorage().LoadSchedulerConfig(name)
	f.NoError(err)
	return value
}

func TestLeaderSchedulerStaleHandler(t *testing.T) {
	for _, typ := range []types.CheckerSchedulerType{types.EvictLeaderScheduler, types.GrantLeaderScheduler} {
		for _, handlerOnly := range []bool{true, false} {
			for _, concurrent := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/handler=%t/concurrent=%t", typ, handlerOnly, concurrent), func(t *testing.T) {
					f := newEvictionTest(t, 3)
					add, remove := f.c.AddScheduler, f.c.RemoveScheduler
					if handlerOnly {
						add, remove = f.c.AddSchedulerHandler, f.c.RemoveSchedulerHandler
					}
					config := []byte(`{"store-id-ranges":{"1":[{"start-key":"","end-key":""}],"2":[{"start-key":"","end-key":""}]}}`)
					s, err := CreateScheduler(typ, f.c.opController, f.cluster.GetStorage(), ConfigJSONDecoderForRestore(config), remove)
					f.NoError(err)
					f.NoError(add(s))
					store := f.cluster.GetStore(1)
					f.Equal(typ != types.EvictLeaderScheduler, store.AllowLeaderTransferIn())
					f.Equal(typ != types.GrantLeaderScheduler, store.AllowLeaderTransferOut())
					name := s.GetName()
					stale := f.c.GetSchedulerHandlers()[name]
					f.NotNil(stale)

					var cleanupErr error
					cleanup := func() {
						if handlerOnly {
							f.c.CleanSchedulerHandlers()
						} else {
							cleanupErr = remove(name)
						}
					}
					var wg sync.WaitGroup
					start := make(chan struct{})
					if concurrent {
						wg.Go(func() {
							<-start
							cleanup()
						})
					} else {
						cleanup()
					}
					deleted, posted := httptest.NewRecorder(), httptest.NewRecorder()
					wg.Go(func() {
						<-start
						stale.ServeHTTP(deleted, httptest.NewRequest(http.MethodDelete, "/delete/1", nil))
					})
					wg.Go(func() {
						<-start
						stale.ServeHTTP(posted, httptest.NewRequest(http.MethodPost, "/config", strings.NewReader(`{"store_id":3}`)))
					})
					close(start)
					wg.Wait()

					f.NoError(cleanupErr)
					f.NotContains(f.c.GetSchedulerHandlers(), name)
					for _, response := range []*httptest.ResponseRecorder{deleted, posted} {
						if concurrent {
							f.Contains([]int{http.StatusOK, http.StatusNotFound}, response.Code, response.Body.String())
						} else {
							f.Equal(http.StatusNotFound, response.Code, response.Body.String())
						}
					}
					for _, id := range []uint64{1, 2, 3} {
						store := f.cluster.GetStore(id)
						f.True(store.AllowLeaderTransferIn(), "store %d", id)
						f.True(store.AllowLeaderTransferOut(), "store %d", id)
					}
				})
			}
		}
	}
}

func TestLeaderSchedulerDeleteRollbackDuringCleanup(t *testing.T) {
	for _, typ := range []types.CheckerSchedulerType{types.EvictLeaderScheduler, types.GrantLeaderScheduler} {
		for _, cleanupFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/cleanup-first=%t", typ, cleanupFirst), func(t *testing.T) {
				f := newEvictionTest(t, 1)
				entered, finish := make(chan struct{}), make(chan struct{})
				release := sync.OnceFunc(func() { close(finish) })
				defer release()
				remove := func(string) error {
					close(entered)
					<-finish
					return errors.New("failed to remove scheduler")
				}
				s, err := CreateScheduler(typ, f.c.opController, f.cluster.GetStorage(), ConfigSliceDecoder(typ, []string{"1"}), remove)
				f.NoError(err)
				f.NoError(f.c.AddSchedulerHandler(s))
				stale := f.c.GetSchedulerHandlers()[s.GetName()]
				deleted := httptest.NewRecorder()
				done := make(chan struct{})
				go func() {
					defer close(done)
					stale.ServeHTTP(deleted, httptest.NewRequest(http.MethodDelete, "/delete/1", nil))
				}()
				select {
				case <-entered:
				case <-done:
					t.Fatalf("DELETE returned before calling removal: %s", deleted.Body.String())
				}

				if cleanupFirst {
					f.c.CleanSchedulerHandlers()
				} else {
					posted := httptest.NewRecorder()
					stale.ServeHTTP(posted, httptest.NewRequest(http.MethodPost, "/config", strings.NewReader(`{"store_id":1}`)))
					f.Equal(http.StatusOK, posted.Code, posted.Body.String())
				}
				release()
				<-done
				f.Equal(http.StatusInternalServerError, deleted.Code, deleted.Body.String())
				f.c.CleanSchedulerHandlers()
				store := f.cluster.GetStore(1)
				f.True(store.AllowLeaderTransferIn())
				f.True(store.AllowLeaderTransferOut())
			})
		}
	}
}

func TestSchedulerControllerEvictionCleanupDuringSchedule(t *testing.T) {
	for _, handler := range []bool{false, true} {
		t.Run(fmt.Sprintf("handler=%t", handler), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newEvictionTest(t, 1)
				setStoreSlowScore(f.cluster, 1, 100)
				s := f.scheduler(types.EvictSlowStoreScheduler, "{}")
				const hook = "github.com/tikv/pd/pkg/schedule/schedulers/beforeAddEvictedStores"
				entered, resume := make(chan struct{}), make(chan struct{})
				defer close(resume)
				f.NoError(failpoint.EnableCall(hook, func() {
					close(entered)
					<-resume
				}))
				t.Cleanup(func() { f.NoError(failpoint.Disable(hook)) })
				remove := f.c.RemoveScheduler
				if handler {
					f.NoError(f.c.AddSchedulerHandler(s))
					remove = f.c.RemoveSchedulerHandler
					go s.Schedule(f.cluster, false)
				} else {
					f.NoError(f.c.AddScheduler(s))
				}
				<-entered
				name := s.GetName()
				if !handler {
					f.cluster.AddLeaderStore(2, 0)
					f.NoError(f.cluster.GetStorage().SaveSchedulerConfig(name, []byte(`{"evict-stores":[2]}`)))
					f.NoError(f.c.ReloadSchedulerConfig(name))
					f.True(f.cluster.GetStore(2).EvictedAsSlowStore())
				}
				removed := make(chan error, 1)
				go func() { removed <- remove(name) }()
				synctest.Wait()
				f.Empty(f.saved(name))
				resume <- struct{}{}
				f.NoError(<-removed)
				synctest.Wait()
				f.Empty(f.saved(name))
				requireSlowMarkCleared(f.Assertions, f.cluster, 1)
				if !handler {
					requireSlowMarkCleared(f.Assertions, f.cluster, 2)
				}
			})
		})
	}
}
