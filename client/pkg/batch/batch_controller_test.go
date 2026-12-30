// Copyright 2024 TiKV Project Authors.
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

package batch

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

const testMaxBatchSize = 20

func TestAdjustBestBatchSize(t *testing.T) {
	re := require.New(t)
	bc := NewController[int](testMaxBatchSize, nil, nil)
	re.Equal(defaultBestBatchSize, bc.bestBatchSize)
	bc.AdjustBestBatchSize()
	re.Equal(defaultBestBatchSize-1, bc.bestBatchSize)
	// Clear the collected requests.
	bc.FinishCollectedRequests(nil, nil)
	// Push 10 requests - do not increase the best batch size.
	for i := range 10 {
		bc.pushRequest(i)
	}
	bc.AdjustBestBatchSize()
	re.Equal(defaultBestBatchSize-1, bc.bestBatchSize)
	bc.FinishCollectedRequests(nil, nil)
	// Push 15 requests, increase the best batch size.
	for i := range 15 {
		bc.pushRequest(i)
	}
	bc.AdjustBestBatchSize()
	re.Equal(defaultBestBatchSize, bc.bestBatchSize)
	bc.FinishCollectedRequests(nil, nil)
}

type testRequest struct {
	idx int
	err error
}

func TestFinishCollectedRequests(t *testing.T) {
	re := require.New(t)
	bc := NewController[*testRequest](testMaxBatchSize, nil, nil)
	// Finish with zero request count.
	re.Zero(bc.collectedRequestCount)
	bc.FinishCollectedRequests(nil, nil)
	re.Zero(bc.collectedRequestCount)
	// Finish with non-zero request count.
	requests := make([]*testRequest, 10)
	for i := range 10 {
		requests[i] = &testRequest{}
		bc.pushRequest(requests[i])
	}
	re.Equal(10, bc.collectedRequestCount)
	bc.FinishCollectedRequests(nil, nil)
	re.Zero(bc.collectedRequestCount)
	// Finish with custom finisher.
	for i := range 10 {
		requests[i] = &testRequest{}
		bc.pushRequest(requests[i])
	}
	bc.FinishCollectedRequests(func(idx int, tr *testRequest, err error) {
		tr.idx = idx
		tr.err = err
	}, context.Canceled)
	re.Zero(bc.collectedRequestCount)
	for i := range 10 {
		re.Equal(i, requests[i].idx)
		re.Equal(context.Canceled, requests[i].err)
		re.Nil(bc.collectedRequests[i])
	}
}

func TestFetchPendingRequests(t *testing.T) {
	ctx := t.Context()

	re := require.New(t)
	bc := NewController[int](testMaxBatchSize, nil, nil)
	requestCh := make(chan int, testMaxBatchSize+1)
	// Fetch a nil `tokenCh`.
	requestCh <- 1
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, nil, 0))
	re.Empty(requestCh)
	re.Equal(1, bc.collectedRequestCount)
	// Fetch a nil `tokenCh` with max batch size.
	for i := range testMaxBatchSize {
		requestCh <- i
	}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, nil, 0))
	re.Empty(requestCh)
	re.Equal(testMaxBatchSize, bc.collectedRequestCount)
	// Fetch a nil `tokenCh` with max batch size + 1.
	for i := range testMaxBatchSize + 1 {
		requestCh <- i
	}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, nil, 0))
	re.Len(requestCh, 1)
	re.Equal(testMaxBatchSize, bc.collectedRequestCount)
	// Drain the requestCh.
	<-requestCh
	// Fetch a non-nil `tokenCh`.
	tokenCh := make(chan struct{}, 1)
	requestCh <- 1
	tokenCh <- struct{}{}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0))
	re.Empty(requestCh)
	re.Equal(1, bc.collectedRequestCount)
	// Fetch a non-nil `tokenCh` with max batch size.
	for i := range testMaxBatchSize {
		requestCh <- i
	}
	tokenCh <- struct{}{}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0))
	re.Empty(requestCh)
	re.Equal(testMaxBatchSize, bc.collectedRequestCount)
	// Fetch a non-nil `tokenCh` with max batch size + 1.
	for i := range testMaxBatchSize + 1 {
		requestCh <- i
	}
	tokenCh <- struct{}{}
	re.NoError(bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0))
	re.Len(requestCh, 1)
	re.Equal(testMaxBatchSize, bc.collectedRequestCount)
	// Drain the requestCh.
	<-requestCh
}

func TestFetchPendingRequestsFillsBatchBeforeToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bc := NewController[int](testMaxBatchSize, nil, nil)
		requestCh := make(chan int, testMaxBatchSize)
		tokenCh := make(chan struct{}, 1)

		// Use the same controller twice to verify that the timestamp is refreshed on reuse.
		for range 2 {
			for i := range testMaxBatchSize {
				requestCh <- i
			}
			tokenReadyAt := time.Now().Add(time.Millisecond)
			go func() {
				// Fake time advances only after the collector fills the batch and blocks on the token.
				time.Sleep(time.Millisecond)
				tokenCh <- struct{}{}
			}()

			require.NoError(t, bc.FetchPendingRequests(t.Context(), requestCh, tokenCh, time.Hour))
			require.Equal(t, testMaxBatchSize, bc.GetCollectedRequestCount())
			require.Equal(t, tokenReadyAt, bc.GetExtraBatchingStartTime())
			require.Equal(t, tokenReadyAt, time.Now(), "a full batch does not wait for the batching timer")
			bc.FinishCollectedRequests(nil, nil)
		}
	})
}

func TestFetchPendingRequestsCancelsFullBatchBeforeToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		requests := []*testRequest{{}, {}}
		bc := NewController(len(requests), func(idx int, req *testRequest, err error) {
			req.idx, req.err = idx, err
		}, nil)
		requestCh := make(chan *testRequest, len(requests))
		for _, req := range requests {
			requestCh <- req
		}
		tokenCh := make(chan struct{}, 1)
		result := make(chan error, 1)
		go func() {
			result <- bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0)
		}()

		synctest.Wait()
		require.Equal(t, len(requests), bc.GetCollectedRequestCount())
		require.Empty(t, result)

		cancel()
		require.ErrorIs(t, <-result, ctx.Err())
		require.Zero(t, bc.GetCollectedRequestCount())
		require.Empty(t, tokenCh)
		for i, req := range requests {
			require.Equal(t, i, req.idx)
			require.ErrorIs(t, req.err, ctx.Err())
		}
	})
}

func TestFetchPendingRequestsWithFilter(t *testing.T) {
	for _, withToken := range []bool{false, true} {
		name := "without token"
		if withToken {
			name = "with token"
		}
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			bc := NewController[int](testMaxBatchSize, nil, nil)
			rejected := make(chan struct{}, 1)
			bc.SetRequestFilter(func(req int) bool {
				if req < 0 {
					rejected <- struct{}{}
					return false
				}
				return true
			})
			var tokenCh chan struct{}
			if withToken {
				tokenCh = make(chan struct{}, 1)
				tokenCh <- struct{}{}
			}
			requestCh := make(chan int, 1)
			resultCh := make(chan error, 1)
			go func() { resultCh <- bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0) }()
			if withToken {
				re.Eventually(func() bool { return len(tokenCh) == 0 }, time.Second, time.Millisecond)
			}
			requestCh <- -1
			select {
			case <-rejected:
			case <-ctx.Done():
				t.Fatal("request was not filtered")
			}
			// Rejecting the first request must keep waiting with the token already acquired.
			requestCh <- 1
			re.NoError(<-resultCh)
			re.Equal([]int{1}, bc.GetCollectedRequests())
			re.Empty(requestCh)
		})
	}
}

func TestFetchPendingRequestsRejectsAllRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		bc := NewController[int](testMaxBatchSize, nil, nil)
		bc.SetRequestFilter(func(int) bool {
			cancel()
			return false
		})
		requestCh := make(chan int, 1)
		tokenCh := make(chan struct{}, 1)
		tokenCh <- struct{}{}
		resultCh := make(chan error, 1)
		go func() { resultCh <- bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0) }()
		synctest.Wait()
		re.Empty(tokenCh)
		requestCh <- 1
		synctest.Wait()
		re.ErrorIs(<-resultCh, context.Canceled)
		re.Zero(bc.GetCollectedRequestCount())
		re.Empty(requestCh)
		re.Len(tokenCh, 1)
	})
}

func TestFetchPendingRequestsBoundsRejectedRequests(t *testing.T) {
	for _, name := range []string{"initial drain", "post-wait drain"} {
		t.Run(name, func(t *testing.T) {
			re := require.New(t)
			bc := NewController[int](testMaxBatchSize, nil, nil)
			bc.bestBatchSize = 2
			requestCh := make(chan int, 2)
			requestCh <- 1
			requestCh <- -1
			rejected := 0
			bc.SetRequestFilter(func(req int) bool {
				if req >= 0 {
					if req == 2 {
						requestCh <- -1
					}
					return true
				}
				rejected++
				if name == "post-wait drain" && rejected == testMaxBatchSize {
					// The next active request ends the timed wait and starts the second drain.
					requestCh <- 2
				} else if rejected < 3*testMaxBatchSize {
					// Keep canceled traffic available, with a cutoff so an unbounded drain fails promptly.
					requestCh <- -1
				}
				return false
			})
			wait := time.Duration(0)
			expected := []int{1}
			expectedRejected := testMaxBatchSize
			if name == "post-wait drain" {
				wait = time.Hour
				expected = append(expected, 2)
				expectedRejected *= 2
			}
			re.NoError(bc.FetchPendingRequests(t.Context(), requestCh, nil, wait))
			re.Equal(expected, bc.GetCollectedRequests())
			re.Equal(expectedRejected, rejected)
			re.Len(requestCh, 1)
		})
	}
}

func TestFetchRequestsWithTimerFiltersRequests(t *testing.T) {
	re := require.New(t)
	bc := NewController[int](2, nil, nil)
	bc.SetRequestFilter(func(req int) bool { return req >= 0 })
	requestCh := make(chan int, 4)
	for _, req := range []int{-1, 1, -2, 2} {
		requestCh <- req
	}
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	re.NoError(bc.FetchRequestsWithTimer(context.Background(), requestCh, timer))
	re.Equal([]int{1, 2}, bc.GetCollectedRequests())
	re.Empty(requestCh)
}

func TestFilterCollectedRequests(t *testing.T) {
	re := require.New(t)
	bc := NewController[*testRequest](testMaxBatchSize, nil, nil)
	requests := []*testRequest{{}, {}, {}, {}}
	for _, req := range requests {
		bc.pushRequest(req)
	}
	// A nil filter retains every request.
	bc.FilterCollectedRequests(nil)
	re.Equal(requests, bc.GetCollectedRequests())
	requests[0].err = context.Canceled
	requests[2].err = context.Canceled
	bc.FilterCollectedRequests(func(req *testRequest) bool { return req.err == nil })
	re.Equal([]*testRequest{requests[1], requests[3]}, bc.GetCollectedRequests())
	for _, req := range bc.collectedRequests[2:4] {
		re.Nil(req)
	}
}

func TestFetchWithCanceledContextDoesNotConsumeWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()

		bc := NewController[int](8, nil, nil)
		requestCh := make(chan int, 2)
		tokenCh := make(chan struct{}, 1)
		requestCh <- 1
		tokenCh <- struct{}{}

		for range 20 {
			re.ErrorIs(bc.FetchPendingRequests(canceledCtx, requestCh, tokenCh, 0), context.Canceled)
			re.Len(requestCh, 1)
			re.Len(tokenCh, 1)
			re.Equal(0, bc.GetCollectedRequestCount())

			timer := time.NewTimer(0)
			synctest.Wait()
			re.ErrorIs(bc.FetchRequestsWithTimer(canceledCtx, requestCh, timer), context.Canceled)
			timer.Stop()
			re.Len(requestCh, 1)
			re.Equal(0, bc.GetCollectedRequestCount())
		}
	})
}

type cancelOnErrContext struct {
	context.Context
	armed  atomic.Bool
	cancel context.CancelFunc
}

func (c *cancelOnErrContext) Err() error {
	if c.armed.CompareAndSwap(true, false) {
		c.cancel()
	}
	return c.Context.Err()
}

func TestFetchCancelsMidCollectionCleansUpAndStopsConsuming(t *testing.T) {
	t.Run("fetch pending stops draining and cleans up", func(t *testing.T) {
		for _, withToken := range []bool{false, true} {
			name := "without token"
			if withToken {
				name = "with token"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					re := require.New(t)
					for range 20 {
						ctx, cancel := context.WithCancel(t.Context())
						finished := make(map[*testRequest]int)
						bc := NewController[*testRequest](8, func(_ int, req *testRequest, err error) {
							req.err = err
							finished[req]++
						}, nil)
						bc.bestBatchSize = 2

						req1 := &testRequest{idx: 1}
						req2 := &testRequest{idx: 2}
						bc.SetRequestFilter(func(req *testRequest) bool {
							if req == req1 {
								cancel()
							}
							return true
						})

						requestCh := make(chan *testRequest, 2)
						var tokenCh chan struct{}
						if withToken {
							tokenCh = make(chan struct{}, 1)
							tokenCh <- struct{}{}
						}

						resultCh := make(chan error, 1)
						go func() {
							resultCh <- bc.FetchPendingRequests(ctx, requestCh, tokenCh, time.Second)
						}()
						// Ensure the token is acquired (when enabled) before requests arrive so
						// req1 enters fetchPendingRequestsLoop directly after pushRequest.
						synctest.Wait()
						if withToken {
							re.Empty(tokenCh)
						}

						requestCh <- req1
						requestCh <- req2
						re.ErrorIs(<-resultCh, context.Canceled)
						re.Len(requestCh, 1)
						re.Same(req2, <-requestCh)
						if withToken {
							re.Len(tokenCh, 1)
						}
						re.Zero(bc.GetCollectedRequestCount())
						re.Nil(bc.collectedRequests[0])
						re.Equal(1, finished[req1])
						re.ErrorIs(req1.err, context.Canceled)
						re.Zero(finished[req2])
					}
				})
			})
		}
	})

	t.Run("fetch pending stops during timed wait and post-wait drain", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			bestBatchSize int
		}{
			{name: "timed wait", bestBatchSize: 4},
			{name: "post-wait drain", bestBatchSize: 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					re := require.New(t)
					for range 20 {
						ctx, cancel := context.WithCancel(t.Context())
						var finished []*testRequest
						bc := NewController[*testRequest](8, func(_ int, req *testRequest, err error) {
							req.err = err
							finished = append(finished, req)
						}, nil)
						bc.bestBatchSize = tc.bestBatchSize

						req1 := &testRequest{idx: 1}
						req2 := &testRequest{idx: 2}
						req3 := &testRequest{idx: 3}
						requestCh := make(chan *testRequest, 4)
						tokenCh := make(chan struct{}, 1)
						bc.SetRequestFilter(func(req *testRequest) bool {
							if req == req2 {
								cancel()
							}
							return true
						})

						requestCh <- req1
						tokenCh <- struct{}{}
						resultCh := make(chan error, 1)
						go func() {
							resultCh <- bc.FetchPendingRequests(ctx, requestCh, tokenCh, time.Second)
						}()
						synctest.Wait()

						// req1 is collected and FetchPendingRequests is now in the timed wait.
						requestCh <- req2
						requestCh <- req3
						re.ErrorIs(<-resultCh, context.Canceled)
						re.Len(requestCh, 1)
						re.Same(req3, <-requestCh)
						re.Len(tokenCh, 1)
						re.Zero(bc.GetCollectedRequestCount())
						re.Equal([]*testRequest{req1, req2}, finished)
						re.ErrorIs(req1.err, context.Canceled)
						re.ErrorIs(req2.err, context.Canceled)
					}
				})
			})
		}
	})

	t.Run("full batch waiting for token returns token and cleans up on cancel", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			re := require.New(t)
			// Verify a full batch waiting for a token succeeds when the token arrives.
			bcOK := NewController[*testRequest](2, nil, nil)
			reqChOK := make(chan *testRequest, 2)
			tokChOK := make(chan struct{}, 1)
			reqChOK <- &testRequest{idx: 1}
			reqChOK <- &testRequest{idx: 2}
			resOK := make(chan error, 1)
			go func() {
				resOK <- bcOK.FetchPendingRequests(t.Context(), reqChOK, tokChOK, 0)
			}()
			synctest.Wait()
			re.Equal(2, bcOK.GetCollectedRequestCount())
			tokChOK <- struct{}{}
			re.NoError(<-resOK)
			re.Empty(tokChOK)
			re.Equal(2, bcOK.GetCollectedRequestCount())

			// Verify cancellation while blocked waiting for a token finishes collected requests.
			{
				ctx, cancel := context.WithCancel(t.Context())
				finished := 0
				bc := NewController[*testRequest](2, func(_ int, req *testRequest, err error) {
					req.err = err
					finished++
				}, nil)
				req1 := &testRequest{idx: 1}
				req2 := &testRequest{idx: 2}
				requestCh := make(chan *testRequest, 2)
				tokenCh := make(chan struct{}, 1)
				requestCh <- req1
				requestCh <- req2

				resultCh := make(chan error, 1)
				go func() {
					resultCh <- bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0)
				}()
				synctest.Wait()
				re.Empty(requestCh)
				re.Equal(2, bc.GetCollectedRequestCount())

				cancel()
				re.ErrorIs(<-resultCh, context.Canceled)
				re.Empty(tokenCh)
				re.Zero(bc.GetCollectedRequestCount())
				re.Equal(2, finished)
				re.ErrorIs(req1.err, context.Canceled)
				re.ErrorIs(req2.err, context.Canceled)
			}

			// Verify cancellation right as the token is acquired returns the token and finishes collected requests.
			{
				baseCtx, cancel := context.WithCancel(t.Context())
				ctx := &cancelOnErrContext{
					Context: baseCtx,
					cancel:  cancel,
				}
				finished := 0
				bc := NewController[*testRequest](2, func(_ int, req *testRequest, err error) {
					req.err = err
					finished++
				}, nil)
				req1 := &testRequest{idx: 1}
				req2 := &testRequest{idx: 2}
				requestCh := make(chan *testRequest, 2)
				tokenCh := make(chan struct{}, 1)
				requestCh <- req1
				requestCh <- req2

				resultCh := make(chan error, 1)
				go func() {
					resultCh <- bc.FetchPendingRequests(ctx, requestCh, tokenCh, 0)
				}()
				synctest.Wait()
				re.Empty(requestCh)
				re.Equal(2, bc.GetCollectedRequestCount())

				// Arm cancellation only after the goroutine is blocked waiting for tokenCh,
				// so the very next ctx.Err() call (immediately after acquiring tokenCh) cancels.
				ctx.armed.Store(true)
				tokenCh <- struct{}{}
				re.ErrorIs(<-resultCh, context.Canceled)
				re.Len(tokenCh, 1)
				re.Zero(bc.GetCollectedRequestCount())
				re.Equal(2, finished)
				re.ErrorIs(req1.err, context.Canceled)
				re.ErrorIs(req2.err, context.Canceled)
			}
		})
	})

	t.Run("fetch with timer stops consuming on mid-collection cancel", func(t *testing.T) {
		t.Run("during timed batching", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				for range 20 {
					ctx, cancel := context.WithCancel(t.Context())
					bc := NewController[int](8, nil, nil)
					bc.SetRequestFilter(func(req int) bool {
						if req == 1 {
							cancel()
						}
						return true
					})

					requestCh := make(chan int, 3)
					requestCh <- 1
					requestCh <- 2
					requestCh <- 3
					timer := time.NewTimer(time.Second)

					re.ErrorIs(bc.FetchRequestsWithTimer(ctx, requestCh, timer), context.Canceled)
					timer.Stop()
					re.Equal([]int{1}, bc.GetCollectedRequests())
					re.Len(requestCh, 2)
				}
			})
		})

		t.Run("during non-waiting drain", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				re := require.New(t)
				for range 20 {
					ctx, cancel := context.WithCancel(t.Context())
					bc := NewController[int](8, nil, nil)
					bc.SetRequestFilter(func(req int) bool {
						if req == 1 {
							cancel()
						}
						return true
					})

					requestCh := make(chan int, 3)
					requestCh <- 1
					requestCh <- 2
					requestCh <- 3
					timer := time.NewTimer(0)
					synctest.Wait()

					re.ErrorIs(bc.FetchRequestsWithTimer(ctx, requestCh, timer), context.Canceled)
					timer.Stop()
					re.Equal([]int{1}, bc.GetCollectedRequests())
					re.Len(requestCh, 2)
				}
			})
		})
	})
}
