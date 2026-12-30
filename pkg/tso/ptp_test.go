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
	"os"
	"sync"
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestPTPSampling(t *testing.T) {
	re := require.New(t)
	const ms = time.Millisecond
	f := newPTPFence(nil, 5*time.Second, 50*ms)
	initial := f.window.Load()
	s := ptpSampler{ptpFence: f}
	sample := func(local, phc, cost time.Duration) {
		s.observe(local, int64(phc), local+cost)
	}
	sample(0, 0, 0)
	// A slow read is not evidence of a clock anomaly and cannot replace the baseline.
	sample(10*ms, time.Hour, 25*ms)
	re.Same(initial, f.window.Load())
	sample(2*time.Second, 2030*ms, 0)
	re.Same(initial, f.window.Load())
	// The preceding baseline covers leases granted just before the 2s sample.
	// At 6s its own age exceeds the lease, but the cumulative gain is 60ms.
	sample(6*time.Second, 6060*ms, 0)
	re.Nil(f.window.Load())
	sample(7*time.Second, 7060*ms, 25*ms)
	re.Nil(f.window.Load())
	sample(8*time.Second, 8060*ms, 0)
	recovered := f.window.Load()
	re.NotNil(recovered)
	re.NotSame(initial, recovered)
	re.False(recovered.since.IsZero())
	// A persistent five minute difference is absorbed into the next baseline.
	sample(9*time.Second, 9060*ms+5*time.Minute, 0)
	re.Nil(f.window.Load())
	sample(10*time.Second, 10060*ms+5*time.Minute, 0)
	re.NotNil(f.window.Load())
	sample(11*time.Second, 10060*ms+5*time.Minute, 0)
	re.Nil(f.window.Load())
	sample(12*time.Second, 12*time.Second, 0)
	re.Nil(f.window.Load())
	sample(13*time.Second, 13*time.Second, 0)
	re.NotNil(f.window.Load())
}

func runPTPReadError(t *testing.T, s *ptpSampler) {
	t.Helper()
	before := promtestutil.ToFloat64(ptpErrors)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() { s.run(ctx, os.DevNull, time.Millisecond) })
	defer wg.Wait()
	defer cancel()
	require.Eventually(t, func() bool { return promtestutil.ToFloat64(ptpErrors) > before }, time.Second, time.Millisecond)
}

func TestPTPReadErrorPreservesWindow(t *testing.T) {
	const ms = time.Millisecond
	f := newPTPFence(nil, 5*time.Second, 50*ms)
	initial := f.window.Load()
	s := &ptpSampler{ptpFence: f}
	s.observe(0, 0, 0)
	s.observe(time.Second, int64(1030*ms), time.Second)
	runPTPReadError(t, s)
	require.Same(t, initial, f.window.Load())
	// The 30 ms gain before the outage still counts toward the threshold.
	s.observe(2*time.Second, int64(2050*ms), 2*time.Second)
	require.Nil(t, f.window.Load())
}

// afterReadKV pauses a sealed round before its result is applied.
type afterReadKV struct {
	clientv3.KV
	after func()
}

func (kv afterReadKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	resp, err := kv.KV.Get(ctx, key, opts...)
	kv.after()
	return resp, err
}

func TestPTPConfirmationRounds(t *testing.T) {
	re := require.New(t)
	kgm := newPTPGroup(t)
	ctx, cancel := context.WithTimeout(kgm.ctx, 5*time.Second)
	defer cancel()
	a, f := kgm.allocators[0], kgm.fence
	state := a.timestampOracle.state.Load()
	re.NotNil(state)
	window := &ptpWindow{since: time.Now()}
	f.window.Store(window)
	// Canceling GetMinTS must leave the other request waiting for the next round.
	// Only the second round can use the new keepalive to restore the grant.
	last := make(chan error, 1)
	first := true
	f.client = afterReadKV{KV: kgm.etcdClient.KV, after: func() {
		if !first {
			assert.NotSame(t, window, state.grant.Load())
			return
		}
		first = false
		a.member.GetLeadership().Keep(ctx)
		assert.Eventually(t, func() bool {
			start, _ := state.lease.Confirmation()
			return start.After(window.since)
		}, time.Second, time.Millisecond)

		canceled, stop := context.WithCancel(ctx)
		waiter := make(chan error, 1)
		go func() { _, _, _, err := kgm.GetMinTS(canceled); waiter <- err }()
		go func() { _, err := a.GenerateTSO(ctx, 1); last <- err }()
		assert.Eventually(t, func() bool { return len(f.waiters) == 3 }, time.Second, time.Millisecond)
		stop()
		assert.ErrorIs(t, <-waiter, context.Canceled)
	}}
	_, err := a.GenerateTSO(ctx, 1)
	re.NoError(err)
	select {
	case err := <-last:
		re.NoError(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	re.Same(window, state.grant.Load())
	re.Equal(int64(2), state.confirmations.ExecCount())

	// Shutdown is retryable for a live caller. A canceled caller above
	// receives its own context error instead.
	f.window.Store(nil)
	f.client = afterReadKV{KV: kgm.etcdClient.KV, after: kgm.cancel}
	ts, err := a.GenerateTSO(t.Context(), 1)
	re.ErrorContains(err, "not leader")
	re.Zero(ts)
}
