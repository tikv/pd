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

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/utils/etcdutil"
)

func TestPTPSampling(t *testing.T) {
	re := require.New(t)
	const ms = time.Millisecond
	f := newPTPFence(t.Context(), 5*time.Second, 50*ms)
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

func TestPTPReadErrorPreservesWindow(t *testing.T) {
	for _, window := range []*ptpWindow{{}, nil} {
		f := newPTPFence(t.Context(), 5*time.Second, 50*time.Millisecond)
		f.window.Store(window)
		s := ptpSampler{ptpFence: f, hasSample: true, lastPHC: 123}
		before := promtestutil.ToFloat64(ptpErrors)
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() { s.run(ctx, os.DevNull, time.Millisecond) })
		require.Eventually(t, func() bool { return promtestutil.ToFloat64(ptpErrors) > before }, time.Second, time.Millisecond)
		cancel()
		wg.Wait()
		require.Same(t, window, f.window.Load())
		require.True(t, s.hasSample)
		require.Equal(t, int64(123), s.lastPHC)
	}
}

// beforeReadKV runs the test action after the batch is sealed.
type beforeReadKV struct {
	clientv3.KV
	before func(context.Context)
}

func (kv beforeReadKV) Txn(ctx context.Context) clientv3.Txn {
	kv.before(ctx)
	return kv.KV.Txn(ctx)
}

func TestPTPConfirmationRounds(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(clean)
	ls := election.NewLeadership(client, "/test-primary", "tso", "test")
	re.NoError(ls.Campaign(10, "primary"))
	t.Cleanup(ls.Reset)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := newPTPFence(ctx, 10*time.Second, 50*time.Millisecond)
	state := f.bind(ls, nil)
	re.NotNil(state)
	window := &ptpWindow{since: time.Now()}
	f.window.Store(window)
	// The worker is the only reader. Enqueue two requests after it has
	// sealed the first batch, then withdraw ownership before the second read.
	last := make(chan error, 1)
	first := true
	gate := beforeReadKV{KV: client.KV, before: func(readCtx context.Context) {
		if !first {
			assert.NotSame(t, window, state.grant.Load())
			_, err := client.Delete(readCtx, ls.GetLeaderKey())
			assert.NoError(t, err)
			return
		}
		first = false
		// This keepalive started after the read began. It can authorize
		// the next batch only.
		ls.Keep(ctx)
		assert.Eventually(t, func() bool {
			start, _ := state.term.Lease().Confirmation()
			return start.After(window.since)
		}, time.Second, time.Millisecond)

		canceled, stop := context.WithCancel(ctx)
		waiter := make(chan error, 1)
		go func() { waiter <- f.confirm(canceled, state) }()
		go func() { last <- f.confirm(ctx, state) }()
		assert.Eventually(t, func() bool { return len(f.requests) == 2 }, time.Second, time.Millisecond)
		stop()
		assert.ErrorIs(t, <-waiter, context.Canceled)
	}}
	var wg sync.WaitGroup
	wg.Go(func() { f.serveConfirmations(ctx, gate) })
	t.Cleanup(wg.Wait)
	re.NoError(f.confirm(ctx, state))
	select {
	case err := <-last:
		re.NoError(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	re.False(ls.Check())
}
