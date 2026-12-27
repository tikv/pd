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
	"fmt"
	"os"
	"slices"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/utils/etcdutil"
)

// A nil window forces quorum confirmation. Reopening publishes a different
// object so a request that spans a close and reopen still sees the revocation.
type ptpWindow struct {
	since time.Time
}

// ptpFence is shared by all allocators of one service. Only the sampler
// changes the window. Each allocator obtains its own grant within that window.
type ptpFence struct {
	window    atomic.Pointer[ptpWindow]
	maxLease  time.Duration
	threshold time.Duration
	requests  chan *confirmation
	done      <-chan struct{}
}

func newPTPFence(ctx context.Context, lease, threshold time.Duration) *ptpFence {
	f := &ptpFence{
		maxLease:  lease,
		threshold: threshold,
		requests:  make(chan *confirmation, maxPendingConfirmations),
		done:      ctx.Done(),
	}
	// At startup a successful campaign is sufficient, even if the first
	// device sample is delayed.
	f.window.Store(&ptpWindow{})
	return f
}

// Each initialization has its own identity. The grant belongs to a sampling
// window and can survive reinitialization only within the same election.
type timestampState struct {
	term  election.LeadershipTerm
	grant atomic.Pointer[ptpWindow]
}

func (f *ptpFence) bind(ls *election.Leadership, prev *timestampState) *timestampState {
	if f == nil {
		return &timestampState{}
	}
	term, ok := ls.CaptureTerm()
	if !ok || term.Lease() == nil || term.Lease().IsExpired() {
		return nil
	}
	state := &timestampState{term: term}
	if w := f.window.Load(); w != nil && w.since.IsZero() {
		state.grant.Store(w)
	} else if prev != nil && prev.term == term {
		state.grant.Store(prev.grant.Load())
	}
	return state
}

// deadline uses the request start, never the time its reply was applied.
// Cap the TTL at the history length covered by the process-wide sampler.
func (f *ptpFence) deadline(s *timestampState, window *ptpWindow) time.Time {
	if window == nil {
		return time.Time{}
	}
	start, expire := s.term.Lease().Confirmation()
	if !start.After(window.since) {
		return time.Time{}
	}
	return start.Add(min(expire.Sub(start), f.maxLease) - 2*f.threshold)
}

// The queue is local to one issuing process. A request joins only after
// reserving its range. Once drained it cannot share an earlier etcd read.
const maxPendingConfirmations = 1024

type confirmation struct {
	states   []*timestampState
	canceled <-chan struct{}
	result   chan error
}

// confirm reads the election keys for already reserved ranges. A read failure
// rejects the batch. A lost election invalidates just that lease, so each
// caller must still check that its own allocator is serving before returning.
func (f *ptpFence) confirm(ctx context.Context, states ...*timestampState) error {
	ptpConfirmations.Inc()
	req := &confirmation{states: states, canceled: ctx.Done(), result: make(chan error, 1)}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.done:
		return context.Canceled
	case f.requests <- req:
	default:
		ptpOverloaded.Inc()
		return errs.ErrGenerateTimestamp.FastGenByArgs("TSO " + errs.NotServedErr + ": confirmation queue full")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.done:
		return context.Canceled
	case err := <-req.result:
		if err != nil {
			return err
		}
		return ctx.Err()
	}
}

func (f *ptpFence) serveConfirmations(ctx context.Context, client clientv3.KV) {
	var batch []*confirmation
	for {
		select {
		case <-ctx.Done():
			return
		case first := <-f.requests:
			batch = append(batch[:0], first)
			// Freeze this round before issuing a read. There is one consumer.
			for range len(f.requests) {
				batch = append(batch, <-f.requests)
			}
			err := f.confirmBatch(ctx, client, batch)
			for _, req := range batch {
				req.result <- err
			}
			clear(batch)
		}
	}
}

// All claims are captured before the first read. A new keepalive cannot
// retroactively authorize a range whose confirmation was already in flight.
func (f *ptpFence) confirmBatch(ctx context.Context, client clientv3.KV, batch []*confirmation) error {
	window := f.window.Load()
	deadlines := make(map[*timestampState]time.Time)
	keys := make(map[string]*mvccpb.KeyValue)
	var ops []clientv3.Op
	for _, r := range batch {
		select {
		case <-r.canceled:
			continue
		default:
		}
		for _, s := range r.states {
			if _, ok := deadlines[s]; ok {
				continue
			}
			deadlines[s] = f.deadline(s, window)
			key := s.term.LeaderKey()
			if _, ok := keys[key]; !ok {
				keys[key] = nil
				ops = append(ops, clientv3.OpGet(key))
			}
		}
	}
	// Use explicit linearizable reads even for absent keys. No partial
	// results may affect leadership if a later chunk fails.
	if len(ops) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	for chunk := range slices.Chunk(ops, etcdutil.MaxEtcdTxnOps) {
		start := time.Now()
		resp, err := client.Txn(ctx).Then(chunk...).Commit()
		ptpConfirmDuration.Observe(time.Since(start).Seconds())
		if err != nil {
			ptpConfirmFailures.Inc()
			return fmt.Errorf("TSO %s: confirming election keys: %w", errs.NotServedErr, err)
		}
		for _, r := range resp.Responses {
			for _, kv := range r.GetResponseRange().Kvs {
				keys[string(kv.Key)] = kv
			}
		}
	}
	for s, until := range deadlines {
		if !s.term.Matches(keys[s.term.LeaderKey()]) {
			s.term.Lease().Invalidate()
			ptpTermLost.Inc()
			continue
		}
		if time.Until(until) > 0 && f.window.Load() == window && s.grant.Swap(window) != window {
			ptpRecovered.Inc()
		}
	}
	return nil
}

type ptpOffset struct {
	value int64
	end   time.Duration
}

type ptpSampler struct {
	*ptpFence
	lastPHC, lastOffset int64
	hasSample           bool
	minima              []ptpOffset
	nextWarning         time.Duration
}

// A lease may begin anywhere in the gap before the next usable sample.
// Retain the earlier offset until even the last such lease has expired.
func (s *ptpSampler) minOffset(end time.Duration) int64 {
	oldest := end - (s.maxLease - 2*s.threshold)
	for len(s.minima) > 0 && s.minima[0].end < oldest {
		s.minima = s.minima[1:]
	}
	for len(s.minima) > 0 && s.minima[len(s.minima)-1].value >= s.lastOffset {
		s.minima = s.minima[:len(s.minima)-1]
	}
	s.minima = append(s.minima, ptpOffset{value: s.lastOffset, end: end})
	return s.minima[0].value
}

// before and after are elapsed times on the same Go monotonic clock used
// for lease expiry. The device is sampled somewhere between them.
func (s *ptpSampler) observe(before time.Duration, phc int64, after time.Duration) {
	// Of the two thresholds reserved from the TTL, one covers undetected
	// gain, half bounds baseline error and half covers relative clock error.
	if after-before >= s.threshold/2 {
		ptpSlowReads.Inc()
		return
	}
	offset := phc - int64(before)
	if s.hasSample {
		gain := offset - s.minOffset(after)
		var reason string
		switch {
		case phc == s.lastPHC:
			reason = "clock_stalled"
		case phc < s.lastPHC:
			reason = "clock_backward"
		case gain >= int64(s.threshold):
			reason = "offset_exceeded"
		}
		if reason != "" {
			s.minima = s.minima[:0]
			if s.window.Swap(nil) != nil {
				ptpWindowOpen.Set(0)
				ptpFences.Inc()
				// A clock running at the wrong rate can trip every few samples.
				if after >= s.nextWarning {
					s.nextWarning = after + time.Minute
					log.Warn("PTP revoked local TSO grants", zap.String("reason", reason),
						zap.Duration("offset-gain", time.Duration(gain)), zap.Duration("threshold", s.threshold))
				}
			}
		} else if s.window.Load() == nil {
			s.window.Store(&ptpWindow{since: time.Now()})
			ptpWindowOpen.Set(1)
		}
		ptpComparisons.Inc()
	}
	s.lastPHC, s.lastOffset, s.hasSample = phc, offset, true
}

func (s *ptpSampler) run(ctx context.Context, path string, interval time.Duration) {
	origin := time.Now()
	var device *os.File
	closeDevice := func() {
		if device != nil {
			if err := device.Close(); err != nil {
				log.Warn("failed to close PTP device", zap.Error(err))
			}
			device = nil
		}
	}
	defer closeDevice()
	ptpWindowOpen.Set(1)
	defer ptpWindowOpen.Set(0)
	timer := time.NewTimer(0)
	defer timer.Stop()
	var failed, delayed bool
	var last time.Duration
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		var err error
		if device == nil {
			device, err = os.Open(path)
		}
		before := time.Since(origin)
		var phc int64
		if err == nil {
			phc, err = readPHC(device)
		}
		after := time.Since(origin)
		if err != nil {
			// A failed observation neither revokes grants nor clears a fence.
			closeDevice()
			ptpErrors.Inc()
			if !failed {
				log.Error("failed to read PTP clock", zap.String("path", path), zap.Error(err))
			}
			failed = true
			backoff := 10 * time.Second
			if s.hasSample {
				backoff = time.Second
			}
			timer.Reset(backoff)
			continue
		}
		s.observe(before, phc, after)
		if failed {
			log.Info("PTP device read succeeded after an error")
			last = before
		}
		late := after-last >= s.threshold || after-before >= s.threshold/2
		if late && !delayed {
			ptpDelayed.Inc()
			log.Warn("PTP sampling delayed", zap.Duration("interval", after-last), zap.Duration("read", after-before))
		}
		failed, delayed, last = false, late, after
		timer.Reset(interval)
	}
}
