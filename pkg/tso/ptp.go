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
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/utils/syncutil"
	"github.com/tikv/pd/server/config"
)

// A nil window forces quorum confirmation. Reopening publishes a different
// object so a request that spans a close and reopen still sees the revocation.
type ptpWindow struct {
	since time.Time
}

// The sampler spans elections. Only a successful confirmation for the
// current initialization can restore its grant after the window reopens.
type ptpFence struct {
	window    atomic.Pointer[ptpWindow]
	maxLease  time.Duration
	threshold time.Duration
	client    clientv3.KV
	waiters   chan struct{}
}

// Bound both the read in progress and callers waiting for the next round.
const maxPendingConfirmations = 2 * 1024

func newPTPFence(client clientv3.KV, lease, threshold time.Duration) *ptpFence {
	f := &ptpFence{
		maxLease:  lease,
		threshold: threshold,
		client:    client,
		waiters:   make(chan struct{}, maxPendingConfirmations),
	}
	// At startup a successful campaign is sufficient, even if the first
	// device sample is delayed.
	f.window.Store(&ptpWindow{})
	return f
}

// Each initialization publishes a fresh identity. With PTP disabled only
// the identity is used. Within a term, a new initialization may inherit the
// grant, but not pending confirmations or in-flight physical ticks.
type timestampState struct {
	term          election.LeadershipTerm
	lease         *election.Lease
	grant         atomic.Pointer[ptpWindow]
	confirmations *syncutil.OrderedSingleFlight[bool]
}

// sameTerm permits reuse of a persisted window or a local grant. A timestamp
// range or physical tick requires the exact initialization instead.
func (s *timestampState) sameTerm(other *timestampState) bool {
	return other != nil && s.term == other.term
}

func (a *Allocator) newTimestampState() *timestampState {
	if a.fence == nil {
		return &timestampState{}
	}
	ls := a.member.GetLeadership()
	lease := ls.GetLease()
	term, ok := ls.CaptureTerm()
	// A concurrent campaign can replace the lease between the two loads.
	if !ok || term.LeaseID() != lease.GetID() || lease.IsExpired() {
		return nil
	}
	state := &timestampState{term: term, lease: lease, confirmations: syncutil.NewOrderedSingleFlight[bool]()}
	if w := a.fence.window.Load(); w != nil && w.since.IsZero() {
		state.grant.Store(w)
	} else if prev := a.timestampOracle.state.Load(); state.sameTerm(prev) {
		state.grant.Store(prev.grant.Load())
	}
	return state
}

// The sampler must retain offsets for at least as long as any local grant
// can remain valid. Use the same margin for both durations.
func (f *ptpFence) localLeaseDuration(ttl time.Duration) time.Duration {
	return ttl - 2*f.threshold
}

// deadline uses the request start, never the time its reply was applied.
// Cap the TTL at the history length covered by the process-wide sampler.
func (f *ptpFence) deadline(s *timestampState, window *ptpWindow) time.Time {
	if window == nil {
		return time.Time{}
	}
	start, expire := s.lease.Confirmation()
	if !start.After(window.since) {
		return time.Time{}
	}
	ttl := min(expire.Sub(start), f.maxLease)
	return start.Add(f.localLeaseDuration(ttl))
}

// Capture the lease deadline before reserving timestamps. A renewal that
// finishes during allocation cannot extend this request's local authority.
func (a *Allocator) generateTSOWithPTP(ctx context.Context, count uint32) (pdpb.Timestamp, error) {
	state := a.timestampOracle.state.Load()
	if state == nil {
		return pdpb.Timestamp{}, a.notLeaderErr()
	}
	grant := state.grant.Load()
	deadline := a.fence.deadline(state, grant)
	ts, err := a.reserveTSO(ctx, count)
	if err != nil {
		return ts, err
	}
	if err := ctx.Err(); err != nil {
		return pdpb.Timestamp{}, err
	}
	if !a.ownsTimestampState(state) {
		return pdpb.Timestamp{}, a.notLeaderErr()
	}
	// A later keepalive or a reopened window cannot authorize this range.
	if a.fence.window.Load() == grant && time.Until(deadline) > 0 {
		return ts, nil
	}
	if err := a.confirm(ctx, state); err != nil {
		return pdpb.Timestamp{}, err
	}
	return ts, nil
}

func (a *Allocator) ownsTimestampState(s *timestampState) bool {
	return a.timestampOracle.state.Load() == s && a.member.GetLeadership().GetLease() == s.lease &&
		a.ctx.Err() == nil
}

// confirm runs after reserving a range. OrderedSingleFlight seals a round
// before starting its read. Later reservations wait for a new read, and a
// different initialization never shares this one.
func (a *Allocator) confirm(ctx context.Context, s *timestampState) error {
	ptpConfirmations.Inc()
	f := a.fence
	select {
	case f.waiters <- struct{}{}:
		defer func() { <-f.waiters }()
	default:
		ptpOverloaded.Inc()
		return errs.ErrGenerateTimestamp.FastGenByArgs("TSO " + errs.NotServedErr + ": too many pending confirmations")
	}

	// Cancel just this waiter on request cancellation, and all waiters on
	// allocator shutdown. The last waiter cancels the shared read.
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(a.ctx, cancel)
	defer stop()
	valid, err := s.confirmations.Do(waitCtx, func(ctx context.Context) (bool, error) {
		return f.confirmTerm(ctx, s)
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.ctx.Err() != nil {
		return a.notLeaderErr()
	}
	if err != nil {
		return err
	}
	if !valid || !a.isServing() || !a.ownsTimestampState(s) {
		return a.notLeaderErr()
	}
	return nil
}

func (f *ptpFence) confirmTerm(ctx context.Context, s *timestampState) (bool, error) {
	// Capture the renewal at the start of this round. A later keepalive
	// cannot retroactively authorize the return to local allocation.
	window := f.window.Load()
	until := f.deadline(s, window)
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	start := time.Now()
	// A single-key Get is linearizable by default, including for a missing key.
	resp, err := f.client.Get(ctx, s.term.LeaderKey(), clientv3.WithKeysOnly())
	ptpConfirmDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		ptpConfirmFailures.Inc()
		return false, fmt.Errorf("TSO %s: confirming election key: %w", errs.NotServedErr, err)
	}
	// Every campaign attaches a fresh lease, even if the same member wins again.
	if len(resp.Kvs) == 0 || resp.Kvs[0].Lease != int64(s.term.LeaseID()) {
		s.lease.Invalidate()
		ptpTermLost.Inc()
		return false, nil
	}
	if time.Until(until) > 0 && f.window.Load() == window && s.grant.Swap(window) != window {
		ptpRecovered.Inc()
	}
	return true, nil
}

// The sampler belongs to the issuing process and survives leader changes.
func (f *ptpFence) startSampler(ctx context.Context, wg *sync.WaitGroup, opts config.TSOPTPConfig) {
	registerPTPMetrics()
	sampler := ptpSampler{ptpFence: f}
	wg.Go(func() { sampler.run(ctx, opts.DevicePath, opts.SampleInterval.Duration) })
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

// Only the sampler changes the window. Keep an open window's cutoff so
// repeated device errors don't invalidate grants earned during an outage.
func (s *ptpSampler) reopenWindow() {
	if s.window.Load() == nil {
		s.window.Store(&ptpWindow{since: time.Now()})
		ptpWindowOpen.Set(1)
	}
}

// A lease may begin anywhere in the gap before the next usable sample.
// Retain the earlier offset until even the last such lease has expired.
func (s *ptpSampler) minOffset(end time.Duration) int64 {
	oldest := end - s.localLeaseDuration(s.maxLease)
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
		} else {
			s.reopenWindow()
		}
		ptpComparisons.Inc()
	}
	s.lastPHC, s.lastOffset, s.hasSample = phc, offset, true
}

// A read error permits a fresh grant while retaining the last usable sample.
// Retry sooner after a device that was working becomes unavailable.
func (s *ptpSampler) onReadError() time.Duration {
	s.reopenWindow()
	ptpErrors.Inc()
	if s.hasSample {
		return time.Second
	}
	return 10 * time.Second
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
			backoff := s.onReadError()
			closeDevice()
			if !failed {
				log.Error("failed to read PTP clock", zap.String("path", path), zap.Error(err))
			}
			failed = true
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
