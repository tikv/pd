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

package member

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/types"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"

	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestWaitForEtcdLeader(t *testing.T) {
	defer goleak.VerifyNone(t)
	for _, tc := range []struct {
		name   string
		term   uint64
		leader uint64
		err    error
	}{
		{"election completes", 2, 0, nil},
		{"leader clears before term applies", 1, 0, nil},
		{"election canceled", 2, 0, context.Canceled},
		{"election times out", 2, 0, context.DeadlineExceeded},
		{"target already elected", 2, 2, nil},
		{"different successor", 1, 3, errs.ErrNotLeader},
		{"ownership changed term", 2, 1, errs.ErrNotLeader},
		{"local leader waits", 1, 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			status := &testRaftStatus{term: tc.term, observed: make(chan struct{}, 1)}
			status.leader.Store(tc.leader)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- waitForEtcdLeader(ctx, status, 1, 2, time.Millisecond) }()
			select {
			case <-status.observed:
			case <-ctx.Done():
				t.Fatal("waiter did not observe the initial leader state")
			}
			switch tc.err {
			case nil:
				status.leader.Store(2)
			case context.Canceled:
				cancel()
			}
			select {
			case err := <-result:
				if tc.err == nil {
					re.NoError(err)
				} else {
					re.ErrorIs(err, tc.err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("waiter did not finish")
			}
		})
	}
}

type testRaftStatus struct {
	term     uint64
	leader   atomic.Uint64
	observed chan struct{}
}

func (*testRaftStatus) ID() types.ID           { return 1 }
func (*testRaftStatus) CommittedIndex() uint64 { return 0 }
func (*testRaftStatus) AppliedIndex() uint64   { return 0 }
func (s *testRaftStatus) Term() uint64         { return s.term }

func (s *testRaftStatus) Leader() types.ID {
	leader := s.leader.Load()
	// Capture the initial observation before the test changes the state.
	select {
	case s.observed <- struct{}{}:
	default:
	}
	return types.ID(leader)
}

func TestCheckLeaderAndPrimaryWithCompactedModRevision(t *testing.T) {
	// goleak.VerifyNone runs after clean() tears down embedded etcd and clients.
	defer goleak.VerifyNone(t, testutil.LeakOptions...)
	servers, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()

	verifyWatchAfterCompaction := func(
		t *testing.T,
		electionPath string,
		leadership *election.Leadership,
		checkFn func() (keyRev, watchRev int64, watch func(context.Context)),
		isCached func() bool,
	) {
		re := require.New(t)
		ctx := t.Context()
		keepCtx, keepCancel := context.WithCancel(ctx)
		defer keepCancel()
		leadership.Keep(keepCtx)
		defer leadership.Reset()

		getBefore, err := client.Get(ctx, electionPath)
		re.NoError(err)
		re.Len(getBefore.Kvs, 1)
		keyModRev := getBefore.Kvs[0].ModRevision

		putResp, err := client.Put(ctx, electionPath+"/compact-advance", "v")
		re.NoError(err)
		_, err = client.Compact(ctx, putResp.Header.Revision, clientv3.WithCompactPhysical())
		re.NoError(err)

		gotModRev, gotWatchRev, watchFn := checkFn()
		getAfter, err := client.Get(ctx, electionPath)
		re.NoError(err)
		re.Equal(keyModRev, gotModRev)
		re.Equal(getAfter.Header.Revision+1, gotWatchRev)

		watchCtx, watchCancel := context.WithCancel(ctx)
		defer watchCancel()
		watchDone := make(chan struct{})
		go func() {
			watchFn(watchCtx)
			close(watchDone)
		}()

		re.Eventually(isCached, 5*time.Second, 10*time.Millisecond)
		re.Never(func() bool {
			select {
			case <-watchDone:
				return true
			default:
				return false
			}
		}, 150*time.Millisecond, 20*time.Millisecond)

		re.NoError(leadership.DeleteLeaderKeyByRevision(gotModRev))
		select {
		case <-watchDone:
		case <-time.After(5 * time.Second):
			t.Fatal("watch did not exit after leader key deletion")
		}
		re.False(isCached())
	}

	t.Run("member_check_leader", func(t *testing.T) {
		re := require.New(t)
		m1 := NewMember(servers[0], client, 1)
		m1.InitMemberInfo("pd1", "pd1", "pd1")
		m2 := NewMember(servers[0], client, 2)
		m2.InitMemberInfo("pd2", "pd2", "pd2")
		re.NoError(m1.Campaign(t.Context(), 5))

		verifyWatchAfterCompaction(
			t,
			m1.GetElectionPath(),
			m1.GetLeadership(),
			func() (int64, int64, func(context.Context)) {
				leader, checkAgain := m2.CheckLeader()
				re.False(checkAgain)
				re.NotNil(leader)
				return leader.GetRevision(), leader.watchRevision, leader.Watch
			},
			func() bool { return m2.IsLeaderElected() },
		)
	})

	t.Run("participant_check_primary", func(t *testing.T) {
		re := require.New(t)
		msParam := keypath.MsParam{ServiceName: constant.TSOServiceName}
		p1 := NewParticipant(client, msParam)
		p1.InitInfo(&tsopb.Participant{Name: "tso1", Id: 1}, "primary election")
		p2 := NewParticipant(client, msParam)
		p2.InitInfo(&tsopb.Participant{Name: "tso2", Id: 2}, "primary election")
		re.NoError(p1.Campaign(t.Context(), 5))

		verifyWatchAfterCompaction(
			t,
			p1.GetElectionPath(),
			p1.GetLeadership(),
			func() (int64, int64, func(context.Context)) {
				primary, checkAgain := p2.CheckPrimary()
				re.False(checkAgain)
				re.NotNil(primary)
				return primary.GetRevision(), primary.watchRevision, primary.Watch
			},
			func() bool { return p2.IsPrimaryElected() },
		)
	})
}
