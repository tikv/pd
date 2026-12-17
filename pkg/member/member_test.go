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

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
)

func TestCheckPrimaryAfterIPReuse(t *testing.T) {
	defer goleak.VerifyNone(t)
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()

	replacement := NewParticipant(client, keypath.MsParam{ServiceName: constant.TSOServiceName})
	replacement.InitInfo(&tsopb.Participant{Id: 1, Name: "reused-address", ListenUrls: []string{"http://tso"}}, "test TSO")
	// The old process has stopped, but its election record remains until its lease expires.
	oldLease, err := client.Grant(t.Context(), 60)
	re.NoError(err)
	_, err = client.Put(t.Context(), replacement.GetElectionPath(), replacement.MemberValue(), clientv3.WithLease(oldLease.ID))
	re.NoError(err)

	primary, checkAgain := replacement.CheckPrimary()
	re.False(checkAgain)
	re.Nil(primary)
	re.Nil(replacement.GetLeadership().GetLease())
	after, err := client.Get(t.Context(), replacement.GetElectionPath())
	re.NoError(err)
	re.Empty(after.Kvs)

	re.NoError(replacement.Campaign(t.Context(), 60))
	defer replacement.Resign()
	replacement.PromoteSelf()
	re.True(replacement.IsServing())
	re.NotEqual(oldLease.ID, replacement.GetLeadership().GetLease().GetID())
	// Successful takeover while the old lease is still valid proves that recovery did not wait for expiry.
	ttl, err := client.TimeToLive(t.Context(), oldLease.ID)
	re.NoError(err)
	re.Positive(ttl.TTL)
}

func TestCheckPrimaryPreservesOtherParticipant(t *testing.T) {
	defer goleak.VerifyNone(t)
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	newParticipant := func(id uint64, name string) *Participant {
		p := NewParticipant(client, keypath.MsParam{ServiceName: constant.TSOServiceName})
		p.InitInfo(&tsopb.Participant{Id: id, Name: name, ListenUrls: []string{"http://" + name}}, "test TSO")
		return p
	}
	owner := newParticipant(1, "tso-owner")
	re.NoError(owner.Campaign(t.Context(), 10))
	owner.PromoteSelf()
	defer owner.Resign()
	before, err := client.Get(t.Context(), owner.GetElectionPath())
	re.NoError(err)
	re.Len(before.Kvs, 1)

	replacement := newParticipant(2, "tso-replacement")
	primary, checkAgain := replacement.CheckPrimary()
	re.False(checkAgain)
	re.NotNil(primary)
	re.Nil(replacement.GetLeadership().GetLease())
	re.True(owner.IsServing())
	after, err := client.Get(t.Context(), owner.GetElectionPath())
	re.NoError(err)
	re.Equal(before.Kvs, after.Kvs)

	owner.Resign()
	re.NoError(replacement.Campaign(t.Context(), 10))
	replacement.PromoteSelf()
	defer replacement.Resign()
	re.False(owner.IsServing())
	re.True(replacement.IsServing())
}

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
