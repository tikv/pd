// Copyright 2020 TiKV Project Authors.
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

package election

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sasha-s/go-deadlock"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/goleak"
	"google.golang.org/grpc"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
	// Deadlock detection stays enabled; its timers must not cross synctest bubbles.
	deadlock.Opts.TimerPool = deadlock.TimerPoolDisabled
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

const defaultLeaseTimeout = 1

func TestLeadership(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()

	// Campaign the same leadership
	leadership1 := NewLeadership(client, "/test_leader", "test_leader_1", "test_leader_1")
	leadership2 := NewLeadership(client, "/test_leader", "test_leader_2", "test_leader_2")

	// leadership1 starts first and get the leadership
	err := leadership1.Campaign(defaultLeaseTimeout, "test_leader_1")
	re.NoError(err)
	// leadership2 starts then and can not get the leadership
	err = leadership2.Campaign(defaultLeaseTimeout, "test_leader_2")
	re.Error(err)

	re.True(leadership1.Check())
	// leadership2 failed, so the check should return false
	re.False(leadership2.Check())

	testutil.Eventually(re, func() bool { return !leadership1.Check() })

	re.False(leadership1.Check())
	re.False(leadership2.Check())

	// Delete the leader key and campaign for leadership1
	deleteLeaderKeyByCurrentRevision(t, leadership1, client, "/test_leader")
	err = leadership1.Campaign(defaultLeaseTimeout, "test_leader_1")
	re.NoError(err)
	re.True(leadership1.Check())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go leadership1.Keep(ctx)

	// Renewals must preserve leadership beyond the original lease TTL.
	re.Never(func() bool { return !leadership1.Check() }, (defaultLeaseTimeout+1)*time.Second, 10*time.Millisecond)

	re.True(leadership1.Check())
	re.False(leadership2.Check())

	// Delete the leader key and re-campaign for leadership2
	deleteLeaderKeyByCurrentRevision(t, leadership1, client, "/test_leader")
	err = leadership2.Campaign(defaultLeaseTimeout, "test_leader_2")
	re.NoError(err)
	re.True(leadership2.Check())
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	go leadership2.Keep(ctx)

	re.Never(func() bool { return !leadership2.Check() }, (defaultLeaseTimeout+1)*time.Second, 10*time.Millisecond)

	re.False(leadership1.Check())
	re.True(leadership2.Check())

	// Test resetting the leadership.
	leadership1.Reset()
	leadership2.Reset()
	re.False(leadership1.Check())
	re.False(leadership2.Check())

	// Try to keep the reset leadership.
	leadership1.Keep(ctx)
	leadership2.Keep(ctx)

	// Check the lease.
	lease1 := leadership1.GetLease()
	re.Nil(lease1)
	lease2 := leadership2.GetLease()
	re.Nil(lease2)
}

func TestResetDoesNotClearNewLeadership(t *testing.T) {
	for _, leaderValue := range []string{"same_leader", "different_leader"} {
		t.Run(leaderValue, func(t *testing.T) {
			re := require.New(t)
			_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
			t.Cleanup(clean)
			leadership := NewLeadership(client, "/test_leader", "test_leader", "test_leader")
			t.Cleanup(leadership.Reset)
			re.NoError(leadership.Campaign(10, "same_leader"))
			leadership.Keep(t.Context())
			oldLease := leadership.GetLease()

			// Let the first Reset revoke the old leader key, but pause it before
			// Close returns. The election loop can reset the same lease meanwhile.
			const hook = "github.com/tikv/pd/pkg/election/afterRevokeLease"
			reached := make(chan struct{})
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			re.NoError(failpoint.EnableCall(hook, func(lease *Lease) {
				if lease == oldLease {
					close(reached)
					<-release
				}
			}))
			t.Cleanup(func() { re.NoError(failpoint.Disable(hook)) })
			wait := func(done <-chan struct{}) {
				t.Helper()
				select {
				case <-done:
				case <-time.After(10 * time.Second):
					t.Fatal("leadership reset did not reach the expected checkpoint")
				}
			}
			reset := func() <-chan struct{} {
				done := make(chan struct{})
				go func() {
					leadership.Reset()
					close(done)
				}()
				t.Cleanup(func() { unblock() })
				return done
			}
			firstReset := reset()
			wait(reached)
			wait(reset())
			re.False(leadership.Check())
			re.Empty(leadership.GetLeaderValue())

			// Re-election must not wait for the first Reset's blocking cleanup.
			re.NoError(leadership.Campaign(10, leaderValue))
			leadership.Keep(t.Context())
			newLease := leadership.GetLease()
			re.NotSame(oldLease, newLease)
			unblock()
			// Wait for the first Reset to finish its cleanup before asserting on
			// the re-elected leadership.
			wait(firstReset)

			re.Same(newLease, leadership.GetLease())
			re.True(leadership.Check())
			resp, err := leadership.LeaderTxn().Then(clientv3.OpPut("/test_value", "value")).Commit()
			re.NoError(err)
			re.True(resp.Succeeded, "the new leader must still be able to commit leader-guarded writes")
			re.Equal(leaderValue, leadership.GetLeaderValue())
		})
	}
}

func TestKeepDoesNotRestartLeaseDuringReset(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	t.Cleanup(clean)
	leadership := NewLeadership(client, "/test_leader", "test_leader", "test_leader")
	t.Cleanup(leadership.Reset)
	re.NoError(leadership.Campaign(10, "leader"))
	leadership.Keep(t.Context())
	oldLease := leadership.GetLease()

	const hook = "github.com/tikv/pd/pkg/election/beforeRevokeLease"
	reached := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	re.NoError(failpoint.EnableCall(hook, func(lease *Lease) {
		if lease == oldLease {
			close(reached)
			<-release
		}
	}))
	t.Cleanup(func() {
		unblock()
		re.NoError(failpoint.Disable(hook))
	})

	resetDone := make(chan struct{})
	go func() {
		leadership.Reset()
		close(resetDone)
	}()
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("leadership reset did not reach the expected checkpoint")
	}

	// Reset detaches the old lease before cleanup, so a late Keep cannot
	// install another keepalive context for the lease being closed.
	re.Nil(leadership.GetLease())
	leadership.Keep(t.Context())
	leadership.mu.Lock()
	keepAliveCancelFunc := leadership.keepAliveCancelFunc
	leadership.mu.Unlock()
	re.Nil(keepAliveCancelFunc)

	unblock()
	select {
	case <-resetDone:
	case <-time.After(10 * time.Second):
		t.Fatal("leadership reset did not finish")
	}

	// A replacement campaign publishes a fresh lease and can keep it normally.
	re.NoError(leadership.Campaign(10, "new_leader"))
	newLease := leadership.GetLease()
	re.NotNil(newLease)
	re.NotSame(oldLease, newLease)
	leadership.Keep(t.Context())
	leadership.mu.Lock()
	keepAliveCancelFunc = leadership.keepAliveCancelFunc
	leadership.mu.Unlock()
	re.NotNil(keepAliveCancelFunc)
}

func TestDeleteLeaderKeyByRevisionDoesNotDeleteChangedLeader(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()

	leaderKey := "/test_leader"
	leadership1 := NewLeadership(client, leaderKey, "test_leader_1", "test_leader_1")
	leadership2 := NewLeadership(client, leaderKey, "test_leader_2", "test_leader_2")

	err := leadership1.Campaign(defaultLeaseTimeout, "test_leader_1")
	re.NoError(err)
	resp, err := client.Get(context.Background(), leaderKey)
	re.NoError(err)
	re.Len(resp.Kvs, 1)
	oldRevision := resp.Kvs[0].ModRevision

	_, err = client.Delete(context.Background(), leaderKey)
	re.NoError(err)
	err = leadership2.Campaign(defaultLeaseTimeout, "test_leader_2")
	re.NoError(err)

	err = leadership1.DeleteLeaderKeyByRevision(oldRevision)
	re.Error(err)
	resp, err = client.Get(context.Background(), leaderKey)
	re.NoError(err)
	re.Len(resp.Kvs, 1)
	re.Equal("test_leader_2", string(resp.Kvs[0].Value))

	resp, err = client.Get(context.Background(), leaderKey)
	re.NoError(err)
	err = leadership2.DeleteLeaderKeyByRevision(resp.Kvs[0].ModRevision)
	re.NoError(err)
	resp, err = client.Get(context.Background(), leaderKey)
	re.NoError(err)
	re.Empty(resp.Kvs)

	err = leadership2.DeleteLeaderKeyByRevision(resp.Header.Revision)
	re.NoError(err)
}

func deleteLeaderKeyByCurrentRevision(t *testing.T, leadership *Leadership, client *clientv3.Client, leaderKey string) {
	resp, err := client.Get(context.Background(), leaderKey)
	require.NoError(t, err)
	revision := resp.Header.Revision
	if len(resp.Kvs) > 0 {
		revision = resp.Kvs[0].ModRevision
	}
	require.NoError(t, leadership.DeleteLeaderKeyByRevision(revision))
}

func TestExitWatch(t *testing.T) {
	re := require.New(t)
	leaderKey := "/test_leader"
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/election/fastTick", "return(true)"))
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/utils/etcdutil/fastTick", "return(true)"))
	// Case1: close the client before the watch loop starts
	checkExitWatch(t, leaderKey, func(_ *embed.Etcd, client *clientv3.Client, _ <-chan struct{}) func() {
		re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/election/delayWatcher", `pause`))
		client.Close()
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/election/delayWatcher"))
		return func() {}
	})
	// Case2: close the client when the watch loop is running
	checkExitWatch(t, leaderKey, func(_ *embed.Etcd, client *clientv3.Client, started <-chan struct{}) func() {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("leader watch did not start")
		}
		client.Close()
		return func() {}
	})
	// Case3: delete the leader key
	checkExitWatch(t, leaderKey, func(_ *embed.Etcd, client *clientv3.Client, _ <-chan struct{}) func() {
		leaderKey := leaderKey
		_, err := client.Delete(context.Background(), leaderKey)
		re.NoError(err)
		return func() {}
	})
	// Case4: close the server before the watch loop starts
	checkExitWatch(t, leaderKey, func(server *embed.Etcd, _ *clientv3.Client, _ <-chan struct{}) func() {
		re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/election/delayWatcher", `pause`))
		server.Close()
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/election/delayWatcher"))
		return func() {}
	})
	// Case5: close the server when the watch loop is running
	checkExitWatch(t, leaderKey, func(server *embed.Etcd, _ *clientv3.Client, started <-chan struct{}) func() {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("leader watch did not start")
		}
		server.Close()
		return func() {}
	})
	// Case6: transfer leader without client reconnection.
	checkExitWatch(t, leaderKey, func(server *embed.Etcd, client *clientv3.Client, _ <-chan struct{}) func() {
		cfg1 := server.Config()
		etcd2 := etcdutil.MustAddEtcdMember(t, &cfg1, client)
		cfg2 := etcd2.Config()
		etcd3 := etcdutil.MustAddEtcdMember(t, &cfg2, client)
		client2, err := etcdutil.CreateEtcdClient(nil, etcd2.Config().ListenClientUrls, etcdutil.TestEtcdClientPurpose, true)
		re.NoError(err)
		// close the original leader
		server.Server.HardStop()
		// wait new leader
		testutil.Eventually(re, func() bool {
			_, err := client2.Get(context.Background(), leaderKey, clientv3.WithLimit(1))
			return err == nil
		})
		// delete the leader key with the new client
		_, err = client2.Delete(context.Background(), leaderKey)
		re.NoError(err)
		return func() {
			etcd2.Close()
			etcd3.Close()
			client2.Close()
		}
	})
	// Case7: loss the quorum when the watch loop is running
	checkExitWatch(t, leaderKey, func(server *embed.Etcd, client *clientv3.Client, _ <-chan struct{}) func() {
		cfg1 := server.Config()
		etcd2 := etcdutil.MustAddEtcdMember(t, &cfg1, client)
		cfg2 := etcd2.Config()
		etcd3 := etcdutil.MustAddEtcdMember(t, &cfg2, client)

		resp2, err := client.MemberList(context.Background())
		re.NoError(err)
		re.Len(resp2.Members, 3)

		etcd2.Server.HardStop()
		etcd3.Server.HardStop()
		return func() {
			etcd2.Close()
			etcd3.Close()
		}
	})
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/election/fastTick"))
	re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/utils/etcdutil/fastTick"))
}

func checkExitWatch(t *testing.T, leaderKey string, injectFunc func(server *embed.Etcd, client *clientv3.Client, started <-chan struct{}) func()) {
	re := require.New(t)
	servers, client1, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	client2, err := etcdutil.CreateEtcdClient(nil, servers[0].Config().ListenClientUrls, etcdutil.TestEtcdClientPurpose, true)
	re.NoError(err)
	defer client2.Close()

	leadership1 := NewLeadership(client1, leaderKey, "test_leader_1", "test_leader_1")
	leadership2 := NewLeadership(client2, leaderKey, "test_leader_2", "test_leader_2")
	err = leadership1.Campaign(defaultLeaseTimeout, "test_leader_1")
	re.NoError(err)
	resp, err := client2.Get(context.Background(), leaderKey)
	re.NoError(err)
	started := make(chan struct{})
	notifyStarted := sync.OnceFunc(func() { close(started) })
	const hook = "github.com/tikv/pd/pkg/election/watchLeaderReady"
	re.NoError(failpoint.EnableCall(hook, notifyStarted))
	defer func() { re.NoError(failpoint.Disable(hook)) }()
	done := make(chan struct{})
	go func() {
		leadership2.Watch(context.Background(), resp.Header.Revision)
		done <- struct{}{}
	}()

	cleanFunc := injectFunc(servers[0], client2, started)
	defer cleanFunc()

	testutil.Eventually(re, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	})
}

func TestRequestProgress(t *testing.T) {
	checkWatcherRequestProgress := func(injectWatchChanBlock bool) {
		re := require.New(t)
		fname := testutil.InitTempFileLogger(t, "debug")
		servers, client1, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
		defer clean()
		client2, err := etcdutil.CreateEtcdClient(nil, servers[0].Config().ListenClientUrls, etcdutil.TestEtcdClientPurpose, true)
		re.NoError(err)
		defer client2.Close()

		leaderKey := "/test_leader"
		leadership1 := NewLeadership(client1, leaderKey, "test_leader_1", "test_leader_1")
		leadership2 := NewLeadership(client2, leaderKey, "test_leader_2", "test_leader_2")
		err = leadership1.Campaign(defaultLeaseTimeout, "test_leader_1")
		re.NoError(err)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		resp, err := client2.Get(ctx, leaderKey)
		re.NoError(err)
		go func() {
			leadership2.Watch(ctx, resp.Header.Revision)
		}()

		if injectWatchChanBlock {
			re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/election/watchChanBlock", "return(true)"))
			testutil.Eventually(re, func() bool {
				b, err := os.ReadFile(fname)
				re.NoError(err)
				l := string(b)
				return strings.Contains(l, "watch channel is blocked for a long time")
			})
			re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/election/watchChanBlock"))
		} else {
			testutil.Eventually(re, func() bool {
				b, err := os.ReadFile(fname)
				re.NoError(err)
				l := string(b)
				return strings.Contains(l, "watcher receives progress notify in watch loop")
			})
		}
	}
	checkWatcherRequestProgress(false)
	checkWatcherRequestProgress(true)
}

func TestCampaignTimes(t *testing.T) {
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	leadership := NewLeadership(client, "test_leader", "test_leader", "test_leader")

	synctest.Test(t, func(t *testing.T) {
		re := require.New(t)
		// all the campaign times are within the timeout.
		campaignTimesRecordTimeout = 10 * time.Second
		defer func() {
			campaignTimesRecordTimeout = 5 * time.Minute
		}()
		for range 3 {
			leadership.AddCampaignTimes()
			synctest.Sleep(100*time.Millisecond + time.Nanosecond)
		}
		re.Equal(3, leadership.GetCampaignTimesNum())

		// only the last 2 records are valid.
		campaignTimesRecordTimeout = 200 * time.Millisecond
		for range 3 {
			leadership.AddCampaignTimes()
			synctest.Sleep(100*time.Millisecond + time.Nanosecond)
		}
		re.Equal(2, leadership.GetCampaignTimesNum())

		synctest.Sleep(200*time.Millisecond + time.Nanosecond)
		// need to wait for the next addCampaignTimes to update the campaign time.
		re.Equal(2, leadership.GetCampaignTimesNum())
		// check campaign leader frequency.
		leadership.AddCampaignTimes()
		re.Equal(1, leadership.GetCampaignTimesNum())
	})
}

func TestWatchExitsAfterCompaction(t *testing.T) {
	re := require.New(t)
	fname := testutil.InitTempFileLogger(t, "info")
	servers, client1, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()

	client2, err := etcdutil.CreateEtcdClient(nil, servers[0].Config().ListenClientUrls, etcdutil.TestEtcdClientPurpose, true)
	re.NoError(err)
	defer client2.Close()

	leaderKey := "/test_watch_exits_after_compaction"
	ls1 := NewLeadership(client1, leaderKey, "leader1", "pd1")
	ls2 := NewLeadership(client2, leaderKey, "leader2", "pd2")

	// Subcase 1: when the watched leader is still alive, compaction retries watching instead of exiting.
	re.NoError(ls1.Campaign(defaultLeaseTimeout, "pd1"))
	keepCtx1, keepCancel1 := context.WithCancel(context.Background())
	defer keepCancel1()
	ls1.Keep(keepCtx1)
	defer ls1.Reset()

	resp1, err := client2.Get(context.Background(), leaderKey)
	re.NoError(err)
	re.Len(resp1.Kvs, 1)
	modRev1 := resp1.Kvs[0].ModRevision

	putResp, err := client1.Put(context.Background(), leaderKey+"/other", "v")
	re.NoError(err)
	_, err = client1.Compact(context.Background(), putResp.Header.Revision, clientv3.WithCompactPhysical())
	re.NoError(err)

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	done1 := make(chan struct{})
	go func() {
		ls2.Watch(ctx1, modRev1)
		close(done1)
	}()

	testutil.Eventually(re, func() bool {
		b, err := os.ReadFile(fname)
		re.NoError(err)
		return strings.Contains(string(b), "required revision has been compacted, retry watching current leader")
	})
	select {
	case <-done1:
		re.Fail("Watch should not exit on compaction while current leader is still alive")
	default:
	}

	re.NoError(ls1.DeleteLeaderKeyByRevision(modRev1))
	select {
	case <-done1:
	case <-time.After(5 * time.Second):
		cancel1()
		<-done1
		re.Fail("Watch did not exit after current leader was deleted")
	}
	keepCancel1()
	ls1.Reset()

	// Subcase 2: when the leader changed before compaction, Watch exits immediately.
	re.NoError(ls1.Campaign(defaultLeaseTimeout, "pd1-again"))
	resp2, err := client2.Get(context.Background(), leaderKey)
	re.NoError(err)
	re.Len(resp2.Kvs, 1)
	modRev2 := resp2.Kvs[0].ModRevision
	re.NoError(ls1.DeleteLeaderKeyByRevision(modRev2))

	ls3 := NewLeadership(client1, leaderKey, "leader3", "pd3")
	re.NoError(ls3.Campaign(defaultLeaseTimeout, "pd3"))
	keepCtx3, keepCancel3 := context.WithCancel(context.Background())
	defer keepCancel3()
	ls3.Keep(keepCtx3)
	defer ls3.Reset()

	resp3, err := client2.Get(context.Background(), leaderKey)
	re.NoError(err)
	_, err = client1.Compact(context.Background(), resp3.Header.Revision, clientv3.WithCompactPhysical())
	re.NoError(err)

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	done2 := make(chan struct{})
	go func() {
		ls2.Watch(ctx2, modRev2)
		close(done2)
	}()

	select {
	case <-done2:
	case <-time.After(5 * time.Second):
		cancel2()
		<-done2
		re.Fail("Watch did not exit after CompactRevision when leader changed")
	}
}

type cancelWatchStream struct {
	grpc.ClientStream
	readyCh  chan<- chan struct{}
	cancelCh chan struct{}
	watchID  int64
	created  bool
}

func (s *cancelWatchStream) RecvMsg(msg any) error {
	if s.created {
		select {
		case <-s.cancelCh:
			*msg.(*etcdserverpb.WatchResponse) = etcdserverpb.WatchResponse{
				WatchId:  s.watchID,
				Canceled: true,
			}
			s.cancelCh = nil
			return nil
		case <-s.Context().Done():
			return s.Context().Err()
		}
	}
	if err := s.ClientStream.RecvMsg(msg); err != nil {
		return err
	}
	resp := msg.(*etcdserverpb.WatchResponse)
	if resp.Created {
		s.watchID = resp.WatchId
		s.created = true
		s.cancelCh = make(chan struct{})
		s.readyCh <- s.cancelCh
	}
	return nil
}

func TestWatchExitsWhenChannelClosed(t *testing.T) {
	re := require.New(t)
	fname := testutil.InitTempFileLogger(t, "info")
	streamReady := make(chan chan struct{}, 4)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
		ClientCfgModifier: func(cfg *clientv3.Config) {
			cfg.DialOptions = append(cfg.DialOptions, grpc.WithChainStreamInterceptor(
				func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, stream grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
					cs, err := stream(ctx, desc, cc, method, opts...)
					if err != nil || method != "/etcdserverpb.Watch/Watch" {
						return cs, err
					}
					return &cancelWatchStream{
						ClientStream: cs,
						readyCh:      streamReady,
					}, nil
				},
			))
		},
	})
	defer clean()

	leaderKey := "/test_watch_exits_when_channel_closed"
	ls1 := NewLeadership(client, leaderKey, "leader1", "pd1")
	ls2 := NewLeadership(client, leaderKey, "leader2", "pd2")

	re.NoError(ls1.Campaign(defaultLeaseTimeout, "pd1"))
	keepCtx, keepCancel := context.WithCancel(context.Background())
	defer keepCancel()
	ls1.Keep(keepCtx)
	defer ls1.Reset()

	resp1, err := client.Get(context.Background(), leaderKey)
	re.NoError(err)
	re.Len(resp1.Kvs, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		ls2.Watch(ctx, resp1.Header.Revision+1)
		close(done)
	}()

	var cancelStream1 chan struct{}
	select {
	case cancelStream1 = <-streamReady:
	case <-time.After(5 * time.Second):
		re.Fail("Watch did not establish initial watch stream")
	}

	// Cancel the first watch stream while pd1 is still alive: Watch must retry rather than exit.
	close(cancelStream1)
	var cancelStream2 chan struct{}
	select {
	case cancelStream2 = <-streamReady:
	case <-time.After(5 * time.Second):
		re.Fail("Watch did not recreate watch stream after channel closed while leader was alive")
	}
	select {
	case <-done:
		re.Fail("Watch should not exit when channel closes while current leader is still alive")
	default:
	}

	// Delete pd1 while the second stream holds back server events, then close the channel.
	re.NoError(ls1.DeleteLeaderKeyByRevision(resp1.Kvs[0].ModRevision))
	close(cancelStream2)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		cancel()
		<-done
		re.Fail("Watch did not exit after watchChan closed with leader deleted")
	}

	b, err := os.ReadFile(fname)
	re.NoError(err)
	re.Contains(string(b), "watch channel is closed, retry watching current leader")
	re.Contains(string(b), "watch channel is closed, exit leader watch loop")
}
