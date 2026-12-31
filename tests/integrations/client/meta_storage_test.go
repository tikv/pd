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

package client_test

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/kvproto/pkg/meta_storagepb"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage"
	"github.com/tikv/pd/pkg/utils/grpcutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/tests"
)

func newWatchTestSDK(t *testing.T, endpoints []string) (pd.Client, <-chan context.Context) {
	t.Helper()
	rpcContexts := make(chan context.Context, 2)
	cli, err := pd.NewClientWithContext(t.Context(), caller.TestComponent, endpoints, pd.SecurityOption{},
		opt.WithGRPCDialOptions(grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, conn, method, opts...)
			if err == nil && (method == "/meta_storagepb.MetaStorage/Watch" || method == "/pdpb.PD/WatchGlobalConfig") {
				rpcContexts <- ctx
			}
			return stream, err
		})))
	require.NoError(t, err)
	t.Cleanup(cli.Close)
	return cli, rpcContexts
}

func TestMetaStorageClientSlowConsumer(t *testing.T) {
	re := require.New(t)
	_, etcd := newMetaStorageTestClient(t)
	cli, rpcContexts := newWatchTestSDK(t, etcd.Endpoints())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	key := []byte("/tidb/br-stream/sdk-slow")
	seed, err := cli.Put(ctx, key, []byte("0"))
	re.NoError(err)
	events, err := cli.Watch(ctx, key, opt.WithRev(seed.Header.Revision))
	re.NoError(err)
	var rpcCtx context.Context
	select {
	case rpcCtx = <-rpcContexts:
	case <-ctx.Done():
		t.Fatal("watch RPC did not start")
	}
	// Wait after each write so each update occupies one response in the buffer.
	for i := range cap(events) {
		if i > 0 {
			_, err = cli.Put(ctx, key, []byte(strconv.Itoa(i)))
			re.NoError(err)
		}
		re.Eventually(func() bool { return len(events) == i+1 }, 5*time.Second, time.Millisecond)
	}
	_, err = cli.Put(ctx, key, []byte("overflow"))
	re.NoError(err)
	select {
	case <-rpcCtx.Done():
	case <-ctx.Done():
		t.Fatal("full receive buffer did not cancel the watch RPC")
	}
	count := 0
	for response := range events {
		re.Len(response.Events, 1)
		re.Equal(strconv.Itoa(count), string(response.Events[0].Kv.Value))
		count++
	}
	re.Equal(cap(events), count)

	snapshot, err := cli.Get(ctx, key)
	re.NoError(err)
	re.Len(snapshot.Kvs, 1)
	re.Equal("overflow", string(snapshot.Kvs[0].Value))
	events, err = cli.Watch(ctx, key, opt.WithRev(snapshot.Header.Revision+1))
	re.NoError(err)
	_, err = cli.Put(ctx, key, []byte("resumed"))
	re.NoError(err)
	select {
	case response, ok := <-events:
		re.True(ok)
		re.Len(response.Events, 1)
		re.Equal("resumed", string(response.Events[0].Kv.Value))
	case <-ctx.Done():
		t.Fatal("watch did not resume after reloading the snapshot")
	}
}

func newMetaStorageTestClient(t *testing.T) (meta_storagepb.MetaStorageClient, *clientv3.Client) {
	t.Helper()
	re := require.New(t)
	cluster, err := tests.NewTestCluster(t.Context(), 1)
	re.NoError(err)
	t.Cleanup(cluster.Destroy)
	endpoints := runServer(re, cluster)
	conn, err := grpcutil.GetClientConn(t.Context(), endpoints[0], nil)
	re.NoError(err)
	t.Cleanup(func() { re.NoError(conn.Close()) })
	return meta_storagepb.NewMetaStorageClient(conn), cluster.GetLeaderServer().GetEtcdClient()
}

func TestMetaStorageBoundaries(t *testing.T) {
	cli, etcd := newMetaStorageTestClient(t)
	t.Run("out of scope", func(t *testing.T) { checkMetaStorageOutOfScope(t, cli, etcd) })
	t.Run("namespace reads and watches", func(t *testing.T) { checkMetaStorageNamespaces(t, cli, etcd) })
	t.Run("log backup writes", func(t *testing.T) { checkLogBackupWrites(t, cli, etcd) })
	t.Run("owner writes", func(t *testing.T) { checkMetaStorageOwnership(t, cli, etcd) })
}

func checkMetaStorageOutOfScope(t *testing.T, cli meta_storagepb.MetaStorageClient, etcd *clientv3.Client) {
	re := require.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	protected := keypath.ClusterPath() + "/meta-storage-protected"
	allowed := "resource_group/meta-storage-allowed"
	seed, err := etcd.Put(ctx, protected, "protected")
	re.NoError(err)
	_, err = etcd.Put(ctx, allowed, "allowed")
	re.NoError(err)

	watchCode := func(t *testing.T, key, end string) codes.Code {
		t.Helper()
		watchCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		watch, err := cli.Watch(watchCtx, &meta_storagepb.WatchRequest{
			Key: []byte(key), RangeEnd: []byte(end), StartRevision: seed.Header.Revision,
		})
		if err == nil {
			_, err = watch.Recv()
		}
		return status.Code(err)
	}
	for _, tc := range []struct{ name, key, end string }{
		{name: "protected key", key: protected},
		{name: "protected empty range", key: protected, end: protected},
		{name: "protected reversed range", key: protected, end: "/"},
		{name: "whole keyspace", key: "\x00", end: "\x00"},
		{name: "empty key", end: "\x00"},
		{name: "empty key and range"},
		{name: "unbounded allowed prefix", key: allowed, end: "\x00"},
		{name: "cross namespace", key: "/ms/", end: "resource_group0"},
		{name: "past prefix boundary", key: "resource_group/", end: "resource_group0\x00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			key, end := []byte(tc.key), []byte(tc.end)
			_, err := cli.Get(ctx, &meta_storagepb.GetRequest{Key: key, RangeEnd: end})
			re.Equal(codes.PermissionDenied, status.Code(err), "Get")
			_, err = cli.Delete(ctx, &meta_storagepb.DeleteRequest{Key: key, RangeEnd: end})
			re.Equal(codes.PermissionDenied, status.Code(err), "Delete")
			re.Equal(codes.PermissionDenied, watchCode(t, tc.key, tc.end), "Watch")
		})
	}
	_, err = cli.Put(ctx, &meta_storagepb.PutRequest{Key: []byte(protected), Value: []byte("overwritten")})
	re.Equal(codes.PermissionDenied, status.Code(err), "Put")
	backupKey := "/tidb/br-stream/meta-storage-bounds"
	_, err = cli.Get(ctx, &meta_storagepb.GetRequest{Key: []byte(backupKey), RangeEnd: []byte{0}})
	re.Equal(codes.PermissionDenied, status.Code(err), "Get unbounded backup metadata")
	for _, end := range []string{backupKey, "/", "\x00", "resource_group0"} {
		re.Equal(codes.PermissionDenied, watchCode(t, backupKey, end), "Watch end %q", end)
	}
	re.Equal("protected", string(requireEtcdKV(t, ctx, etcd, protected).Value))
	re.Equal("allowed", string(requireEtcdKV(t, ctx, etcd, allowed).Value))
}

type etcdKVSnapshot struct {
	Value       []byte
	Lease       int64
	ModRevision int64
}

func requireEtcdKV(t *testing.T, ctx context.Context, etcd *clientv3.Client, key string) etcdKVSnapshot {
	t.Helper()
	resp, err := etcd.Get(ctx, key)
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	kv := resp.Kvs[0]
	return etcdKVSnapshot{
		Value:       kv.Value,
		Lease:       kv.Lease,
		ModRevision: kv.ModRevision,
	}
}

func checkMetaStorageOwnership(t *testing.T, cli meta_storagepb.MetaStorageClient, etcd *clientv3.Client) {
	const groupID = 1
	const msPrefix = "/ms/"
	const resourcePrefix = "resource_group/"
	for _, tc := range []struct{ name, key, prefix string }{
		{"tso timestamp", keypath.TimestampPath(groupID), msPrefix},
		{"default tso primary", keypath.ElectionPath(&keypath.MsParam{ServiceName: constant.TSOServiceName}), msPrefix},
		{"keyspace group primary", keypath.ElectionPath(&keypath.MsParam{ServiceName: constant.TSOServiceName, GroupID: groupID}), msPrefix},
		{"scheduling primary", keypath.ElectionPath(&keypath.MsParam{ServiceName: constant.SchedulingServiceName}), msPrefix},
		{"resource manager primary", keypath.ElectionPath(&keypath.MsParam{ServiceName: constant.ResourceManagerServiceName}), msPrefix},
		{"expected primary", keypath.ExpectedPrimaryPath(&keypath.MsParam{ServiceName: constant.TSOServiceName}), msPrefix},
		{"service registry", keypath.RegistryPath(constant.RouterServiceName, "meta-storage-test"), msPrefix},
		{"controller config", keypath.ControllerConfigPath(), resourcePrefix},
		{"default resource group settings", "resource_group/settings/default", resourcePrefix},
		{"default resource group state", "resource_group/states/default", resourcePrefix},
		{"keyspace resource group settings", keypath.KeyspaceResourceGroupSettingPath(42, "default"), resourcePrefix},
		{"keyspace resource group state", keypath.KeyspaceResourceGroupStatePath(42, "default"), resourcePrefix},
		{"keyspace service limit", keypath.KeyspaceServiceLimitPath(42), resourcePrefix},
		{"region label", keypath.RegionLabelKeyPath("meta-storage-test"), strings.TrimSuffix(keypath.RegionLabelPathPrefix(), "/")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			key, upper := []byte(tc.key), []byte(clientv3.GetPrefixRangeEnd(tc.prefix))
			lease, err := etcd.Grant(ctx, 60)
			re.NoError(err)
			original := []byte("original")
			isTimestamp := tc.key == keypath.TimestampPath(groupID)
			expected := time.Now().Round(0)
			if isTimestamp {
				original = typeutil.Uint64ToBytes(uint64(expected.UnixNano()))
			}
			seed, err := etcd.Put(ctx, tc.key, string(original), clientv3.WithLease(lease.ID))
			re.NoError(err)
			unchanged := func(err error, op string) {
				re.Equal(codes.PermissionDenied, status.Code(err), op)
				kv := requireEtcdKV(t, ctx, etcd, tc.key)
				re.Equal(original, kv.Value)
				re.Equal(int64(lease.ID), kv.Lease)
				re.Equal(seed.Header.Revision, kv.ModRevision)
				if isTimestamp {
					loaded, err := storage.NewStorageWithEtcdBackend(etcd).LoadTimestamp(groupID)
					re.NoError(err)
					re.Equal(expected, loaded)
				}
			}
			for _, id := range []int64{0, int64(lease.ID)} {
				_, err = cli.Put(ctx, &meta_storagepb.PutRequest{Key: key, Value: []byte("overwritten"), Lease: id, PrevKv: isTimestamp})
				unchanged(err, "Put")
			}
			for _, end := range [][]byte{nil, upper} {
				_, err = cli.Delete(ctx, &meta_storagepb.DeleteRequest{Key: key, RangeEnd: end, PrevKv: isTimestamp})
				unchanged(err, "Delete")
			}

			read := requireMetaStorageGet(t, ctx, cli, &meta_storagepb.GetRequest{Key: key})
			re.Len(read.Kvs, 1)
			re.Equal(original, read.Kvs[0].GetValue())
			all := requireMetaStorageGet(t, ctx, cli, &meta_storagepb.GetRequest{Key: []byte(tc.prefix), RangeEnd: upper})
			re.NotEmpty(all.Kvs)
			for _, kv := range all.Kvs {
				re.True(strings.HasPrefix(string(kv.GetKey()), tc.prefix))
			}
			watch, err := cli.Watch(ctx, &meta_storagepb.WatchRequest{Key: key, StartRevision: seed.Header.Revision, PrevKv: true})
			re.NoError(err)
			event := requireMetaStorageEvents(t, watch)
			re.Len(event, 1)
			re.Equal(key, event[0].GetKv().GetKey())
			re.Equal(original, event[0].GetKv().GetValue())
			// The owner can still update its metadata directly through etcd.
			updated := []byte("updated")
			if isTimestamp {
				updated = typeutil.Uint64ToBytes(uint64(expected.Add(time.Millisecond).UnixNano()))
			}
			_, err = etcd.Put(ctx, tc.key, string(updated), clientv3.WithLease(lease.ID))
			re.NoError(err)
			event = requireMetaStorageEvents(t, watch)
			re.Len(event, 1)
			re.Equal(key, event[0].GetKv().GetKey())
			re.Equal(updated, event[0].GetKv().GetValue())
			re.Equal(original, event[0].GetPrevKv().GetValue())
		})
	}
}

func requireMetaStorageGet(t *testing.T, ctx context.Context, cli meta_storagepb.MetaStorageClient, req *meta_storagepb.GetRequest) *meta_storagepb.GetResponse {
	t.Helper()
	resp, err := cli.Get(ctx, req)
	require.NoError(t, err)
	require.Nil(t, resp.GetHeader().GetError())
	return resp
}

func requireMetaStorageEvents(t *testing.T, watch meta_storagepb.MetaStorage_WatchClient) []*meta_storagepb.Event {
	t.Helper()
	resp, err := watch.Recv()
	require.NoError(t, err)
	require.Nil(t, resp.GetHeader().GetError())
	return resp.Events
}

func checkMetaStorageNamespaces(t *testing.T, cli meta_storagepb.MetaStorageClient, etcd *clientv3.Client) {
	for _, prefix := range []string{
		"/ms/", "resource_group/", "/tidb/br-stream", strings.TrimSuffix(keypath.RegionLabelPathPrefix(), "/"),
	} {
		t.Run(prefix, func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			base := strings.TrimSuffix(prefix, "/") + "/meta-storage-reads/"
			key, markerKey, upper := base+"a", base+"marker", clientv3.GetPrefixRangeEnd(prefix)
			lease, err := etcd.Grant(ctx, 60)
			re.NoError(err)
			first, err := etcd.Put(ctx, key, "first", clientv3.WithLease(lease.ID))
			re.NoError(err)
			re.Equal(int64(lease.ID), requireEtcdKV(t, ctx, etcd, key).Lease)
			second, err := etcd.Put(ctx, key, "second", clientv3.WithPrevKV())
			re.NoError(err)
			re.Equal("first", string(second.PrevKv.Value))
			old := requireMetaStorageGet(t, ctx, cli, &meta_storagepb.GetRequest{Key: []byte(key), Revision: first.Header.Revision})
			re.Len(old.Kvs, 1)
			re.Equal("first", string(old.Kvs[0].Value))
			for _, other := range []string{base + "b", upper} {
				_, err := etcd.Put(ctx, other, "other")
				re.NoError(err)
			}
			marker, err := etcd.Put(ctx, markerKey, "marker")
			re.NoError(err)
			request := &meta_storagepb.GetRequest{Key: []byte(prefix), RangeEnd: []byte(upper)}
			all := requireMetaStorageGet(t, ctx, cli, request)
			re.GreaterOrEqual(len(all.Kvs), 2)
			for _, kv := range all.Kvs {
				re.True(strings.HasPrefix(string(kv.Key), prefix))
			}
			request.Limit = 1
			limited := requireMetaStorageGet(t, ctx, cli, request)
			re.Len(limited.Kvs, 1)
			re.True(limited.More)
			for _, end := range []string{key, key[:len(key)-1], "/"} {
				empty := requireMetaStorageGet(t, ctx, cli, &meta_storagepb.GetRequest{Key: []byte(key), RangeEnd: []byte(end)})
				re.Empty(empty.Kvs, "end %q", end)
				re.Zero(empty.Count, "end %q", end)
				re.False(empty.More, "end %q", end)
				re.GreaterOrEqual(empty.GetHeader().GetRevision(), first.Header.Revision)
			}
			watch, err := cli.Watch(ctx, &meta_storagepb.WatchRequest{
				Key: []byte(prefix), RangeEnd: []byte(upper), StartRevision: second.Header.Revision, PrevKv: true,
			})
			re.NoError(err)
			events := requireMetaStorageEvents(t, watch)
			re.NotEmpty(events)
			re.Equal(key, string(events[0].GetKv().GetKey()))
			re.Equal("first", string(events[0].GetPrevKv().GetValue()))
			for seenMarker := false; !seenMarker; {
				for _, event := range events {
					eventKey := string(event.GetKv().GetKey())
					re.True(strings.HasPrefix(eventKey, prefix))
					if eventKey == markerKey {
						re.Equal(marker.Header.Revision, event.GetKv().GetModRevision())
						seenMarker = true
					}
				}
				if !seenMarker {
					events = requireMetaStorageEvents(t, watch)
				}
			}
		})
	}
}

func checkLogBackupWrites(t *testing.T, cli meta_storagepb.MetaStorageClient, etcd *clientv3.Client) {
	re := require.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const key = "/tidb/br-stream/meta-storage-writes/a"
	const other = "/tidb/br-stream/meta-storage-writes/b"
	lease, err := etcd.Grant(ctx, 60)
	re.NoError(err)
	put := func(key, value string, lease int64, prev bool) *meta_storagepb.PutResponse {
		resp, err := cli.Put(ctx, &meta_storagepb.PutRequest{Key: []byte(key), Value: []byte(value), Lease: lease, PrevKv: prev})
		re.NoError(err)
		re.Nil(resp.GetHeader().GetError())
		return resp
	}
	put(key, "first", int64(lease.ID), false)
	re.Equal(int64(lease.ID), requireEtcdKV(t, ctx, etcd, key).Lease)
	re.Equal("first", string(put(key, "second", 0, true).GetPrevKv().GetValue()))
	put(other, "other", 0, false)

	// RangeEnd is ignored by the existing single-key Delete.
	for _, end := range []string{"", key, "/", clientv3.GetPrefixRangeEnd("/tidb/br-stream"), "\x00", "resource_group0"} {
		put(key, "second", 0, false)
		deleted, err := cli.Delete(ctx, &meta_storagepb.DeleteRequest{Key: []byte(key), RangeEnd: []byte(end), PrevKv: true})
		re.NoError(err, "end %q", end)
		re.Nil(deleted.GetHeader().GetError(), "end %q", end)
		re.Len(deleted.GetPrevKvs(), 1, "end %q", end)
		re.Equal(key, string(deleted.PrevKvs[0].Key))
		re.Equal("second", string(deleted.PrevKvs[0].Value))
		removed, err := etcd.Get(ctx, key)
		re.NoError(err)
		re.Empty(removed.Kvs)
		re.Equal("other", string(requireEtcdKV(t, ctx, etcd, other).Value))
	}
}
