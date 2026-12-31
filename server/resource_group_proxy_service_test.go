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

package server

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"

	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/utils/grpcutil"
	"github.com/tikv/pd/server/config"
)

func TestResourceManagerProxyTokenStreamCancellation(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	backend := serveResourceManagerProxyTest(t, &proxyTestResourceManager{acquire: echoTokenBucketRequests})
	proxy := newResourceManagerProxyForTest(t)
	proxy.SetServicePrimaryAddr(constant.ResourceManagerServiceName, backend)
	finished := make(chan struct{}, 2)
	addr := serveResourceManagerProxyTest(t, proxy, grpc.StreamInterceptor(
		func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			defer func() { finished <- struct{}{} }()
			return handler(srv, stream)
		}))
	client := dialResourceManagerProxyTest(t, ctx, addr)

	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	first, err := client.AcquireTokenBuckets(firstCtx)
	re.NoError(err)
	second, err := client.AcquireTokenBuckets(ctx)
	re.NoError(err)
	requestTokensThroughProxy(t, first)
	requestTokensThroughProxy(t, second)
	cached, ok := proxy.clientConns.Load(backend)
	re.True(ok)

	cancelFirst()
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("proxy did not finish the canceled stream")
	}
	conn, ok := proxy.clientConns.Load(backend)
	re.True(ok, "canceling one stream evicted the shared connection")
	re.Same(cached, conn)
	requestTokensThroughProxy(t, second)
	re.NoError(second.CloseSend())
	_, err = second.Recv()
	re.ErrorIs(err, io.EOF)
}

func TestResourceManagerProxyTokenStreamPrimarySwitch(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	oldRequest := make(chan struct{})
	failOldRequest := make(chan struct{})
	oldPrimary := serveResourceManagerProxyTest(t, &proxyTestResourceManager{
		acquire: func(stream rmpb.ResourceManager_AcquireTokenBucketsServer) error {
			if _, err := stream.Recv(); err != nil {
				return err
			}
			close(oldRequest)
			select {
			case <-failOldRequest:
				return status.Error(codes.Unavailable, "not leader")
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		},
	})
	newPrimary := serveResourceManagerProxyTest(t, &proxyTestResourceManager{acquire: echoTokenBucketRequests})
	proxy := newResourceManagerProxyForTest(t)
	addr := serveResourceManagerProxyTest(t, proxy)
	client := dialResourceManagerProxyTest(t, ctx, addr)
	proxy.SetServicePrimaryAddr(constant.ResourceManagerServiceName, oldPrimary)
	first, err := client.AcquireTokenBuckets(ctx)
	re.NoError(err)
	re.NoError(first.Send(&rmpb.TokenBucketsRequest{}))
	select {
	case <-oldRequest:
	case <-ctx.Done():
		t.Fatal("old primary did not receive the token request")
	}

	proxy.SetServicePrimaryAddr(constant.ResourceManagerServiceName, newPrimary)
	second, err := client.AcquireTokenBuckets(ctx)
	re.NoError(err)
	requestTokensThroughProxy(t, second)
	newConn, ok := proxy.clientConns.Load(newPrimary)
	re.True(ok)

	// The original client is waiting for its response and has not closed its send side.
	close(failOldRequest)
	_, err = first.Recv()
	re.Equal(codes.Unavailable, status.Code(err), "%v", err)
	re.ErrorContains(err, "not leader")
	_, ok = proxy.clientConns.Load(oldPrimary)
	re.False(ok, "the failed delegate connection was not evicted")
	conn, ok := proxy.clientConns.Load(newPrimary)
	re.True(ok, "an error from the old primary evicted the new connection")
	re.Same(newConn, conn)
	requestTokensThroughProxy(t, second)
}

type proxyTestResourceManager struct {
	rmpb.UnimplementedResourceManagerServer
	acquire func(rmpb.ResourceManager_AcquireTokenBucketsServer) error
}

func (s *proxyTestResourceManager) AcquireTokenBuckets(stream rmpb.ResourceManager_AcquireTokenBucketsServer) error {
	return s.acquire(stream)
}

func echoTokenBucketRequests(stream rmpb.ResourceManager_AcquireTokenBucketsServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		if err := stream.Send(&rmpb.TokenBucketsResponse{}); err != nil {
			return err
		}
	}
}

func newResourceManagerProxyForTest(t *testing.T) *resourceGroupProxyServer {
	t.Helper()
	proxy := &resourceGroupProxyServer{GrpcServer: &GrpcServer{Server: &Server{
		ctx:    t.Context(),
		cfg:    config.NewConfig(),
		member: &member.Member{},
	}}}
	t.Cleanup(func() {
		proxy.clientConns.Range(func(host, _ any) bool {
			proxy.closeDelegateClient(host.(string))
			return true
		})
	})
	return proxy
}

func serveResourceManagerProxyTest(t *testing.T, service rmpb.ResourceManagerServer, opts ...grpc.ServerOption) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(opts...)
	rmpb.RegisterResourceManagerServer(server, service)
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, <-serveErr)
	})
	return "http://" + listener.Addr().String()
}

func dialResourceManagerProxyTest(t *testing.T, ctx context.Context, addr string) rmpb.ResourceManagerClient {
	t.Helper()
	conn, err := grpcutil.GetClientConn(ctx, addr, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return rmpb.NewResourceManagerClient(conn)
}

func requestTokensThroughProxy(t *testing.T, stream rmpb.ResourceManager_AcquireTokenBucketsClient) {
	t.Helper()
	require.NoError(t, stream.Send(&rmpb.TokenBucketsRequest{}))
	_, err := stream.Recv()
	require.NoError(t, err)
}
