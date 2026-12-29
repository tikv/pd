// Copyright 2025 TiKV Project Authors.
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

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/kvproto/pkg/resource_manager"

	rm_server "github.com/tikv/pd/pkg/mcs/resourcemanager/server"
	"github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/utils/grpcutil"
	"github.com/tikv/pd/pkg/utils/logutil"
)

type resourceGroupProxyServer struct {
	*GrpcServer
	metadataManager *rm_server.Manager
}

func (s *resourceGroupProxyServer) getResourceManagerDelegateConn(ctx context.Context) (*grpc.ClientConn, string, error) {
	forwardedHost, ok := s.GetServicePrimaryAddr(ctx, constant.ResourceManagerServiceName)
	if !ok || forwardedHost == "" {
		return nil, "", status.Errorf(codes.Unavailable, "resource manager service is not available")
	}
	if s.isLocalRequest(forwardedHost) {
		return nil, "", status.Errorf(codes.Unavailable, "Microservice mode should not support resource manager requests")
	}
	conn, err := s.getDelegateClient(ctx, forwardedHost)
	return conn, forwardedHost, err
}

func (s *resourceGroupProxyServer) closeResourceManagerConnOnError(ctx context.Context, host string, conn *grpc.ClientConn, err error) {
	// A canceled RPC does not invalidate the connection shared by other streams.
	if ctx.Err() == nil && status.Code(err) != codes.Canceled && grpcutil.NeedRebuildConnection(err) {
		s.closeDelegateClientConn(host, conn)
	}
}

func (s *resourceGroupProxyServer) getPDMetadataWriteDelegateClient(ctx context.Context) (resource_manager.ResourceManagerClient, string, error) {
	forwardedHost := grpcutil.GetForwardedHost(ctx)
	if forwardedHost != "" {
		if err := s.validatePDForwardedHost(forwardedHost); err != nil {
			return nil, "", err
		}
	} else {
		leader := s.GetLeader()
		if leader == nil || len(leader.GetClientUrls()) == 0 {
			return nil, "", status.Error(codes.Unavailable, "pd leader is not available")
		}
		forwardedHost = leader.GetClientUrls()[0]
	}
	if s.isLocalRequest(forwardedHost) {
		return nil, "", nil
	}
	client, err := s.getDelegateClient(ctx, forwardedHost)
	if err != nil {
		return nil, "", err
	}
	return resource_manager.NewResourceManagerClient(client), forwardedHost, nil
}

// ListResourceGroups implements the resource_manager.ResourceManagerServer interface.
func (s *resourceGroupProxyServer) ListResourceGroups(ctx context.Context, req *resource_manager.ListResourceGroupsRequest) (*resource_manager.ListResourceGroupsResponse, error) {
	conn, host, err := s.getResourceManagerDelegateConn(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := resource_manager.NewResourceManagerClient(conn).ListResourceGroups(ctx, req)
	if err != nil {
		s.closeResourceManagerConnOnError(ctx, host, conn, err)
		return nil, err
	}
	return resp, nil
}

// GetResourceGroup implements the resource_manager.ResourceManagerServer interface.
func (s *resourceGroupProxyServer) GetResourceGroup(ctx context.Context, req *resource_manager.GetResourceGroupRequest) (*resource_manager.GetResourceGroupResponse, error) {
	conn, host, err := s.getResourceManagerDelegateConn(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := resource_manager.NewResourceManagerClient(conn).GetResourceGroup(ctx, req)
	if err != nil {
		s.closeResourceManagerConnOnError(ctx, host, conn, err)
		return nil, err
	}
	return resp, nil
}

// AddResourceGroup implements the resource_manager.ResourceManagerServer interface.
func (s *resourceGroupProxyServer) AddResourceGroup(ctx context.Context, req *resource_manager.PutResourceGroupRequest) (*resource_manager.PutResourceGroupResponse, error) {
	return s.putResourceGroup(ctx, req, false)
}

// ModifyResourceGroup implements the resource_manager.ResourceManagerServer interface.
func (s *resourceGroupProxyServer) ModifyResourceGroup(ctx context.Context, req *resource_manager.PutResourceGroupRequest) (*resource_manager.PutResourceGroupResponse, error) {
	return s.putResourceGroup(ctx, req, true)
}

func (s *resourceGroupProxyServer) putResourceGroup(ctx context.Context, req *resource_manager.PutResourceGroupRequest, modify bool) (*resource_manager.PutResourceGroupResponse, error) {
	if req.GetGroup() == nil {
		return nil, status.Error(codes.InvalidArgument, "resource group is required")
	}
	delegateClient, forwardedHost, err := s.getPDMetadataWriteDelegateClient(ctx)
	if err != nil {
		return nil, err
	}
	if delegateClient != nil {
		put := delegateClient.AddResourceGroup
		if modify {
			put = delegateClient.ModifyResourceGroup
		}
		resp, err := put(grpcutil.ResetForwardContext(ctx), req)
		if err != nil {
			if grpcutil.NeedRebuildConnection(err) {
				s.closeDelegateClient(forwardedHost)
			}
			return nil, err
		}
		return resp, nil
	}
	if s.metadataManager == nil {
		return nil, status.Error(codes.Internal, "resource group metadata manager is not initialized")
	}
	put := s.metadataManager.AddResourceGroup
	if modify {
		put = s.metadataManager.ModifyResourceGroup
	}
	if err := put(req.GetGroup()); err != nil {
		return nil, err
	}
	return &resource_manager.PutResourceGroupResponse{Body: "Success!"}, nil
}

// DeleteResourceGroup implements the resource_manager.ResourceManagerServer interface.
func (s *resourceGroupProxyServer) DeleteResourceGroup(ctx context.Context, req *resource_manager.DeleteResourceGroupRequest) (*resource_manager.DeleteResourceGroupResponse, error) {
	if req.GetResourceGroupName() == "" {
		return nil, status.Error(codes.InvalidArgument, "resource group name is required")
	}
	delegateClient, forwardedHost, err := s.getPDMetadataWriteDelegateClient(ctx)
	if err != nil {
		return nil, err
	}
	if delegateClient != nil {
		resp, err := delegateClient.DeleteResourceGroup(grpcutil.ResetForwardContext(ctx), req)
		if err != nil {
			if grpcutil.NeedRebuildConnection(err) {
				s.closeDelegateClient(forwardedHost)
			}
			return nil, err
		}
		return resp, nil
	}
	if s.metadataManager == nil {
		return nil, status.Error(codes.Internal, "resource group metadata manager is not initialized")
	}
	if err := s.metadataManager.DeleteResourceGroup(
		rm_server.ExtractKeyspaceID(req.GetKeyspaceId()),
		req.GetResourceGroupName(),
	); err != nil {
		return nil, err
	}
	return &resource_manager.DeleteResourceGroupResponse{Body: "Success!"}, nil
}

// AcquireTokenBuckets implements the resource_manager.ResourceManagerServer interface.
func (s *resourceGroupProxyServer) AcquireTokenBuckets(stream resource_manager.ResourceManager_AcquireTokenBucketsServer) error {
	ctx := stream.Context()
	conn, host, err := s.getResourceManagerDelegateConn(ctx)
	if err != nil {
		return err
	}
	forwardCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	delegateStream, err := resource_manager.NewResourceManagerClient(conn).AcquireTokenBuckets(forwardCtx)
	if err != nil {
		s.closeResourceManagerConnOnError(ctx, host, conn, err)
		return err
	}

	// client -> server
	sendErr := make(chan error, 1)
	go func() {
		defer logutil.LogPanic()
		defer func() { _ = delegateStream.CloseSend() }()
		for {
			in, err := stream.Recv()
			if err == nil {
				err = delegateStream.Send(in)
			}
			switch err {
			case nil:
				continue
			case io.EOF:
				// The client half-closed, or Recv will report the delegate's status.
				return
			default:
				sendErr <- err
				cancel()
				return
			}
		}
	}()

	// server -> client
	for {
		out, err := delegateStream.Recv()
		if err != nil {
			select {
			case err := <-sendErr:
				return err
			default:
			}
			if err == io.EOF {
				return nil
			}
			s.closeResourceManagerConnOnError(ctx, host, conn, err)
			// Returning also unblocks the goroutine waiting for the next client request.
			return err
		}
		if err := stream.Send(out); err != nil {
			return err
		}
	}
}
