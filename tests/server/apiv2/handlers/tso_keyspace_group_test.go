// Copyright 2023 TiKV Project Authors.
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

package handlers

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"

	perrors "github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace"
	kgconstant "github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/mcs/discovery"
	mcsconstant "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server/apiv2/handlers"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

type keyspaceGroupTestSuite struct {
	suite.Suite
	ctx     context.Context
	cancel  context.CancelFunc
	cluster *tests.TestCluster
	server  *tests.TestServer
}

func TestKeyspaceGroupTestSuite(t *testing.T) {
	suite.Run(t, new(keyspaceGroupTestSuite))
}

func TestEvictTSOPrimaryAuditBody(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestClusterWithKeyspaceGroup(ctx, 1, func(cfg *config.Config, _ string) {
		cfg.Security.RedactInfoLog = logutil.RedactInfoLogOFF
	})
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	leader := cluster.GetLeaderServer()
	forwarded := make(chan string, 1)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/tso/api/v1/primary/evict" {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		forwarded <- string(body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer target.Close()
	entry := &discovery.ServiceRegistryEntry{ServiceAddr: target.URL}
	value, err := entry.Serialize()
	re.NoError(err)
	_, err = leader.GetServer().GetClient().Put(ctx, keypath.RegistryPath(mcsconstant.TSOServiceName, target.URL), value)
	re.NoError(err)
	logFile := testutil.InitTempFileLogger(t, "info")
	const payload = `{"new_primary":"replacement"}`
	response, err := tests.TestDialClient.Post(leader.GetAddr()+"/pd/api/v2/ms/tso/primary/evict?node="+url.QueryEscape(target.URL), "application/json", strings.NewReader(payload))
	re.NoError(err)
	defer response.Body.Close()
	re.Equal(http.StatusNoContent, response.StatusCode)
	re.JSONEq(payload, <-forwarded)
	data, err := os.ReadFile(logFile)
	re.NoError(err)
	re.Contains(string(data), "ServiceLabel:EvictTSOPrimary,")
	re.Contains(string(data), "replacement")
}

func TestAuditEarlyRejection(t *testing.T) {
	for _, redaction := range []logutil.RedactInfoLogType{logutil.RedactInfoLogOFF, logutil.RedactInfoLogMarker} {
		t.Run(fmt.Sprintf("redaction=%d", redaction), func(t *testing.T) {
			re := require.New(t)
			cluster, err := tests.NewTestCluster(t.Context(), 3, func(cfg *config.Config, _ string) {
				cfg.Security.RedactInfoLog = redaction
			})
			re.NoError(err)
			defer cluster.Destroy()
			re.NoError(cluster.RunInitialServers())
			re.NotEmpty(cluster.WaitLeader())
			leader := cluster.GetLeaderServer()
			follower := cluster.GetServer(cluster.GetFollower())
			re.NotNil(follower)
			for _, bootstrapped := range []bool{false, true} {
				if bootstrapped {
					re.NoError(leader.BootstrapCluster())
				}
				for _, enabled := range []bool{false, true} {
					re.NoError(leader.GetServer().SetAuditConfig(config.AuditConfig{EnableAudit: enabled}))
					follower.GetServer().GetServiceMiddlewarePersistOptions().SetAuditConfig(&config.AuditConfig{EnableAudit: enabled})
					for _, target := range []struct {
						name   string
						server *tests.TestServer
						status int
						header string
					}{
						{name: "leader", server: leader, status: http.StatusInternalServerError},
						{name: "follower", server: follower, status: http.StatusInternalServerError, header: apiutil.PDRedirectorHeader + ": already-forwarded\r\n"},
					} {
						if bootstrapped && target.name == "leader" {
							target.status = http.StatusBadRequest
						}
						t.Run(fmt.Sprintf("bootstrap=%t/audit=%t/%s", bootstrapped, enabled, target.name), func(t *testing.T) {
							re := require.New(t)
							address, err := url.Parse(target.server.GetAddr())
							re.NoError(err)
							conn, err := net.Dial("tcp", address.Host)
							re.NoError(err)
							defer conn.Close()
							re.NoError(conn.SetDeadline(time.Now().Add(10 * time.Second)))
							// Send headers only: the native rejection must precede any
							// 100 Continue or attempt to consume the pending body.
							_, err = fmt.Fprintf(conn,
								"POST /pd/api/v2/tso/keyspace-groups/invalid/split HTTP/1.1\r\nHost: %s\r\nContent-Length: 100000\r\nExpect: 100-continue\r\n%sConnection: close\r\n\r\n",
								address.Host, target.header)
							re.NoError(err)
							response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
							re.NoError(err)
							re.NoError(response.Body.Close())
							re.Equal(target.status, response.StatusCode)
						})
					}
				}
			}
		})
	}
}

func (suite *keyspaceGroupTestSuite) SetupTest() {
	re := suite.Require()
	suite.ctx, suite.cancel = context.WithCancel(context.Background())
	cluster, err := tests.NewTestClusterWithKeyspaceGroup(suite.ctx, 1)
	suite.cluster = cluster
	re.NoError(err)
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	suite.server = cluster.GetLeaderServer()
	re.NoError(suite.server.BootstrapCluster())
}

func (suite *keyspaceGroupTestSuite) TearDownTest() {
	suite.cancel()
	suite.cluster.Destroy()
}

func (suite *keyspaceGroupTestSuite) TestCreateKeyspaceGroups() {
	re := suite.Require()
	standard := endpoint.Standard.String()
	defaultID := kgconstant.DefaultKeyspaceGroupID
	created := createKeyspacesWithTSOGroup(re, suite.server, defaultID, endpoint.Basic.String(), 100)[0]
	for _, tc := range []struct {
		name   string
		groups []*endpoint.KeyspaceGroup
		status int
	}{
		{"valid batch", []*endpoint.KeyspaceGroup{{ID: 1, UserKind: standard}, {ID: 2, UserKind: standard}}, http.StatusOK},
		{"default user kind", []*endpoint.KeyspaceGroup{{ID: 3}}, http.StatusOK},
		{"invalid user kind", []*endpoint.KeyspaceGroup{{ID: 4, UserKind: "invalid"}}, http.StatusBadRequest},
		{"missing ID", []*endpoint.KeyspaceGroup{{UserKind: standard}}, http.StatusInternalServerError},
		{"ID at limit", []*endpoint.KeyspaceGroup{{ID: mcsconstant.MaxKeyspaceGroupCountInUse}}, http.StatusBadRequest},
		{"ID above limit", []*endpoint.KeyspaceGroup{{ID: mcsconstant.MaxKeyspaceGroupCount + 1}}, http.StatusBadRequest},
		{"duplicate ID", []*endpoint.KeyspaceGroup{{ID: 2, UserKind: standard}}, http.StatusInternalServerError},
		{"existing keyspace", []*endpoint.KeyspaceGroup{{ID: 4}, {ID: 5, Keyspaces: []uint32{created.GetId()}}}, http.StatusBadRequest},
		{"unknown keyspace", []*endpoint.KeyspaceGroup{{ID: 4}, {ID: 5, Keyspaces: []uint32{100_000}}}, http.StatusBadRequest},
	} {
		suite.Run(tc.name, func() {
			status, body := tryCreateKeyspaceGroup(suite.Require(), suite.server, &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: tc.groups})
			suite.Require().Equal(tc.status, status, body)
		})
	}
	groups := MustLoadKeyspaceGroups(re, suite.server, "0", "0")
	re.Len(groups, 4)
	re.Equal(defaultID, groups[0].ID)
	re.Contains(groups[0].Keyspaces, created.GetId())
	re.Equal(uint32(3), groups[3].ID)
	re.Equal(endpoint.Basic.String(), groups[3].UserKind)
}

func (suite *keyspaceGroupTestSuite) TestLoadKeyspaceGroup() {
	re := suite.Require()
	standard := endpoint.Standard.String()
	MustCreateKeyspaceGroupsWithNewKeyspaces(re, suite.server, &handlers.CreateKeyspaceGroupParams{
		KeyspaceGroups: []*endpoint.KeyspaceGroup{
			{ID: 1, UserKind: standard, Keyspaces: []uint32{111, 222}},
			{ID: 2, UserKind: standard},
		},
	})
	groups := MustLoadKeyspaceGroups(re, suite.server, "0", "0")
	re.Len(groups, 3)
	re.Equal([]uint32{111, 222}, groups[1].Keyspaces)

	for _, hideValue := range []string{"true", "TRUE", "True"} {
		status, body := keyspaceGroupRequest(re, suite.server, http.MethodGet, "?hide_keyspaces="+hideValue, http.NoBody)
		re.Equal(http.StatusOK, status, body)
		var hiddenGroups []map[string]any
		re.NoError(json.Unmarshal([]byte(body), &hiddenGroups))
		re.Len(hiddenGroups, 3)
		re.NotContains(hiddenGroups[1], "keyspaces")
	}

	status, body := keyspaceGroupRequest(re, suite.server, http.MethodGet, "/1?hide_keyspaces=true", http.NoBody)
	re.Equal(http.StatusOK, status, body)
	var hiddenGroup map[string]any
	re.NoError(json.Unmarshal([]byte(body), &hiddenGroup))
	re.NotContains(hiddenGroup, "keyspaces")
}

func (suite *keyspaceGroupTestSuite) TestSplitKeyspaceGroup() {
	re := suite.Require()
	const sourceID, targetID uint32 = 1, 2
	standard := endpoint.Standard.String()
	MustCreateKeyspaceGroup(re, suite.server, &handlers.CreateKeyspaceGroupParams{KeyspaceGroups: []*endpoint.KeyspaceGroup{
		{ID: sourceID, UserKind: standard, Members: make([]endpoint.KeyspaceGroupMember, mcsconstant.DefaultKeyspaceGroupReplicaCount)},
	}})
	created := createKeyspacesWithTSOGroup(re, suite.server, sourceID, standard, 111, 222, 333)[0]
	re.Len(MustLoadKeyspaceGroups(re, suite.server, "0", "0"), 2)
	MustSplitKeyspaceGroup(re, suite.server, sourceID, &handlers.SplitKeyspaceGroupByIDParams{
		NewID: targetID, Keyspaces: []uint32{111, 222},
	})
	re.Len(MustLoadKeyspaceGroups(re, suite.server, "0", "0"), 3)
	source := MustLoadKeyspaceGroupByID(re, suite.server, sourceID)
	target := MustLoadKeyspaceGroupByID(re, suite.server, targetID)
	re.Equal(sourceID, source.ID)
	re.Equal(targetID, target.ID)
	re.Equal([]uint32{333}, source.Keyspaces)
	re.Equal([]uint32{111, 222}, target.Keyspaces)
	re.True(source.IsSplitSource())
	re.True(target.IsSplitTarget())
	re.Equal(sourceID, source.SplitSource())
	re.Equal(sourceID, target.SplitSource())
	re.Equal(source.UserKind, target.UserKind)
	re.Equal(source.Members, target.Members)

	status, body := keyspaceGroupRequest(re, suite.server, http.MethodDelete, "/2", http.NoBody)
	re.Equal(http.StatusBadRequest, status, body)
	re.JSONEq(fmt.Sprintf("%q", errs.ErrKeyspaceGroupInSplit.FastGenByArgs(targetID).Error()), body)
	status, body = keyspaceGroupRequest(re, suite.server, http.MethodDelete, fmt.Sprintf("/2/split?mod_revision=%d", target.ModRevision-1), http.NoBody)
	re.Equal(http.StatusBadRequest, status, body)
	re.Contains(body, "keyspace group mod revision is stale")
	MustFinishSplitKeyspaceGroup(re, suite.server, targetID)
	re.False(MustLoadKeyspaceGroupByID(re, suite.server, sourceID).IsSplitting())
	re.False(MustLoadKeyspaceGroupByID(re, suite.server, targetID).IsSplitting())

	// The keyspace moved, but its config retains the original assignment.
	for _, tc := range []struct {
		key   string
		value *string
	}{
		{keyspace.TSOKeyspaceGroupIDKey, new("2")},
		{keyspace.TSOKeyspaceGroupIDKey, nil},
		{keyspace.UserKindKey, new(endpoint.Enterprise.String())},
		{keyspace.UserKindKey, nil},
	} {
		status, body, _ := tryUpdateKeyspaceConfig(re, suite.server, created.Name, &handlers.UpdateConfigParams{
			Config: map[string]*string{tc.key: tc.value, "ordinary_config": new("new")},
		})
		re.Equal(http.StatusBadRequest, status, body)
		re.Contains(body, errs.ErrReadOnlyTSOGroupConfig.FastGenByArgs(tc.key).Error())
	}
	re.Equal(created.Config, mustLoadKeyspaces(re, suite.server, created.Name).Config)
	re.Equal(source.Keyspaces, MustLoadKeyspaceGroupByID(re, suite.server, sourceID).Keyspaces)
	re.Equal(target.Keyspaces, MustLoadKeyspaceGroupByID(re, suite.server, targetID).Keyspaces)
}

// TestKeyspaceGroupErrorMessage verifies that BindJSON errors return clear error messages.
func (suite *keyspaceGroupTestSuite) TestKeyspaceGroupErrorMessage() {
	re := suite.Require()
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/1/split"},
		{http.MethodPost, "/1/merge"},
		{http.MethodPost, "/1/alloc"},
		{http.MethodPatch, "/1"},
		{http.MethodPatch, "/1/test-node"},
	} {
		status, body := keyspaceGroupRequest(re, suite.server, tc.method, tc.path, strings.NewReader("{invalid json}"))
		re.Equal(http.StatusBadRequest, status, "%s: %s", tc.path, body)
		var message string
		re.NoError(json.Unmarshal([]byte(body), &message))
		re.Contains(message, "invalid", tc.path)
	}
}

func (suite *keyspaceGroupTestSuite) TestMergeKeyspaceGroup() {
	re := suite.Require()
	const sourceID, otherID, targetID, emptyID uint32 = 1, 2, 3, 4
	const groupLimit = mcsconstant.MaxKeyspaceGroupCountInUse
	MustCreateKeyspaceGroupsWithNewKeyspaces(re, suite.server, &handlers.CreateKeyspaceGroupParams{
		KeyspaceGroups: []*endpoint.KeyspaceGroup{
			{ID: sourceID},
			{
				ID: otherID, UserKind: endpoint.Basic.String(), Keyspaces: []uint32{222},
				Members: make([]endpoint.KeyspaceGroupMember, mcsconstant.DefaultKeyspaceGroupReplicaCount),
			},
			{ID: targetID, Members: []endpoint.KeyspaceGroupMember{{Address: "127.0.0.1:1234"}}},
			{ID: emptyID},
			{ID: groupLimit - 1},
		},
	})
	MustMergeKeyspaceGroup(re, suite.server, targetID, &handlers.MergeKeyspaceGroupsParams{MergeList: []uint32{sourceID}})
	MustDeleteKeyspaceGroup(re, suite.server, emptyID)

	for _, tc := range []struct {
		id  uint32
		err error
	}{
		{kgconstant.DefaultKeyspaceGroupID, errs.ErrModifyDefaultKeyspaceGroup},
		{otherID, errs.ErrKeyspaceGroupNotEmpty.FastGenByArgs(otherID)},
		{targetID, errs.ErrKeyspaceGroupInMerging.FastGenByArgs(targetID)},
	} {
		before := MustLoadKeyspaceGroupByID(re, suite.server, tc.id)
		status, body := keyspaceGroupRequest(re, suite.server, http.MethodDelete, fmt.Sprintf("/%d", tc.id), http.NoBody)
		re.Equal(http.StatusBadRequest, status, body)
		re.JSONEq(fmt.Sprintf("%q", tc.err.Error()), body)
		re.Equal(before, MustLoadKeyspaceGroupByID(re, suite.server, tc.id))
	}

	oversizedList := make([]uint32, etcdutil.MaxEtcdTxnOps/2)
	for i := range oversizedList {
		oversizedList[i] = uint32(i + 1)
	}
	oversizedBody, err := json.Marshal(handlers.MergeKeyspaceGroupsParams{MergeList: oversizedList})
	re.NoError(err)
	reuseError := errs.ErrKeyspaceGroupInMerging.FastGenByArgs(sourceID).Error()
	for _, tc := range []struct{ name, path, payload, message string }{
		{"target in list", "/2/merge", `{"merge-list":[2]}`, "merge list includes the target group"},
		{"duplicate source", "/0/merge", `{"merge-list":[2,2]}`, "duplicate source group 2"},
		{"out of range target", fmt.Sprintf("/%d/merge", groupLimit), `{"merge-list":[2]}`, "invalid keyspace group id"},
		{"out of range source", "/0/merge", fmt.Sprintf(`{"merge-list":[%d]}`, groupLimit), "invalid keyspace group id"},
		{"overflowing target", "/4294967296/merge", `{"merge-list":[2]}`, "invalid keyspace group id"},
		{"memberless target", fmt.Sprintf("/%d/merge", groupLimit-1), `{"merge-list":[2]}`, "not enough replicas"},
		{"too many transaction operations", "/0/merge", string(oversizedBody), "exceed max etcd txn operations"},
		{"target already merging", "/3/merge", `{"merge-list":[2]}`, errs.ErrKeyspaceGroupInMerging.FastGenByArgs(targetID).Error()},
		{"merge all into non-default target", "/2/merge", `{"merge-all-into-default":true}`, "merge all into default must target default keyspace group"},
		{"default group in merge list", "/2/merge", `{"merge-list":[0]}`, errs.ErrModifyDefaultKeyspaceGroup.Error()},
		{"create with merging source ID", "", `{"keyspace-groups":[{"id":1}]}`, reuseError},
		{"split with merging source ID", "/2/split", `{"new-id":1,"keyspaces":[222]}`, reuseError},
	} {
		suite.Run(tc.name, func() {
			re := suite.Require()
			status, body := keyspaceGroupRequest(re, suite.server, http.MethodPost, tc.path, strings.NewReader(tc.payload))
			re.Equal(http.StatusBadRequest, status, body)
			re.Contains(body, tc.message)
		})
	}

	// The merge revision is stored in etcd and omitted from the HTTP response.
	manager := suite.server.GetServer().GetKeyspaceGroupManager()
	merging, err := manager.GetKeyspaceGroupByID(targetID)
	re.NoError(err)
	re.Greater(merging.ModRevision, uint64(1))
	const path = "/3/merge"
	for _, invalid := range []string{"", "123%", "1&mod_revision=2", "0", "-1", "invalid", "18446744073709551616"} {
		status, body := keyspaceGroupRequest(re, suite.server, http.MethodDelete, path+"?mod_revision="+invalid, http.NoBody)
		re.Equal(http.StatusBadRequest, status, body)
		re.Contains(body, "invalid mod_revision")
	}
	status, body := keyspaceGroupRequest(re, suite.server, http.MethodDelete,
		fmt.Sprintf("%s?mod_revision=%d", path, merging.ModRevision-1), http.NoBody)
	re.Equal(http.StatusBadRequest, status, body)
	re.Contains(body, "keyspace group mod revision is stale")
	current, err := manager.GetKeyspaceGroupByID(targetID)
	re.NoError(err)
	re.Equal(merging.ModRevision, current.ModRevision)
	re.Equal([]uint32{sourceID}, current.MergeState.MergeList)

	status, body = keyspaceGroupRequest(re, suite.server, http.MethodDelete,
		fmt.Sprintf("%s?mod_revision=%d", path, merging.ModRevision), http.NoBody)
	re.Equal(http.StatusOK, status, body)
	re.JSONEq("null", body)
	re.Nil(MustLoadKeyspaceGroupByID(re, suite.server, targetID).MergeState)
	status, body = keyspaceGroupRequest(re, suite.server, http.MethodDelete, path, http.NoBody)
	re.Equal(http.StatusBadRequest, status, body)
	re.Contains(body, errs.ErrKeyspaceGroupNotInMerging.FastGenByArgs(targetID).Error())
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroup() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/delayStartServerLoop", `return(true)`))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/server/delayStartServerLoop"))
	}()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion"))
	}()

	keyspaceManager := suite.server.GetKeyspaceManager()
	re.NotNil(keyspaceManager)

	// Create test keyspaces (automatically added to default keyspace group 0)
	keyspaceMeta1, err := keyspaceManager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{
		Name:       "test_keyspace_1",
		CreateTime: 0,
	})
	re.NoError(err)
	keyspaceID1 := keyspaceMeta1.GetId()

	keyspaceMeta2, err := keyspaceManager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{
		Name:       "test_keyspace_2",
		CreateTime: 0,
	})
	re.NoError(err)
	keyspaceID2 := keyspaceMeta2.GetId()

	keyspaceMeta3, err := keyspaceManager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{
		Name:       "test_keyspace_3",
		CreateTime: 0,
	})
	re.NoError(err)
	keyspaceID3 := keyspaceMeta3.GetId()

	// Verify all keyspaces are in the default group
	kg := MustLoadKeyspaceGroupByID(re, suite.server, kgconstant.DefaultKeyspaceGroupID)
	re.Contains(kg.Keyspaces, keyspaceID1)
	re.Contains(kg.Keyspaces, keyspaceID2)
	re.Contains(kg.Keyspaces, keyspaceID3)

	// Test 1: Try to remove ENABLED keyspaces (should succeed but nothing removed)
	kg = MustRemoveKeyspacesFromGroup(re, suite.server, kgconstant.DefaultKeyspaceGroupID,
		[]uint32{keyspaceID1})
	// Verify nothing is removed (keyspace is still there because it's ENABLED)
	re.Contains(kg.Keyspaces, keyspaceID1)

	// Test 2: Update keyspaces to ARCHIVED/TOMBSTONE state and batch remove
	// Set keyspace1 to ARCHIVED
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID1, keyspacepb.KeyspaceState_DISABLED, 0)
	re.NoError(err)
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID1, keyspacepb.KeyspaceState_ARCHIVED, 0)
	re.NoError(err)

	// Set keyspace2 to TOMBSTONE
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID2, keyspacepb.KeyspaceState_DISABLED, 0)
	re.NoError(err)
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID2, keyspacepb.KeyspaceState_ARCHIVED, 0)
	re.NoError(err)
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID2, keyspacepb.KeyspaceState_TOMBSTONE, 0)
	re.NoError(err)

	// Batch remove keyspace1 and keyspace2
	MustRemoveKeyspacesFromGroup(re, suite.server, kgconstant.DefaultKeyspaceGroupID,
		[]uint32{keyspaceID1, keyspaceID2})

	// Verify both keyspaces are removed
	kg = MustLoadKeyspaceGroupByID(re, suite.server, kgconstant.DefaultKeyspaceGroupID)
	re.NotContains(kg.Keyspaces, keyspaceID1)
	re.NotContains(kg.Keyspaces, keyspaceID2)
	re.Contains(kg.Keyspaces, keyspaceID3) // keyspace3 should still be there
	_, err = keyspaceManager.LoadKeyspaceByID(suite.T().Context(), keyspaceID1)
	re.True(perrors.ErrorEqual(err, errs.ErrKeyspaceNotFound))
	_, err = keyspaceManager.LoadKeyspaceByID(suite.T().Context(), keyspaceID2)
	re.True(perrors.ErrorEqual(err, errs.ErrKeyspaceNotFound))

	// Test 3: Mix valid and invalid keyspaces
	// Set keyspace3 to ARCHIVED
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID3, keyspacepb.KeyspaceState_DISABLED, 0)
	re.NoError(err)
	_, err = keyspaceManager.UpdateKeyspaceStateByID(keyspaceID3, keyspacepb.KeyspaceState_ARCHIVED, 0)
	re.NoError(err)

	// Include: valid (keyspace3), already removed (keyspace1), non-existent (99999)
	// Should only remove keyspace3, others are skipped
	MustRemoveKeyspacesFromGroup(re, suite.server, kgconstant.DefaultKeyspaceGroupID,
		[]uint32{keyspaceID3, keyspaceID1, 99999})

	// Verify only keyspace3 is removed
	kg = MustLoadKeyspaceGroupByID(re, suite.server, kgconstant.DefaultKeyspaceGroupID)
	re.NotContains(kg.Keyspaces, keyspaceID3)
	_, err = keyspaceManager.LoadKeyspaceByID(suite.T().Context(), keyspaceID3)
	re.True(perrors.ErrorEqual(err, errs.ErrKeyspaceNotFound))

	// Test 4: Try to remove from non-existent group
	FailRemoveKeyspacesFromGroupWithCode(re, suite.server, 999,
		[]uint32{keyspaceID1}, http.StatusNotFound)

	// Test 5: Try to remove with empty keyspace list (should fail - empty list)
	FailRemoveKeyspacesFromGroupWithCode(re, suite.server, kgconstant.DefaultKeyspaceGroupID,
		[]uint32{}, http.StatusBadRequest)

	// Test 6: All keyspaces in wrong state (should succeed but nothing removed)
	keyspaceMeta4, err := keyspaceManager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{
		Name:       "test_keyspace_4",
		CreateTime: 0,
	})
	re.NoError(err)
	keyspaceID4 := keyspaceMeta4.GetId()

	kg = MustRemoveKeyspacesFromGroup(re, suite.server, kgconstant.DefaultKeyspaceGroupID,
		[]uint32{keyspaceID4}) // ENABLED state, will be skipped
	// Verify keyspace4 is still there
	re.Contains(kg.Keyspaces, keyspaceID4)
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromMissingGroupReturnsNotFound() {
	re := suite.Require()

	FailRemoveKeyspacesFromGroupWithCode(re, suite.server, 999,
		[]uint32{99999}, http.StatusNotFound)
}

func (suite *keyspaceGroupTestSuite) TestRemoveKeyspacesFromGroupLeadershipConflictReturnsConflict() {
	re := suite.Require()
	re.NoError(failpoint.Enable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion", "return(true)"))
	defer func() {
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/skipSplitRegion"))
	}()

	keyspaceManager := suite.server.GetKeyspaceManager()
	const keyspaceCount = 64 // One more than a full removal batch.
	keyspaceIDs := make([]uint32, 0, keyspaceCount)
	for i := range keyspaceCount {
		meta, err := keyspaceManager.CreateKeyspace(&keyspace.CreateKeyspaceRequest{
			Name: fmt.Sprintf("conflict_%d", i),
		})
		re.NoError(err)
		_, err = keyspaceManager.UpdateKeyspaceStateByID(meta.GetId(), keyspacepb.KeyspaceState_DISABLED, 0)
		re.NoError(err)
		_, err = keyspaceManager.UpdateKeyspaceStateByID(meta.GetId(), keyspacepb.KeyspaceState_ARCHIVED, 0)
		re.NoError(err)
		keyspaceIDs = append(keyspaceIDs, meta.GetId())
	}

	batchBoundaryCh := make(chan struct{}, 1)
	continueCh := make(chan struct{})
	re.NoError(failpoint.EnableCall("github.com/tikv/pd/pkg/keyspace/afterRemoveKeyspacesFromGroupBatch", func() {
		batchBoundaryCh <- struct{}{}
		select {
		case <-continueCh:
		case <-suite.ctx.Done():
		}
	}))
	defer func() {
		select {
		case <-continueCh:
		default:
			close(continueCh)
		}
		re.NoError(failpoint.Disable("github.com/tikv/pd/pkg/keyspace/afterRemoveKeyspacesFromGroupBatch"))
	}()

	params := &handlers.RemoveKeyspacesFromGroupParams{Keyspaces: keyspaceIDs}
	data, err := json.Marshal(params)
	re.NoError(err)
	httpReq, err := http.NewRequest(
		http.MethodDelete,
		suite.server.GetAddr()+keyspaceGroupsPrefix+"/0/keyspaces",
		bytes.NewBuffer(data),
	)
	re.NoError(err)
	type responseResult struct {
		statusCode int
		body       string
		err        error
	}
	resultCh := make(chan responseResult, 1)
	go func() {
		resp, err := tests.TestDialClient.Do(httpReq)
		if err != nil {
			resultCh <- responseResult{err: err}
			return
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		resultCh <- responseResult{statusCode: resp.StatusCode, body: string(body), err: err}
	}()

	select {
	case <-batchBoundaryCh:
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for a keyspace removal batch boundary")
	}

	leadership := suite.server.GetServer().GetMember().GetLeadership()
	oldTerm, ok := leadership.CaptureTerm()
	re.True(ok)
	etcdClient := suite.server.GetEtcdClient()
	newLease, err := etcdClient.Grant(suite.ctx, 60)
	re.NoError(err)
	re.NotEqual(oldTerm.LeaseID(), newLease.ID)
	_, err = etcdClient.Put(
		suite.ctx,
		leadership.GetLeaderKey(),
		oldTerm.LeaderValue(),
		clientv3.WithLease(newLease.ID),
	)
	re.NoError(err)
	defer func() {
		_, err := etcdClient.Put(
			suite.ctx,
			leadership.GetLeaderKey(),
			oldTerm.LeaderValue(),
			clientv3.WithLease(oldTerm.LeaseID()),
		)
		re.NoError(err)
		_, err = etcdClient.Revoke(suite.ctx, newLease.ID)
		re.NoError(err)
	}()
	close(continueCh)

	select {
	case result := <-resultCh:
		re.NoError(result.err)
		re.Equal(http.StatusConflict, result.statusCode, result.body)
		re.Contains(result.body, errs.ErrEtcdTxnConflict.Error())
	case <-time.After(5 * time.Second):
		re.FailNow("timed out waiting for keyspace removal response")
	}
}
