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

package command

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/pkg/keyspace/constant"
)

type gcBarrierWrite struct {
	method string
	id     string
	ts     uint64
	ttl    time.Duration
}

type fakeGCBarrierClient struct {
	pd.Client
	gc.GCStatesClient
	state    gc.GCState
	readErr  error
	local    *gc.GCBarrierInfo
	global   *gc.GlobalGCBarrierInfo
	writeErr error

	keyspaces []uint32
	reads     []gc.GCStatesAPIOptions
	writes    []gcBarrierWrite
	timeout   time.Duration
	closed    bool
}

func (*fakeGCBarrierClient) GetClusterID(context.Context) uint64 { return 7523456789012345678 }

func (c *fakeGCBarrierClient) Close() { c.closed = true }

func (c *fakeGCBarrierClient) GetGCStatesClient(id uint32) gc.GCStatesClient {
	c.keyspaces = append(c.keyspaces, id)
	return c
}

func (c *fakeGCBarrierClient) GetGCState(_ context.Context, opts ...gc.GCStatesAPIOption) (gc.GCState, error) {
	options := gc.DefaultGCStatesAPIOptions()
	for _, apply := range opts {
		apply(&options)
	}
	c.reads = append(c.reads, options)
	return c.state, c.readErr
}

func (c *fakeGCBarrierClient) SetGCBarrier(_ context.Context, id string, ts uint64, ttl time.Duration) (*gc.GCBarrierInfo, error) {
	c.writes = append(c.writes, gcBarrierWrite{"SetGCBarrier", id, ts, ttl})
	return c.local, c.writeErr
}

func (c *fakeGCBarrierClient) SetGlobalGCBarrier(_ context.Context, id string, ts uint64, ttl time.Duration) (*gc.GlobalGCBarrierInfo, error) {
	c.writes = append(c.writes, gcBarrierWrite{"SetGlobalGCBarrier", id, ts, ttl})
	return c.global, c.writeErr
}

func (c *fakeGCBarrierClient) DeleteGCBarrier(_ context.Context, id string) (*gc.GCBarrierInfo, error) {
	c.writes = append(c.writes, gcBarrierWrite{method: "DeleteGCBarrier", id: id})
	return c.local, c.writeErr
}

func (c *fakeGCBarrierClient) DeleteGlobalGCBarrier(_ context.Context, id string) (*gc.GlobalGCBarrierInfo, error) {
	c.writes = append(c.writes, gcBarrierWrite{method: "DeleteGlobalGCBarrier", id: id})
	return c.global, c.writeErr
}

func runGCBarrier(t *testing.T, client *fakeGCBarrierClient, args ...string) (output, warnings string, err error) {
	t.Helper()
	root := &cobra.Command{Use: "pd-ctl", SilenceErrors: true}
	root.PersistentFlags().StringP("pd", "u", "http://pd:2379", "")
	for _, flag := range []string{"cacert", "cert", "key"} {
		root.PersistentFlags().String(flag, flag+".pem", "")
	}
	root.AddCommand(buildGCBarrierCommand(func(
		_ context.Context, _ caller.Component, _ []string, security pd.SecurityOption, opts ...opt.ClientOption,
	) (pd.Client, error) {
		require.NotNil(t, client, "invalid arguments must fail before connecting to PD")
		require.Equal(t, pd.SecurityOption{CAPath: "cacert.pem", CertPath: "cert.pem", KeyPath: "key.pem"}, security)
		options := opt.NewOption()
		for _, apply := range opts {
			apply(options)
		}
		client.timeout = options.Timeout
		return client, nil
	}))
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs(append([]string{"gc-barrier"}, args...))
	err = root.Execute()
	if client != nil {
		require.Truef(t, client.closed, "client was not closed for %v", args)
	}
	if err != nil {
		require.Empty(t, stdout.String())
	}
	return stdout.String(), stderr.String(), err
}

// UseNumber preserves the low bits of cluster IDs and timestamps above 2^53.
func requireGCBarrierJSON(t *testing.T, expected, actual string) {
	t.Helper()
	decode := func(s string) any {
		t.Helper()
		d := json.NewDecoder(strings.NewReader(s))
		d.UseNumber()
		var v any
		require.NoErrorf(t, d.Decode(&v), "invalid JSON %q", s)
		require.ErrorIsf(t, d.Decode(&v), io.EOF, "trailing output in %q", s)
		return v
	}
	require.Equal(t, decode(expected), decode(actual))
}

func TestGCBarrierValidatesBeforeConnecting(t *testing.T) {
	for _, args := range [][]string{
		{"show", "--global"},
		{"show", "", "--global"},
		{"delete", " \t", "--unified"},
		{"show", "hold", "extra", "--global"},
		{"show", "hold"},
		{"delete", "hold", "--global=false", "--execute"},
		{"delete", "hold", "--global", "--unified"},
		{"delete", "hold", "--keyspace-id", "0", "--unified"},
		{"show", "hold", "--keyspace-id", "42", "--global"},
		{"show", "hold", "--keyspace-id=-1"},
		{"show", "hold", "--keyspace-id", "0x2a"},
		{"show", "hold", "--keyspace-id", "16777216"},
		{"show", "hold", "--keyspace-id", "4294967295"},
		{"show", "hold", "--keyspace-id", "4294967296"},
		{"show", "hold", "--unified", "--execute"},
		{"show", "hold", "--global", "--expect-cluster-id", "1"},
		{"show", "hold", "--unified", "--timeout", "0s"},
		{"delete", "hold", "--global", "--timeout=-1s"},
		{"delete", "hold", "--global", "--expect-cluster-id", "0xff"},
		{"delete", "hold", "--global", "--expect-cluster-id", "18446744073709551616"},
		{"set", "gc_worker", "--keyspace-id", "42", "--ts", "1", "--ttl", "30s"},
		{"delete", "gc_worker", "--unified", "--execute"},
		{"set", "hold", "--global", "--ttl", "30s"},
		{"set", "hold", "--global", "--ts", "0"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			_, _, err := runGCBarrier(t, nil, args...)
			require.Error(t, err)
		})
	}
	for _, ts := range []string{
		"", "auto", "-1", "18446744073709551616", "2026-09-10T04:00:00",
		"2026-09-10T04:00:00+24:00", "2026-09-10T04:00:00+08:60",
		"1969-12-31T23:59:59.999Z", "4199-11-24T01:22:57.664Z",
		"2026-09-10T04:00:00.1234Z", "2026-09-10T04:00:00.1230000001Z",
	} {
		t.Run("ts="+ts, func(t *testing.T) {
			_, _, err := runGCBarrier(t, nil, "set", "hold", "--global", "--ts", ts, "--ttl", "1s")
			require.Error(t, err)
		})
	}
	for _, ttl := range []string{"", "30", "0s", "-1s", "500ms", "1.000000001s", "9223372037s", "9223372036854775807ns"} {
		t.Run("ttl="+ttl, func(t *testing.T) {
			_, _, err := runGCBarrier(t, nil, "set", "hold", "--global", "--ts", "0", "--ttl", ttl)
			require.Error(t, err)
		})
	}
}

func TestGCBarrierShowAndPreview(t *testing.T) {
	const (
		unified       = constant.NullKeyspaceID
		localBarrier  = `{"barrier_id":"hold","barrier_ts":468978971443200001,"barrier_time":"2026-09-10T04:00:00Z","ttl_seconds":0}`
		globalBarrier = `{"barrier_id":"hold","barrier_ts":0,"ttl_seconds":9223372036854775807}`
	)
	for _, tc := range []struct {
		name       string
		args       []string
		keyspaceID uint32
		redirect   bool
		global     bool
		wantJSON   string
	}{
		{
			name:     "keyspace zero and zero TTL",
			args:     []string{"show", "hold", "--keyspace-id", "0"},
			wantJSON: `{"cluster_id":7523456789012345678,"scope":"keyspace","keyspace_id":0,"barrier":` + localBarrier + `}`,
		},
		{
			name:       "unified exact ID",
			args:       []string{"show", " hold ", "--unified"},
			keyspaceID: unified,
			wantJSON: `{"cluster_id":7523456789012345678,"scope":"unified","keyspace_id":4294967295,
				"barrier":{"barrier_id":" hold ","barrier_ts":0,"ttl_seconds":1}}`,
		},
		{
			name:       "redirected show",
			args:       []string{"show", "hold", "--keyspace-id", "42"},
			keyspaceID: 42, redirect: true,
			wantJSON: `{"cluster_id":7523456789012345678,"scope":"unified","keyspace_id":4294967295,
				"requested_keyspace_id":42,"effective_keyspace_id":4294967295,"barrier":` + localBarrier + `}`,
		},
		{
			name:       "global same ID",
			args:       []string{"show", "hold", "--global"},
			keyspaceID: unified, global: true,
			wantJSON: `{"cluster_id":7523456789012345678,"scope":"global","barrier":` + globalBarrier + `}`,
		},
		{
			name: "create with offset and milliseconds",
			args: []string{"set", "new", "--keyspace-id", "16777215", "--ts", "2026-09-10T12:00:00.123+08:00",
				"--ttl", "1h30m", "-u", "https://user:password@pd:2379,https://other:2379"},
			keyspaceID: constant.MaxValidKeyspaceID,
			wantJSON: `{"operation":"set","dry_run":true,"pd":["https://pd:2379","https://other:2379"],
				"cluster_id":7523456789012345678,"scope":"keyspace","keyspace_id":16777215,"barrier_id":"new",
				"txn_safe_point":100,"gc_safe_point":90,"current_barrier":null,
				"requested_barrier":{"barrier_id":"new","barrier_ts":468978971475443712,
					"barrier_time":"2026-09-10T04:00:00.123Z","ttl_seconds":5400}}`,
		},
		{
			name:       "latest representable millisecond",
			args:       []string{"set", "new", "--unified", "--ts", "4199-11-24T01:22:57.663Z", "--ttl", "never", "--execute=false"},
			keyspaceID: unified,
			wantJSON: `{"operation":"set","dry_run":true,"pd":["http://pd:2379"],"cluster_id":7523456789012345678,
				"scope":"unified","keyspace_id":4294967295,"barrier_id":"new","txn_safe_point":100,"gc_safe_point":90,
				"current_barrier":null,"requested_barrier":{"barrier_id":"new","barrier_ts":18446744073709289472,
					"barrier_time":"4199-11-24T01:22:57.663Z","ttl_seconds":9223372036854775807}}`,
		},
		{
			name:       "unified delete",
			args:       []string{"delete", "hold", "--unified", "--expect-cluster-id", "7523456789012345678"},
			keyspaceID: unified,
			wantJSON: `{"operation":"delete","dry_run":true,"pd":["http://pd:2379"],"cluster_id":7523456789012345678,
				"scope":"unified","keyspace_id":4294967295,"barrier_id":"hold","txn_safe_point":100,"gc_safe_point":90,
				"current_barrier":` + localBarrier + `}`,
		},
		{
			name:       "global update with zero TS",
			args:       []string{"set", "hold", "--global", "--ts", "0", "--ttl", "30s"},
			keyspaceID: unified, global: true,
			wantJSON: `{"operation":"set","dry_run":true,"pd":["http://pd:2379"],"cluster_id":7523456789012345678,
				"scope":"global","barrier_id":"hold","current_barrier":` + globalBarrier + `,
				"requested_barrier":{"barrier_id":"hold","barrier_ts":0,"ttl_seconds":30}}`,
		},
		{
			name:       "missing global delete",
			args:       []string{"delete", "missing", "--global"},
			keyspaceID: unified, global: true,
			wantJSON: `{"operation":"delete","dry_run":true,"pd":["http://pd:2379"],"cluster_id":7523456789012345678,
				"scope":"global","barrier_id":"missing","current_barrier":null}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := tc.keyspaceID
			if tc.redirect {
				id = unified
			}
			state := gc.NewGCStateWithGCBarriers(id, 100, 90, []*gc.GCBarrierInfo{
				nil, {BarrierID: "hold-old"}, {BarrierID: "hold", BarrierTS: 468978971443200001},
				{BarrierID: " hold ", TTL: time.Second},
			}).WithGlobalGCBarriers([]*gc.GlobalGCBarrierInfo{nil, {BarrierID: "hold", TTL: gc.TTLNeverExpire}})
			state.IsKeyspaceLevelGC = id != unified
			client := &fakeGCBarrierClient{state: state}
			out, _, err := runGCBarrier(t, client, tc.args...)
			require.NoError(t, err)
			requireGCBarrierJSON(t, tc.wantJSON, out)
			require.Equal(t, 30*time.Second, client.timeout)
			require.Equal(t, []uint32{tc.keyspaceID}, client.keyspaces)
			require.Equal(t, []gc.GCStatesAPIOptions{{
				ExcludeGCBarriers: tc.global, ExcludeGlobalGCBarriers: !tc.global,
			}}, client.reads)
			require.Empty(t, client.writes)
		})
	}
}

func TestGCBarrierExecute(t *testing.T) {
	for _, tc := range []struct {
		name       string
		args       []string
		keyspaceID uint32
		wantWrite  gcBarrierWrite
		local      *gc.GCBarrierInfo
		global     *gc.GlobalGCBarrierInfo
		wantJSON   string
	}{
		{
			name:       "keyspace zero TS and largest finite TTL",
			args:       []string{"set", " hold ", "--keyspace-id", "42", "--ts", "0", "--ttl", "9223372036s"},
			keyspaceID: 42,
			wantWrite:  gcBarrierWrite{"SetGCBarrier", " hold ", 0, 9223372036 * time.Second},
			local:      &gc.GCBarrierInfo{BarrierID: " hold ", TTL: 9223372036 * time.Second},
			wantJSON: `{"operation":"set","dry_run":false,"cluster_id":7523456789012345678,"scope":"keyspace",
				"keyspace_id":42,"barrier":{"barrier_id":" hold ","barrier_ts":0,"ttl_seconds":9223372036}}`,
		},
		{
			name:       "unified zero TS",
			args:       []string{"set", "hold", "--unified", "--ts", "0", "--ttl", "never"},
			keyspaceID: constant.NullKeyspaceID,
			wantWrite:  gcBarrierWrite{"SetGCBarrier", "hold", 0, gc.TTLNeverExpire},
			local:      &gc.GCBarrierInfo{BarrierID: "hold", TTL: gc.TTLNeverExpire},
			wantJSON: `{"operation":"set","dry_run":false,"cluster_id":7523456789012345678,"scope":"unified",
				"keyspace_id":4294967295,"barrier":{"barrier_id":"hold","barrier_ts":0,"ttl_seconds":9223372036854775807}}`,
		},
		{
			name:       "global server-selected TS and returned TTL",
			args:       []string{"set", "gc_worker", "--global", "--ts", "0", "--ttl", "30s"},
			keyspaceID: constant.NullKeyspaceID,
			wantWrite:  gcBarrierWrite{"SetGlobalGCBarrier", "gc_worker", 0, 30 * time.Second},
			global:     &gc.GlobalGCBarrierInfo{BarrierID: "gc_worker", BarrierTS: 468978971443200001, TTL: 31 * time.Second},
			wantJSON: `{"operation":"set","dry_run":false,"cluster_id":7523456789012345678,"scope":"global",
				"barrier":{"barrier_id":"gc_worker","barrier_ts":468978971443200001,
					"barrier_time":"2026-09-10T04:00:00Z","ttl_seconds":31}}`,
		},
		{
			name:       "maximum uint64 timestamp",
			args:       []string{"set", "hold", "--global", "--ts", "18446744073709551615", "--ttl", "1s"},
			keyspaceID: constant.NullKeyspaceID,
			wantWrite:  gcBarrierWrite{"SetGlobalGCBarrier", "hold", math.MaxUint64, time.Second},
			global:     &gc.GlobalGCBarrierInfo{BarrierID: "hold", BarrierTS: math.MaxUint64, TTL: time.Second},
			wantJSON: `{"operation":"set","dry_run":false,"cluster_id":7523456789012345678,"scope":"global",
				"barrier":{"barrier_id":"hold","barrier_ts":18446744073709551615,
					"barrier_time":"4199-11-24T01:22:57.663Z","ttl_seconds":1}}`,
		},
		{
			name:       "keyspace missing delete",
			args:       []string{"delete", "hold", "--keyspace-id", "42", "--expect-cluster-id", "7523456789012345678"},
			keyspaceID: 42,
			wantWrite:  gcBarrierWrite{method: "DeleteGCBarrier", id: "hold"},
			wantJSON: `{"operation":"delete","dry_run":false,"cluster_id":7523456789012345678,"scope":"keyspace",
				"keyspace_id":42,"barrier_id":"hold","deleted_barrier":null}`,
		},
		{
			name:       "unified delete",
			args:       []string{"delete", "hold", "--unified"},
			keyspaceID: constant.NullKeyspaceID,
			wantWrite:  gcBarrierWrite{method: "DeleteGCBarrier", id: "hold"},
			local:      &gc.GCBarrierInfo{BarrierID: "hold", BarrierTS: 1, TTL: 20 * time.Second},
			wantJSON: `{"operation":"delete","dry_run":false,"cluster_id":7523456789012345678,"scope":"unified",
				"keyspace_id":4294967295,"barrier_id":"hold","deleted_barrier":{"barrier_id":"hold",
				"barrier_ts":1,"barrier_time":"1970-01-01T00:00:00Z","ttl_seconds":20}}`,
		},
		{
			name:       "global delete",
			args:       []string{"delete", "hold", "--global"},
			keyspaceID: constant.NullKeyspaceID,
			wantWrite:  gcBarrierWrite{method: "DeleteGlobalGCBarrier", id: "hold"},
			global:     &gc.GlobalGCBarrierInfo{BarrierID: "hold", TTL: 7 * time.Second},
			wantJSON: `{"operation":"delete","dry_run":false,"cluster_id":7523456789012345678,"scope":"global",
				"barrier_id":"hold","deleted_barrier":{"barrier_id":"hold","barrier_ts":0,"ttl_seconds":7}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeGCBarrierClient{local: tc.local, global: tc.global}
			client.state = gc.NewGCStateWithoutGCBarriers(tc.keyspaceID, 100, 90)
			client.state.IsKeyspaceLevelGC = tc.keyspaceID != constant.NullKeyspaceID
			out, stderr, err := runGCBarrier(t, client, append(tc.args, "--execute", "--timeout", "45s")...)
			require.NoError(t, err)
			requireGCBarrierJSON(t, tc.wantJSON, out)
			if tc.wantWrite.ttl == gc.TTLNeverExpire {
				require.Contains(t, stderr, "never")
			}
			require.Equal(t, 45*time.Second, client.timeout)
			require.Equal(t, []uint32{tc.keyspaceID}, client.keyspaces)
			if tc.keyspaceID == constant.NullKeyspaceID {
				require.Empty(t, client.reads)
			} else {
				require.Equal(t, []gc.GCStatesAPIOptions{gc.DefaultGCStatesAPIOptions()}, client.reads)
			}
			require.Equal(t, []gcBarrierWrite{tc.wantWrite}, client.writes)
		})
	}
}

func TestGCBarrierReadAndPreflightErrors(t *testing.T) {
	unified := gc.NewGCStateWithGCBarriers(constant.NullKeyspaceID, 100, 90, nil)
	wrongID := gc.NewGCStateWithGCBarriers(43, 100, 90, nil)
	wrongID.IsKeyspaceLevelGC = true
	for _, tc := range []struct {
		name    string
		args    []string
		state   gc.GCState
		readErr error
		wantErr string
	}{
		{
			name: "missing ID", args: []string{"show", "hold", "--unified"},
			state: unified, wantErr: "not found",
		},
		{
			name: "empty global list", args: []string{"show", "hold", "--global"},
			state: unified.WithGlobalGCBarriers(nil), wantErr: "not found",
		},
		{
			name: "unsupported global show", args: []string{"show", "hold", "--global"},
			state: unified, wantErr: "global GC barriers",
		},
		{
			name: "unsupported global preview", args: []string{"delete", "hold", "--global"},
			state: unified, wantErr: "global GC barriers",
		},
		{
			name: "redirected preview", args: []string{"delete", "hold", "--keyspace-id", "42"},
			state: unified, wantErr: "--unified",
		},
		{
			name: "redirected execute", args: []string{"set", "hold", "--keyspace-id", "42", "--ts", "0", "--ttl", "1s", "--execute"},
			state: unified, wantErr: "--unified",
		},
		{
			name: "wrong GC mode", args: []string{"delete", "hold", "--keyspace-id", "42", "--execute"},
			state: gc.NewGCStateWithoutGCBarriers(42, 100, 90), wantErr: "--unified",
		},
		{
			name: "wrong effective ID", args: []string{"delete", "hold", "--keyspace-id", "42", "--execute"},
			state: wrongID, wantErr: "43",
		},
		{
			name: "preflight failed", args: []string{"delete", "hold", "--keyspace-id", "42", "--execute"},
			readErr: status.Error(codes.Unavailable, "PD unavailable"), wantErr: "PD unavailable",
		},
		{
			name: "wrong cluster preview", args: []string{"delete", "hold", "--unified", "--expect-cluster-id", "0"},
			wantErr: "cluster ID mismatch",
		},
		{
			name: "wrong cluster execute", args: []string{"delete", "hold", "--global", "--expect-cluster-id", "7523456789012345679", "--execute"},
			wantErr: "cluster ID mismatch",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeGCBarrierClient{state: tc.state, readErr: tc.readErr}
			_, _, err := runGCBarrier(t, client, tc.args...)
			require.ErrorContains(t, err, tc.wantErr)
			require.Empty(t, client.writes)
		})
	}
}

func TestGCBarrierRejectsUnknownWrite(t *testing.T) {
	for _, scope := range []string{gcBarrierKeyspace, gcBarrierUnified, gcBarrierGlobal} {
		t.Run(scope, func(t *testing.T) {
			client := &fakeGCBarrierClient{}
			req := gcBarrierRequest{operation: "unknown", scope: scope, barrierID: "hold"}
			_, err := req.write(t.Context(), client)
			require.ErrorContains(t, err, "unsupported GC barrier operation")
			require.Empty(t, client.writes)
		})
	}
}

func TestGCBarrierWriteErrors(t *testing.T) {
	for _, code := range []codes.Code{codes.Unimplemented, codes.FailedPrecondition, codes.DeadlineExceeded, codes.Unavailable} {
		t.Run(code.String(), func(t *testing.T) {
			client := &fakeGCBarrierClient{writeErr: status.Error(code, "PD error")}
			_, _, err := runGCBarrier(t, client, "delete", "hold", "--global", "--execute")
			for _, part := range []string{"delete", "hold", "global", "PD error"} {
				require.ErrorContains(t, err, part)
			}
			if code == codes.DeadlineExceeded || code == codes.Unavailable {
				require.ErrorContains(t, err, "outcome is unknown")
				require.ErrorContains(t, err, "gc-barrier show")
			}
			require.Empty(t, client.reads)
			require.Equal(t, []gcBarrierWrite{{method: "DeleteGlobalGCBarrier", id: "hold"}}, client.writes)
		})
	}
}
