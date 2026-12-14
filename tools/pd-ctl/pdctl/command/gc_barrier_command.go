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
	"context"
	goerrors "errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/errors"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/tsoutil"
)

const (
	gcBarrierShow   = "show"
	gcBarrierSet    = "set"
	gcBarrierDelete = "delete"

	gcBarrierKeyspace = "keyspace"
	gcBarrierUnified  = "unified"
	gcBarrierGlobal   = "global"
)

type gcBarrierFlags struct {
	keyspaceID      string
	unified         bool
	global          bool
	ts              string
	ttl             string
	execute         bool
	expectClusterID string
}

type gcBarrierRequest struct {
	operation       string
	barrierID       string
	scope           string
	keyspaceID      uint32
	ts              uint64
	ttl             time.Duration
	execute         bool
	expectClusterID *uint64
}

// NewGCBarrierCommand returns the command for inspecting and managing individual GC barriers.
func NewGCBarrierCommand() *cobra.Command {
	return buildGCBarrierCommand(pd.NewClientWithContext)
}

func buildGCBarrierCommand(factory pdClientFactory) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "gc-barrier",
		Short: "show, set or delete a GC barrier by its exact ID",
		Long: "Use gc-state to list barriers, then select one by its exact ID and scope. " +
			"Set and delete preview the change unless you pass --execute. " +
			"A preview does not lock the record. Releasing a barrier can allow GC to remove history still needed by a service.",
		Example: "  pd-ctl gc-barrier show backup --unified\n" +
			"  pd-ctl gc-barrier set emergency-hold --keyspace-id 42 --ts 2026-09-10T04:00:00Z --ttl 24h\n" +
			"  pd-ctl gc-barrier delete backup --global",
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		Annotations:  map[string]string{ErrorsToStderrAnnotation: "true"},
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmd.PersistentFlags().Duration(gcStateTimeoutFlag, defaultGCStateTimeout, "timeout for each GC RPC")
	cmd.AddCommand(
		newGCBarrierSubcommand(factory, gcBarrierShow, "show a GC barrier, including records with zero remaining TTL"),
		newGCBarrierSubcommand(factory, gcBarrierSet, "preview creating or updating a GC barrier and resetting its TTL"),
		newGCBarrierSubcommand(factory, gcBarrierDelete, "preview deleting a GC barrier"),
	)
	return cmd
}

func newGCBarrierSubcommand(factory pdClientFactory, operation, short string) *cobra.Command {
	var flags gcBarrierFlags
	cmd := &cobra.Command{
		Use:          operation + " <barrier-id> (--keyspace-id <id> | --unified | --global)",
		Short:        short,
		Args:         cobra.ExactArgs(1),
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			req, err := flags.parse(cmd, args[0])
			if err != nil {
				return err
			}
			scope := req.scope
			if scope == gcBarrierKeyspace {
				scope = fmt.Sprintf("keyspace %d", req.keyspaceID)
			}
			return errors.Annotatef(req.run(cmd, factory), "gc-barrier %s %q (%s)", operation, req.barrierID, scope)
		},
	}
	f := cmd.Flags()
	f.StringVar(&flags.keyspaceID, "keyspace-id", "", "decimal ID of a keyspace with independent GC")
	f.BoolVar(&flags.unified, "unified", false, "target the shared GC scope of all unified-GC keyspaces")
	f.BoolVar(&flags.global, "global", false, "target a global barrier affecting every GC scope")
	if operation == gcBarrierSet || operation == gcBarrierDelete {
		f.BoolVar(&flags.execute, "execute", false, "apply the change instead of previewing it")
		f.StringVar(&flags.expectClusterID, "expect-cluster-id", "", "require this decimal cluster ID before preview or execution")
	}
	if operation == gcBarrierSet {
		f.StringVar(&flags.ts, "ts", "", "required decimal TSO (including 0, interpreted by PD) or RFC3339 time with millisecond precision")
		f.StringVar(&flags.ttl, "ttl", "", "required positive whole-second duration (e.g. 24h) or never")
	}
	return cmd
}

func (f *gcBarrierFlags) parse(cmd *cobra.Command, id string) (*gcBarrierRequest, error) {
	if strings.TrimSpace(id) == "" {
		return nil, errors.New("barrier ID must not be empty or whitespace")
	}
	r := &gcBarrierRequest{
		operation:  cmd.Name(),
		barrierID:  id,
		keyspaceID: constant.NullKeyspaceID,
		execute:    f.execute,
	}
	hasID := cmd.Flags().Changed("keyspace-id")
	switch {
	case hasID && !f.unified && !f.global:
		keyspaceID, err := strconv.ParseUint(f.keyspaceID, 10, 32)
		if err != nil || keyspaceID > uint64(constant.MaxValidKeyspaceID) {
			return nil, errors.Errorf("invalid --keyspace-id %q: expected 0 through %d", f.keyspaceID, constant.MaxValidKeyspaceID)
		}
		r.scope = gcBarrierKeyspace
		r.keyspaceID = uint32(keyspaceID)
	case !hasID && f.unified && !f.global:
		r.scope = gcBarrierUnified
	case !hasID && !f.unified && f.global:
		r.scope = gcBarrierGlobal
	default:
		return nil, errors.New("specify exactly one of --keyspace-id, --unified or --global")
	}
	if r.operation != gcBarrierShow && r.scope != gcBarrierGlobal && id == keypath.GCWorkerServiceSafePointID {
		return nil, errors.Errorf("barrier ID %q is reserved for local GC", id)
	}
	if cmd.Flags().Changed("expect-cluster-id") {
		clusterID, err := strconv.ParseUint(f.expectClusterID, 10, 64)
		if err != nil {
			return nil, errors.Annotate(err, "invalid --expect-cluster-id")
		}
		r.expectClusterID = &clusterID
	}
	if r.operation == gcBarrierSet {
		if f.ts == "" || f.ttl == "" {
			return nil, errors.New("set requires both --ts and --ttl")
		}
		ts, err := parseGCBarrierTS(f.ts)
		if err != nil {
			return nil, err
		}
		r.ts = ts
		if f.ttl == "never" {
			r.ttl = gc.TTLNeverExpire
		} else {
			ttl, err := time.ParseDuration(f.ttl)
			if err != nil || ttl <= 0 || ttl%time.Second != 0 {
				return nil, errors.Errorf("invalid --ttl %q: expected a positive whole-second duration or never", f.ttl)
			}
			r.ttl = ttl
		}
	}
	return r, nil
}

// time.Parse accepts some non-RFC3339 inputs and truncates fractions beyond nanoseconds.
// Check the original clock and offset so no sub-millisecond digits can be lost.
var gcBarrierRFC3339Clock = regexp.MustCompile(`T\d\d:\d\d:\d\d(?:\.\d{1,3}0*)?(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$`)

func parseGCBarrierTS(value string) (uint64, error) {
	if ts, err := strconv.ParseUint(value, 10, 64); err == nil {
		return ts, nil
	}
	t, err := time.Parse(time.RFC3339, value)
	if err != nil || !gcBarrierRFC3339Clock.MatchString(value) {
		return 0, errors.Errorf("invalid --ts %q: expected a decimal uint64 TSO or RFC3339 time with millisecond precision", value)
	}
	// UnixNano overflows before the largest physical time representable in a TSO.
	ts := tsoutil.ComposeTS(t.UnixMilli(), 0)
	if physical, _ := tsoutil.ParseTS(ts); !physical.Equal(t) {
		return 0, errors.Errorf("invalid --ts %q: time outside the TSO range", value)
	}
	return ts, nil
}

type gcBarrierTarget struct {
	ClusterID  uint64  `json:"cluster_id"`
	Scope      string  `json:"scope"`
	KeyspaceID *uint32 `json:"keyspace_id,omitempty"`
}

type gcBarrierShowOutput struct {
	gcBarrierTarget
	RequestedKeyspaceID *uint32          `json:"requested_keyspace_id,omitempty"`
	EffectiveKeyspaceID *uint32          `json:"effective_keyspace_id,omitempty"`
	Barrier             *gcBarrierOutput `json:"barrier"`
}

type gcBarrierPreview struct {
	Operation string   `json:"operation"`
	DryRun    bool     `json:"dry_run"`
	PD        []string `json:"pd"`
	gcBarrierTarget
	BarrierID        string           `json:"barrier_id"`
	TxnSafePoint     *uint64          `json:"txn_safe_point,omitempty"`
	GCSafePoint      *uint64          `json:"gc_safe_point,omitempty"`
	CurrentBarrier   *gcBarrierOutput `json:"current_barrier"`
	RequestedBarrier *gcBarrierOutput `json:"requested_barrier,omitempty"`
}

type gcBarrierSetOutput struct {
	Operation string `json:"operation"`
	DryRun    bool   `json:"dry_run"`
	gcBarrierTarget
	Barrier *gcBarrierOutput `json:"barrier"`
}

type gcBarrierDeleteOutput struct {
	Operation string `json:"operation"`
	DryRun    bool   `json:"dry_run"`
	gcBarrierTarget
	BarrierID      string           `json:"barrier_id"`
	DeletedBarrier *gcBarrierOutput `json:"deleted_barrier"`
}

func (b gcBarrierFields) outputWithTime() *gcBarrierOutput {
	out := b.output()
	if b.barrierTS != 0 {
		t, _ := tsoutil.ParseTS(b.barrierTS)
		out.BarrierTime = t.UTC().Format(time.RFC3339Nano)
	}
	return &out
}

func (r *gcBarrierRequest) run(cmd *cobra.Command, factory pdClientFactory) error {
	client, err := newGCPDClient(cmd, factory)
	if err != nil {
		return errors.Annotate(err, "failed to create PD RPC client")
	}
	defer client.Close()

	ctx := cmd.Context()
	target := gcBarrierTarget{ClusterID: client.GetClusterID(ctx), Scope: r.scope}
	if r.expectClusterID != nil && *r.expectClusterID != target.ClusterID {
		return errors.Errorf("cluster ID mismatch: expected %d, connected to %d", *r.expectClusterID, target.ClusterID)
	}
	if r.scope != gcBarrierGlobal {
		target.KeyspaceID = &r.keyspaceID
	}
	if r.ttl == gc.TTLNeverExpire {
		cmd.PrintErrln("A barrier with --ttl never can block GC indefinitely until it is updated or deleted.")
	}
	c := client.GetGCStatesClient(r.keyspaceID)
	if !r.execute {
		return r.inspect(cmd, c, target)
	}

	// Only an ordinary keyspace can be redirected to unified GC. Check its
	// effective scope without fetching either barrier list before writing.
	if r.scope == gcBarrierKeyspace {
		state, err := c.GetGCState(ctx)
		if err != nil {
			return errors.Annotate(err, "failed to verify GC scope with GetGCState")
		}
		if err := r.checkKeyspace(state); err != nil {
			return err
		}
	}
	barrier, err := r.write(ctx, c)
	if err != nil {
		if gcBarrierWriteOutcomeUnknown(err) {
			return errors.Annotate(err, "write outcome is unknown. Verify with gc-barrier show before retrying")
		}
		return err
	}
	if r.operation == gcBarrierSet {
		if barrier == nil {
			return errors.New("received no barrier from PD after set. Verify with gc-barrier show before retrying")
		}
		return writeGCStateJSON(cmd, gcBarrierSetOutput{
			Operation: r.operation, gcBarrierTarget: target, Barrier: barrier,
		})
	}
	return writeGCStateJSON(cmd, gcBarrierDeleteOutput{
		Operation: r.operation, gcBarrierTarget: target, BarrierID: r.barrierID, DeletedBarrier: barrier,
	})
}

func gcBarrierWriteOutcomeUnknown(err error) bool {
	// The client also returns plain errors for rejections in the PD response
	// header. Only treat Unknown as an RPC failure for actual gRPC statuses.
	if s, ok := status.FromError(errors.Cause(err)); ok {
		switch s.Code() {
		case codes.DeadlineExceeded, codes.Unavailable, codes.Canceled, codes.Unknown:
			return true
		}
	}
	var networkErr net.Error
	return goerrors.Is(err, context.Canceled) || goerrors.Is(err, context.DeadlineExceeded) ||
		goerrors.Is(err, io.EOF) || goerrors.Is(err, io.ErrUnexpectedEOF) || goerrors.As(err, &networkErr)
}

func (r *gcBarrierRequest) checkKeyspace(state gc.GCState) error {
	if state.KeyspaceID == constant.NullKeyspaceID || !state.IsKeyspaceLevelGC {
		return errors.New("keyspace does not have independent GC. Use --unified explicitly to change shared GC barriers")
	}
	if state.KeyspaceID != r.keyspaceID {
		return errors.Errorf("unexpected effective keyspace ID %d", state.KeyspaceID)
	}
	return nil
}

func (r *gcBarrierRequest) inspect(cmd *cobra.Command, c gc.GCStatesClient, target gcBarrierTarget) error {
	option := gc.ExcludeGCBarriers(false)
	if r.scope == gcBarrierGlobal {
		option = gc.ExcludeGlobalGCBarriers(false)
	}
	state, err := c.GetGCState(cmd.Context(), option)
	if err != nil {
		return errors.Annotate(err, "failed to read barriers with GetGCState")
	}
	if r.scope == gcBarrierKeyspace && r.operation != gcBarrierShow {
		if err := r.checkKeyspace(state); err != nil {
			return err
		}
	}

	current, err := r.findBarrier(state)
	if err != nil {
		return err
	}
	if r.operation == gcBarrierShow {
		if current == nil {
			return errors.New("barrier not found")
		}
		out := gcBarrierShowOutput{gcBarrierTarget: target, Barrier: current}
		if r.scope == gcBarrierKeyspace && state.KeyspaceID != r.keyspaceID {
			out.RequestedKeyspaceID = &r.keyspaceID
			out.EffectiveKeyspaceID = &state.KeyspaceID
			out.KeyspaceID = &state.KeyspaceID
			if state.KeyspaceID == constant.NullKeyspaceID {
				out.Scope = gcBarrierUnified
			}
		}
		return writeGCStateJSON(cmd, out)
	}

	out := gcBarrierPreview{
		Operation:       r.operation,
		DryRun:          true,
		PD:              gcBarrierEndpoints(cmd),
		gcBarrierTarget: target,
		BarrierID:       r.barrierID,
		CurrentBarrier:  current,
	}
	if r.scope != gcBarrierGlobal {
		out.TxnSafePoint = &state.TxnSafePoint
		out.GCSafePoint = &state.GCSafePoint
	}
	if r.operation == gcBarrierSet {
		requested := gcBarrierFields{barrierID: r.barrierID, barrierTS: r.ts, ttl: r.ttl}
		out.RequestedBarrier = requested.outputWithTime()
	}
	return writeGCStateJSON(cmd, out)
}

// Retain the configured endpoints, excluding credentials and query strings.
func gcBarrierEndpoints(cmd *cobra.Command) []string {
	endpoints := getEndpoints(cmd)
	for i, addr := range endpoints {
		if !strings.Contains(addr, "://") && !strings.HasPrefix(addr, "//") {
			addr = "//" + addr
		}
		u, err := url.Parse(addr)
		if err != nil || u.Host == "" {
			endpoints[i] = "[redacted]"
			continue
		}
		u.User = nil
		u.RawQuery = ""
		u.Fragment = ""
		endpoints[i] = strings.TrimPrefix(u.String(), "//")
	}
	return endpoints
}

func (r *gcBarrierRequest) findBarrier(state gc.GCState) (*gcBarrierOutput, error) {
	if r.scope == gcBarrierGlobal {
		if !state.HasGlobalGCBarriers() {
			return nil, errors.New("this PD server does not support reading global GC barriers with GetGCState")
		}
		barriers, err := state.GetGlobalGCBarriers()
		if err != nil {
			return nil, errors.WithStack(err)
		}
		return findGCBarrier(barriers, r.barrierID, globalGCBarrierFields), nil
	}
	barriers, err := state.GetGCBarriers()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return findGCBarrier(barriers, r.barrierID, localGCBarrierFields), nil
}

func findGCBarrier[T any](barriers []*T, id string, extract func(*T) gcBarrierFields) *gcBarrierOutput {
	for _, b := range barriers {
		if b == nil {
			continue
		}
		fields := extract(b)
		if fields.barrierID == id {
			return fields.outputWithTime()
		}
	}
	return nil
}

func (r *gcBarrierRequest) write(ctx context.Context, c gc.GCStatesClient) (*gcBarrierOutput, error) {
	var (
		local  *gc.GCBarrierInfo
		global *gc.GlobalGCBarrierInfo
		err    error
	)
	switch r.operation {
	case gcBarrierSet:
		if r.scope == gcBarrierGlobal {
			global, err = c.SetGlobalGCBarrier(ctx, r.barrierID, r.ts, r.ttl)
		} else {
			local, err = c.SetGCBarrier(ctx, r.barrierID, r.ts, r.ttl)
		}
	case gcBarrierDelete:
		if r.scope == gcBarrierGlobal {
			global, err = c.DeleteGlobalGCBarrier(ctx, r.barrierID)
		} else {
			local, err = c.DeleteGCBarrier(ctx, r.barrierID)
		}
	default:
		return nil, errors.Errorf("unsupported GC barrier operation %q", r.operation)
	}
	if err != nil {
		return nil, err
	}
	if global != nil {
		return globalGCBarrierFields(global).outputWithTime(), nil
	}
	if local != nil {
		return localGCBarrierFields(local).outputWithTime(), nil
	}
	return nil, nil
}
