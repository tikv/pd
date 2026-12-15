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
	"encoding/json"
	"math"
	"time"

	"github.com/spf13/cobra"

	"github.com/pingcap/errors"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
)

const (
	gcTimeoutFlag    = "timeout"
	defaultGCTimeout = 30 * time.Second
)

// NewGCCommand groups GC state inspection and barrier management.
func NewGCCommand() *cobra.Command {
	return buildGCCommand(newPDGCStateReader, pd.NewClientWithContext)
}

func buildGCCommand(stateFactory gcStateReaderFactory, barrierFactory pdClientFactory) *cobra.Command {
	cmd := &cobra.Command{
		Use:          "gc",
		Short:        "inspect GC state and manage GC barriers",
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		Annotations:  map[string]string{ErrorsToStderrAnnotation: "true"},
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmd.PersistentFlags().Duration(gcTimeoutFlag, defaultGCTimeout, "timeout for each GC RPC")
	cmd.AddCommand(buildGCStateCommand(stateFactory), buildGCBarrierCommand(barrierFactory))
	return cmd
}

type pdClientFactory func(
	ctx context.Context,
	callerComponent caller.Component,
	svrAddrs []string,
	security pd.SecurityOption,
	opts ...opt.ClientOption,
) (pd.Client, error)

// The 2603 client keeps selective reads separate from its original GC API.
type gcCommandClient interface {
	gc.GCStatesClient
	gc.StatesReader
}

func getGCCommandClient(client pd.Client, keyspaceID uint32) (gcCommandClient, error) {
	c, ok := client.GetGCStatesClient(keyspaceID).(gcCommandClient)
	if !ok {
		return nil, errors.New("PD client does not support GC barrier selection")
	}
	return c, nil
}

type gcBarrierOutput struct {
	BarrierID   string `json:"barrier_id"`
	BarrierTS   uint64 `json:"barrier_ts"`
	BarrierTime string `json:"barrier_time,omitempty"`
	TTLSeconds  int64  `json:"ttl_seconds"`
}

type gcBarrierFields struct {
	barrierID string
	barrierTS uint64
	ttl       time.Duration
}

func localGCBarrierFields(b *gc.GCBarrierInfo) gcBarrierFields {
	return gcBarrierFields{barrierID: b.BarrierID, barrierTS: b.BarrierTS, ttl: b.TTL}
}

func globalGCBarrierFields(b *gc.GlobalGCBarrierInfo) gcBarrierFields {
	return gcBarrierFields{barrierID: b.BarrierID, barrierTS: b.BarrierTS, ttl: b.TTL}
}

func (b gcBarrierFields) output() gcBarrierOutput {
	return gcBarrierOutput{BarrierID: b.barrierID, BarrierTS: b.barrierTS, TTLSeconds: gcBarrierTTLSeconds(b.ttl)}
}

func newGCPDClient(cmd *cobra.Command, clientFactory pdClientFactory) (pd.Client, error) {
	caPath, err := cmd.Flags().GetString("cacert")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	certPath, err := cmd.Flags().GetString("cert")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	keyPath, err := cmd.Flags().GetString("key")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	timeout, err := getGCTimeout(cmd)
	if err != nil {
		return nil, err
	}
	return clientFactory(
		cmd.Context(),
		caller.Component(PDControlCallerID),
		getEndpoints(cmd),
		pd.SecurityOption{
			CAPath:   caPath,
			CertPath: certPath,
			KeyPath:  keyPath,
		},
		opt.WithCustomTimeoutOption(timeout),
	)
}

func getGCTimeout(cmd *cobra.Command) (time.Duration, error) {
	timeout, err := cmd.Flags().GetDuration(gcTimeoutFlag)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if timeout <= 0 {
		return 0, errors.New("timeout must be a positive duration")
	}
	return timeout, nil
}

func gcBarrierTTLSeconds(ttl time.Duration) int64 {
	if ttl == gc.TTLNeverExpire {
		return math.MaxInt64
	}
	return int64(ttl / time.Second)
}

func writeJSON(cmd *cobra.Command, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return errors.Annotate(err, "failed to marshal JSON output")
	}
	data = append(data, '\n')
	if _, err := cmd.OutOrStdout().Write(data); err != nil {
		return errors.Annotate(err, "failed to write JSON output")
	}
	return nil
}
