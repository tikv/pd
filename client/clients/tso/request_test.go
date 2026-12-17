// Copyright 2024 TiKV Project Authors.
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

package tso

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/errors"

	"github.com/tikv/pd/client/errs"
	"github.com/tikv/pd/client/opt"
	sd "github.com/tikv/pd/client/servicediscovery"
)

func TestTsoRequestWait(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	req := &Request{
		done:       make(chan error, 1),
		physical:   0,
		logical:    0,
		requestCtx: context.TODO(),
		clientCtx:  ctx,
	}
	cancel()
	_, _, err := req.Wait()
	re.ErrorIs(errors.Cause(err), context.Canceled)

	ctx, cancel = context.WithCancel(context.Background())
	req = &Request{
		done:       make(chan error, 1),
		physical:   0,
		logical:    0,
		requestCtx: ctx,
		clientCtx:  context.TODO(),
	}
	cancel()
	_, _, err = req.Wait()
	re.ErrorIs(errors.Cause(err), context.Canceled)
}

func TestTSOProviderCancellationCause(t *testing.T) {
	for _, shutdown := range []string{"close", "retire", "parent cancellation", "parent cause"} {
		t.Run(shutdown, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			cli := NewClient(ctx, opt.NewOption(), sd.NewMockServiceDiscovery(nil, nil), &PDStreamBuilderFactory{})
			t.Cleanup(cli.Close)
			req := cli.GetTSORequest(t.Context())
			switch shutdown {
			case "close":
				cli.Close()
			case "retire":
				cli.Retire()
			case "parent cancellation":
				cancel(nil)
			case "parent cause":
				cancel(errors.New("caller shutdown"))
			}
			_, _, err := req.Wait()
			if shutdown == "retire" {
				require.True(t, errs.ErrClientTSOStreamClosed.Equal(err))
			} else {
				require.ErrorIs(t, err, context.Canceled)
			}
		})
	}
}
