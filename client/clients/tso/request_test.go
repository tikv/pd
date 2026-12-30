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
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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

// contextWithoutDone preserves cancellation state while disabling its select case.
type contextWithoutDone struct{ context.Context }

func (contextWithoutDone) Done() <-chan struct{} { return nil }

func TestTSOProviderCancellationCause(t *testing.T) {
	for _, shutdown := range []string{"close", "retire", "parent cancellation", "parent cause", "caller cancellation", "caller deadline"} {
		for _, completion := range []struct {
			name           string
			err            error
			beforeShutdown bool
		}{
			{name: "provider context"},
			{name: "canceled completion", err: context.Canceled},
			{name: "grpc canceled completion", err: status.Error(codes.Canceled, "request canceled")},
			{name: "canceled before shutdown", err: context.Canceled, beforeShutdown: true},
			{name: "grpc canceled before shutdown", err: status.Error(codes.Canceled, "request canceled"), beforeShutdown: true},
		} {
			t.Run(shutdown+"/"+completion.name, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				cli := NewClient(ctx, opt.NewOption(), sd.NewMockServiceDiscovery(nil, nil), &PDStreamBuilderFactory{})
				t.Cleanup(cli.Close)
				requestCtx := t.Context()
				switch shutdown {
				case "caller cancellation":
					var cancelRequest context.CancelFunc
					requestCtx, cancelRequest = context.WithCancel(requestCtx)
					cancelRequest()
				case "caller deadline":
					var cancelRequest context.CancelFunc
					requestCtx, cancelRequest = context.WithDeadline(requestCtx, time.Time{})
					defer cancelRequest()
				}
				// Isolate provider and done completions even when the caller is canceled.
				req := cli.GetTSORequest(contextWithoutDone{requestCtx})
				if completion.beforeShutdown {
					req.TryDone(completion.err)
				}
				switch shutdown {
				case "close":
					cli.Close()
				case "retire", "caller cancellation", "caller deadline":
					cli.Retire()
				case "parent cancellation":
					cancel(nil)
				case "parent cause":
					cancel(errors.New("caller shutdown"))
				}
				if completion.err != nil && !completion.beforeShutdown {
					req.TryDone(completion.err)
					req.clientCtx = contextWithoutDone{req.clientCtx}
				}
				_, _, err := req.Wait()
				switch {
				case requestCtx.Err() != nil:
					require.ErrorIs(t, err, requestCtx.Err())
				case shutdown == "retire" && !completion.beforeShutdown:
					require.True(t, errs.ErrClientTSOStreamClosed.Equal(err))
				case completion.err != nil:
					require.ErrorIs(t, err, completion.err)
				default:
					require.ErrorIs(t, err, context.Canceled)
				}
			})
		}
	}
}
