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

package tso

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/opt"
	sd "github.com/tikv/pd/client/servicediscovery"
)

type failingTSODialDiscovery struct {
	sd.ServiceDiscovery
	err      error
	attempts int
}

func (d *failingTSODialDiscovery) GetOrCreateGRPCConn(string) (*grpc.ClientConn, error) {
	d.attempts++
	return nil, d.err
}

func TestTryConnectToTSODialFailure(t *testing.T) {
	dialErr := errors.New("leader dial failed")
	for _, tc := range []struct {
		name         string
		cancelRetry  bool
		wantErr      error
		wantAttempts int
	}{
		{name: "exhausted without fallback", wantErr: dialErr, wantAttempts: constants.MaxRetryTimes},
		{name: "canceled between attempts", cancelRetry: true, wantErr: context.Canceled, wantAttempts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				discovery := &failingTSODialDiscovery{
					ServiceDiscovery: sd.NewMockServiceDiscovery(nil, nil),
					err:              dialErr,
				}
				client := NewClient(ctx, opt.NewOption(), discovery, nil)
				defer client.cancel()
				client.leaderURL.Store(mockStreamURL)

				result := make(chan error, 1)
				go func() {
					result <- client.tryConnectToTSO(ctx)
				}()
				if tc.cancelRetry {
					// Wait for the first failed attempt to reach the retry wait.
					synctest.Wait()
					cancel()
				}
				require.ErrorIs(t, <-result, tc.wantErr)
				require.Equal(t, tc.wantAttempts, discovery.attempts)
			})
		})
	}
}
