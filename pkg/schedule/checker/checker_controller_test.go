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

package checker

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/mock/mockcluster"
	"github.com/tikv/pd/pkg/mock/mockconfig"
	"github.com/tikv/pd/pkg/schedule/hbstream"
	"github.com/tikv/pd/pkg/schedule/operator"
)

func TestRejectedOperatorKeepsPendingRegion(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	tc := mockcluster.NewCluster(ctx, mockconfig.NewTestOptions())
	for id := uint64(1); id <= 4; id++ {
		tc.AddRegionStore(id, 10)
	}
	stream := hbstream.NewTestHeartbeatStreams(ctx, tc, false)
	oc := operator.NewController(ctx, tc.GetBasicCluster(), tc.GetSharedConfig(), stream)
	c := NewController(ctx, tc, tc.GetCheckerConfig(), oc)

	// The Region has an extra peer, and its epoch moves on after the scan.
	stale := tc.AddLeaderRegion(10, 1, 2, 3, 4)
	c.AddPendingProcessedRegions(false, 10)
	tc.PutRegion(stale.Clone(core.WithIncConfVer()))

	c.tryAddOperators(stale)
	re.Nil(oc.GetOperator(10))
	re.Contains(c.GetPendingProcessedRegions(), uint64(10))

	c.checkPendingProcessedRegions()
	re.NotNil(oc.GetOperator(10))
	re.NotContains(c.GetPendingProcessedRegions(), uint64(10))
}
