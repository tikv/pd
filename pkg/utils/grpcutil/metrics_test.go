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

package grpcutil

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/pdpb"
)

func TestRequestCounterCallerNotUTF8(t *testing.T) {
	re := require.New(t)
	counter := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "requests"},
		[]string{"method", "caller_id", "caller_component", "event"})
	// A request that fails is always counted.
	header := &pdpb.RequestHeader{CallerId: "a\xff", CallerComponent: "\xfe"}
	RequestCounter("GetRegion", header, &pdpb.Error{Message: "failed"}, counter)
	RequestCounter("GetRegion", &pdpb.RequestHeader{}, &pdpb.Error{Message: "failed"}, counter)
	re.Equal(1.0, promtestutil.ToFloat64(counter.WithLabelValues("GetRegion", "a\uFFFD", "\uFFFD", "failed")))
	re.Equal(1.0, promtestutil.ToFloat64(counter.WithLabelValues("GetRegion", "unknown", "unknown", "failed")))
}
