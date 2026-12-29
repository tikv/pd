// Copyright 2022 TiKV Project Authors.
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
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/utils/jsonutil"
	"github.com/tikv/pd/pkg/utils/logutil"
)

func TestControllerConfig(t *testing.T) {
	re := require.New(t)
	cfgData := `
[controller]
ltb-max-wait-duration = "60s"
ltb-token-rpc-max-delay = "500ms"
degraded-mode-wait-duration = "2s"
[controller.request-unit]
read-base-cost = 1.0
read-cost-per-byte = 2.0
write-base-cost = 3.0
write-cost-per-byte = 4.0 
read-cpu-ms-cost =  5.0
`
	cfg := NewConfig()
	meta, err := toml.Decode(cfgData, &cfg)
	re.NoError(err)
	err = cfg.Adjust(&meta)
	re.NoError(err)

	re.Equal(2*time.Second, cfg.Controller.DegradedModeWaitDuration.Duration)
	re.Equal(60*time.Second, cfg.Controller.LTBMaxWaitDuration.Duration)
	re.Equal(500*time.Millisecond, cfg.Controller.LTBTokenRPCMaxDelay.Duration)
	re.LessOrEqual(math.Abs(cfg.Controller.RequestUnit.CPUMsCost-5), 1e-7)
	re.LessOrEqual(math.Abs(cfg.Controller.RequestUnit.WriteCostPerByte-4), 1e-7)
	re.LessOrEqual(math.Abs(cfg.Controller.RequestUnit.WriteBaseCost-3), 1e-7)
	re.LessOrEqual(math.Abs(cfg.Controller.RequestUnit.ReadCostPerByte-2), 1e-7)
	re.LessOrEqual(math.Abs(cfg.Controller.RequestUnit.ReadBaseCost-1), 1e-7)
	re.False(cfg.Controller.EnableTokenAllocationMetrics)
}

func TestEnableTokenAllocationMetricsConfigDecoding(t *testing.T) {
	re := require.New(t)

	// Default is false when omitted in TOML or JSON.
	cfg := NewConfig()
	meta, err := toml.Decode("[controller]\n", cfg)
	re.NoError(err)
	re.NoError(cfg.Adjust(&meta))
	re.False(cfg.Controller.EnableTokenAllocationMetrics)

	// TOML accepts native booleans.
	cfg = NewConfig()
	meta, err = toml.Decode("[controller]\nenable-token-allocation-metrics = true\n", cfg)
	re.NoError(err)
	re.NoError(cfg.Adjust(&meta))
	re.True(cfg.Controller.EnableTokenAllocationMetrics)

	// JSON uses ",string" matching pd-ctl and enable-controller-trace-log.
	var decoded ControllerConfig
	re.NoError(json.Unmarshal([]byte(`{}`), &decoded))
	re.False(decoded.EnableTokenAllocationMetrics)

	updated, found, err := jsonutil.AddKeyValue(&decoded, "enable-token-allocation-metrics", "true")
	re.NoError(err)
	re.True(updated)
	re.True(found)
	re.True(decoded.EnableTokenAllocationMetrics)

	updated, found, err = jsonutil.AddKeyValue(&decoded, "enable-token-allocation-metrics", "false")
	re.NoError(err)
	re.True(updated)
	re.True(found)
	re.False(decoded.EnableTokenAllocationMetrics)

	// Bare JSON booleans and invalid strings are rejected.
	_, _, err = jsonutil.AddKeyValue(&decoded, "enable-token-allocation-metrics", true)
	re.Error(err)
	_, _, err = jsonutil.AddKeyValue(&decoded, "enable-token-allocation-metrics", "yes")
	re.Error(err)
	re.False(decoded.EnableTokenAllocationMetrics)
	re.False(isTokenAllocationMetricsEnabled(nil))
}

func TestRedactInfoLogDefault(t *testing.T) {
	re := require.New(t)
	for _, tc := range []struct {
		data     string
		expected logutil.RedactInfoLogType
	}{
		{"", logutil.RedactInfoLogON},
		{"[security]\nredact-info-log = false", logutil.RedactInfoLogOFF},
	} {
		cfg := NewConfig()
		meta, err := toml.Decode(tc.data, cfg)
		re.NoError(err)
		re.NoError(cfg.Adjust(&meta))
		re.Equal(tc.expected, cfg.Security.RedactInfoLog, tc.data)
	}
}
