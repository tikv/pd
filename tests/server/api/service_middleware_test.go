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

package api

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/ratelimit"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/tests"
)

func TestAuditV1TruncatedRequest(t *testing.T) {
	re := require.New(t)
	cluster, err := tests.NewTestCluster(t.Context(), 1, func(cfg *config.Config, _ string) {
		cfg.Security.RedactInfoLog = logutil.RedactInfoLogOFF
	})
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())
	leader := cluster.GetLeaderServer()
	u, err := url.Parse(leader.GetAddr())
	re.NoError(err)
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("audit=%t", enabled), func(t *testing.T) {
			re := require.New(t)
			re.NoError(leader.GetServer().SetAuditConfig(config.AuditConfig{EnableAudit: enabled}))
			payload := fmt.Sprintf(`{"enable-audit":"%t"}`, !enabled)
			conn, err := net.Dial("tcp", u.Host)
			re.NoError(err)
			defer conn.Close()
			re.NoError(conn.SetDeadline(time.Now().Add(10 * time.Second)))
			_, err = fmt.Fprintf(conn, "POST /pd/api/v1/service-middleware/config HTTP/1.1\r\nHost: %s\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", u.Host, len(payload)+5, payload)
			re.NoError(err)
			re.NoError(conn.(*net.TCPConn).CloseWrite())
			response, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
			re.NoError(err)
			data, err := io.ReadAll(response.Body)
			re.NoError(err)
			re.NoError(response.Body.Close())
			re.Equal(http.StatusInternalServerError, response.StatusCode, string(data))
			re.Contains(string(data), "unexpected EOF")
			re.Equal(enabled, leader.GetServer().GetAuditConfig().EnableAudit)
			persisted := config.NewServiceMiddlewareConfig()
			found, err := leader.GetServer().GetStorage().LoadServiceMiddlewareConfig(persisted)
			re.NoError(err)
			re.True(found)
			re.Equal(enabled, persisted.EnableAudit)
		})
	}
}

type auditMiddlewareTestSuite struct {
	suite.Suite
	env *tests.SchedulingTestEnvironment
}

func TestAuditMiddlewareTestSuite(t *testing.T) {
	suite.Run(t, new(auditMiddlewareTestSuite))
}

func (suite *auditMiddlewareTestSuite) SetupSuite() {
	suite.env = tests.NewSchedulingTestEnvironment(suite.T(),
		func(conf *config.Config, _ string) {
			conf.Replication.EnablePlacementRules = false
		})
}

func (suite *auditMiddlewareTestSuite) TearDownSuite() {
	suite.env.Cleanup()
}

func (suite *auditMiddlewareTestSuite) TestConfigAuditSwitch() {
	suite.env.RunTest(suite.checkConfigAuditSwitch)
}

func (suite *auditMiddlewareTestSuite) checkConfigAuditSwitch(cluster *tests.TestCluster) {
	re := suite.Require()

	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"

	addr := fmt.Sprintf("%s/service-middleware/config", urlPrefix)
	sc := &config.ServiceMiddlewareConfig{}
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, addr, sc))
	re.True(sc.EnableAudit)

	ms := map[string]any{
		"audit.enable-audit": "false",
	}
	postData, err := json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, addr, postData, testutil.StatusOK(re)))
	sc = &config.ServiceMiddlewareConfig{}
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, addr, sc))
	re.False(sc.EnableAudit)
	ms = map[string]any{
		"enable-audit": "true",
	}
	postData, err = json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, addr, postData, testutil.StatusOK(re)))
	sc = &config.ServiceMiddlewareConfig{}
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, addr, sc))
	re.True(sc.EnableAudit)

	// test empty
	ms = map[string]any{}
	postData, err = json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, addr, postData, testutil.StatusOK(re), testutil.StringContain(re, "The input is empty.")))
	ms = map[string]any{
		"audit": "false",
	}
	postData, err = json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, addr, postData, testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "config item audit not found")))
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/config/persistServiceMiddlewareFail", "return(true)"))
	ms = map[string]any{
		"audit.enable-audit": "false",
	}
	postData, err = json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, addr, postData, testutil.Status(re, http.StatusBadRequest)))
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/config/persistServiceMiddlewareFail"))
	ms = map[string]any{
		"audit.audit": "false",
	}
	postData, err = json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, addr, postData, testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "config item audit not found")))
}

type rateLimitConfigTestSuite struct {
	suite.Suite
	env *tests.SchedulingTestEnvironment
}

func TestRateLimitConfigTestSuite(t *testing.T) {
	suite.Run(t, new(rateLimitConfigTestSuite))
}

func (suite *rateLimitConfigTestSuite) SetupSuite() {
	suite.env = tests.NewSchedulingTestEnvironment(suite.T())
}

func (suite *rateLimitConfigTestSuite) TearDownSuite() {
	suite.env.Cleanup()
}

func (suite *rateLimitConfigTestSuite) TestUpdateRateLimitConfig() {
	suite.env.RunTest(suite.checkUpdateRateLimitConfig)
	suite.env.RunTest(suite.checkUpdateGRPCRateLimitConfig)
	suite.env.RunTest(suite.checkConfigRateLimitSwitch)
	suite.env.RunTest(suite.checkConfigLimiterConfigByOriginAPI)
}

func (suite *rateLimitConfigTestSuite) TestPersistFailRollsBackLimiter() {
	suite.env.RunTest(func(c *tests.TestCluster) { suite.checkPersistFailRollsBack(c, false) })
	suite.env.RunTest(func(c *tests.TestCluster) { suite.checkPersistFailRollsBack(c, true) })
}

// checkPersistFailRollsBack verifies that when persisting the updated
// rate-limit config fails, the handler returns 500 and rolls the live limiter
// back to the stored config instead of leaving it on the new value, for an
// existing label and a new label on the HTTP and gRPC paths.
func (suite *rateLimitConfigTestSuite) checkPersistFailRollsBack(cluster *tests.TestCluster, grpc bool) {
	re := suite.Require()
	leader := cluster.GetLeaderServer()
	const fp = "github.com/tikv/pd/server/config/persistServiceMiddlewareFail"
	url := leader.GetAddr() + "/pd/api/v1/service-middleware/config/rate-limit"
	limiter, name := leader.GetServer().GetServiceRateLimiter(), "Rate limiter"
	label, newLabel := "GetHealthStatus", "GetClusterStatus"
	stored := func() map[string]ratelimit.DimensionConfig {
		return leader.GetServer().GetRateLimitConfig().LimiterConfig
	}
	if grpc {
		url = leader.GetAddr() + "/pd/api/v1/service-middleware/config/grpc-rate-limit"
		limiter, name = leader.GetServer().GetGRPCRateLimiter(), "gRPC limiter"
		label, newLabel = "StoreHeartbeat", "GetRegion"
		stored = func() map[string]ratelimit.DimensionConfig {
			return leader.GetServer().GetGRPCRateLimitConfig().LimiterConfig
		}
	}
	post := func(input map[string]any, checks ...func([]byte, int, http.Header)) {
		if !grpc {
			input["type"] = "label"
		}
		jsonBody, err := json.Marshal(input)
		re.NoError(err)
		re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody, checks...))
	}
	failPersist := func(input map[string]any) {
		re.NoError(failpoint.Enable(fp, "return(true)"))
		post(input, testutil.Status(re, http.StatusInternalServerError),
			testutil.StringContain(re, "fail to persist"))
		re.NoError(failpoint.Disable(fp))
	}

	// Existing label: seed a baseline config and live limiter first.
	post(map[string]any{"label": label, "qps": 50},
		testutil.StatusOK(re), testutil.StringContain(re, name+" is updated."))
	limit, burst := limiter.GetQPSLimiterStatus(label)
	re.InDelta(50, float64(limit), 1e-9)
	re.Equal(50, burst)
	// Clean up even if an assertion aborts the check, and never leave the
	// failpoint enabled.
	defer func() {
		_ = failpoint.Disable(fp)
		post(map[string]any{"label": label, "qps": 0},
			testutil.StatusOK(re), testutil.StringContain(re, name+" is deleted."))
	}()

	// A failed persist must roll the live limiter back to the stored value.
	failPersist(map[string]any{"label": label, "qps": 200})
	limit, burst = limiter.GetQPSLimiterStatus(label)
	re.InDelta(50, float64(limit), 1e-9)
	re.Equal(50, burst)
	re.Equal(50., stored()[label].QPS)

	// A new label: a failed update must leave no limiter and no stored config.
	failPersist(map[string]any{"label": newLabel, "qps": 10, "concurrency": 10})
	limit, burst = limiter.GetQPSLimiterStatus(newLabel)
	re.InDelta(0, float64(limit), 1e-9)
	re.Equal(0, burst)
	concurrencyLimit, _ := limiter.GetConcurrencyLimiterStatus(newLabel)
	re.Equal(uint64(0), concurrencyLimit)
	_, found := stored()[newLabel]
	re.False(found)
}

func (suite *rateLimitConfigTestSuite) checkUpdateRateLimitConfig(cluster *tests.TestCluster) {
	re := suite.Require()

	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"

	url := fmt.Sprintf("%s/service-middleware/config/rate-limit", urlPrefix)

	// test empty type
	input := make(map[string]any)
	input["type"] = 123
	jsonBody, err := json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "The type is empty."))
	re.NoError(err)
	// test invalid type
	input = make(map[string]any)
	input["type"] = "url"
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "The type is invalid."))
	re.NoError(err)

	// test empty label
	input = make(map[string]any)
	input["type"] = "label"
	input["label"] = ""
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "The label is empty."))
	re.NoError(err)
	// test no label matched
	input = make(map[string]any)
	input["type"] = "label"
	input["label"] = "TestLabel"
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "There is no label matched."))
	re.NoError(err)

	// test empty path
	input = make(map[string]any)
	input["type"] = "path"
	input["path"] = ""
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "The path is empty."))
	re.NoError(err)

	// test path but no label matched
	input = make(map[string]any)
	input["type"] = "path"
	input["path"] = "/pd/api/v1/test"
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "There is no label matched."))
	re.NoError(err)

	// no change
	input = make(map[string]any)
	input["type"] = "label"
	input["label"] = "GetHealthStatus"
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringEqual(re, "Rate limiter is not changed."))
	re.NoError(err)

	// change concurrency
	input = make(map[string]any)
	input["type"] = "path"
	input["path"] = "/pd/api/v1/health"
	input["method"] = http.MethodGet
	input["concurrency"] = 100
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringContain(re, "Rate limiter is updated"))
	re.NoError(err)
	input["concurrency"] = 0
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringContain(re, "Rate limiter is deleted"))
	re.NoError(err)

	// change qps
	input = make(map[string]any)
	input["type"] = "path"
	input["path"] = "/pd/api/v1/health"
	input["method"] = http.MethodGet
	input["qps"] = 100
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringContain(re, "Rate limiter is updated."))
	re.NoError(err)

	input = make(map[string]any)
	input["type"] = "path"
	input["path"] = "/pd/api/v1/health"
	input["method"] = http.MethodGet
	input["qps"] = 0.3
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringContain(re, "Rate limiter is updated."))
	re.NoError(err)
	re.Equal(1, leader.GetServer().GetRateLimitConfig().LimiterConfig["GetHealthStatus"].QPSBurst)

	input["qps"] = -1
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringContain(re, "Rate limiter is deleted."))
	re.NoError(err)

	// change both
	input = make(map[string]any)
	input["type"] = "path"
	input["path"] = "/pd/api/v1/debug/pprof/profile"
	input["qps"] = 100
	input["concurrency"] = 100
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringContain(re, "Rate limiter is updated."))
	re.NoError(err)

	limiter := leader.GetServer().GetServiceRateLimiter()
	limiter.Update("SetRateLimitConfig", ratelimit.AddLabelAllowList())

	// Allow list
	input = make(map[string]any)
	input["type"] = "label"
	input["label"] = "SetRateLimitConfig"
	input["qps"] = 100
	input["concurrency"] = 100
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusNotOK(re), testutil.StringEqual(re, "This service is in allow list whose config can not be changed."))
	re.NoError(err)
}

func (suite *rateLimitConfigTestSuite) checkUpdateGRPCRateLimitConfig(cluster *tests.TestCluster) {
	re := suite.Require()

	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	url := fmt.Sprintf("%s/service-middleware/config/grpc-rate-limit", urlPrefix)

	// test empty label
	input := make(map[string]any)
	input["label"] = ""
	jsonBody, err := json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "The label is empty."))
	re.NoError(err)
	// test no label matched
	input = make(map[string]any)
	input["label"] = "TestLabel"
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "There is no label matched."))
	re.NoError(err)

	// no change
	input = make(map[string]any)
	input["label"] = "StoreHeartbeat"
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringEqual(re, "gRPC limiter is not changed."))
	re.NoError(err)

	// change concurrency
	input = make(map[string]any)
	input["label"] = "StoreHeartbeat"
	input["concurrency"] = 100
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringContain(re, "gRPC limiter is updated."))
	re.NoError(err)
	input["concurrency"] = 0
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringContain(re, "gRPC limiter is deleted."))
	re.NoError(err)

	// change qps
	input = make(map[string]any)
	input["label"] = "StoreHeartbeat"
	input["qps"] = 100
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringContain(re, "gRPC limiter is updated."))
	re.NoError(err)

	input = make(map[string]any)
	input["label"] = "StoreHeartbeat"
	input["qps"] = 0.3
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringContain(re, "gRPC limiter is updated."))
	re.NoError(err)
	re.Equal(1, leader.GetServer().GetGRPCRateLimitConfig().LimiterConfig["StoreHeartbeat"].QPSBurst)

	input["qps"] = -1
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re), testutil.StringContain(re, "gRPC limiter is deleted."))
	re.NoError(err)

	// change both
	input = make(map[string]any)
	input["label"] = "GetStore"
	input["qps"] = 100
	input["concurrency"] = 100
	jsonBody, err = json.Marshal(input)
	re.NoError(err)
	err = testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
		testutil.StatusOK(re),
	)
	re.NoError(err)

	// Replacing a QPS limit with a concurrency limit in one update must keep
	// the concurrency limit in the persisted config (tikv/pd#11931).
	post := func(input map[string]any, expect string) {
		jsonBody, err := json.Marshal(input)
		re.NoError(err)
		re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, jsonBody,
			testutil.StatusOK(re), testutil.StringContain(re, expect)))
	}
	post(map[string]any{"label": "GetRegion", "qps": 10}, "gRPC limiter is updated.")
	post(map[string]any{"label": "GetRegion", "qps": 0, "concurrency": 1}, "gRPC limiter is updated.")
	persisted := config.NewServiceMiddlewareConfig()
	found, err := leader.GetServer().GetStorage().LoadServiceMiddlewareConfig(persisted)
	re.NoError(err)
	re.True(found)
	re.Equal(uint64(1), persisted.GRPCRateLimitConfig.LimiterConfig["GetRegion"].ConcurrencyLimit)
	// Delete the entry so no state leaks into later checks.
	post(map[string]any{"label": "GetRegion", "concurrency": 0}, "gRPC limiter is deleted.")
}

func (suite *rateLimitConfigTestSuite) checkConfigRateLimitSwitch(cluster *tests.TestCluster) {
	re := suite.Require()
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"

	url := fmt.Sprintf("%s/service-middleware/config", urlPrefix)
	sc := &config.ServiceMiddlewareConfig{}

	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, sc))
	re.True(sc.RateLimitConfig.EnableRateLimit)
	re.True(sc.GRPCRateLimitConfig.EnableRateLimit)

	ms := map[string]any{
		"enable-rate-limit":      "false",
		"enable-grpc-rate-limit": "false",
	}
	postData, err := json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, postData, testutil.StatusOK(re)))
	sc = &config.ServiceMiddlewareConfig{}
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, sc))
	re.False(sc.RateLimitConfig.EnableRateLimit)
	re.False(sc.GRPCRateLimitConfig.EnableRateLimit)
	ms = map[string]any{
		"enable-rate-limit":      "true",
		"enable-grpc-rate-limit": "true",
	}
	postData, err = json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, postData, testutil.StatusOK(re)))
	sc = &config.ServiceMiddlewareConfig{}
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, sc))
	re.True(sc.RateLimitConfig.EnableRateLimit)
	re.True(sc.GRPCRateLimitConfig.EnableRateLimit)

	// test empty
	ms = map[string]any{}
	postData, err = json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, postData, testutil.StatusOK(re), testutil.StringContain(re, "The input is empty.")))
	ms = map[string]any{
		"rate-limit": "false",
	}
	postData, err = json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, postData, testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "config item rate-limit not found")))
	re.NoError(failpoint.Enable("github.com/tikv/pd/server/config/persistServiceMiddlewareFail", "return(true)"))
	ms = map[string]any{
		"rate-limit.enable-rate-limit":           "false",
		"grpc-rate-limit.enable-grpc-rate-limit": "false",
	}
	postData, err = json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, postData, testutil.Status(re, http.StatusBadRequest)))
	re.NoError(failpoint.Disable("github.com/tikv/pd/server/config/persistServiceMiddlewareFail"))
	ms = map[string]any{
		"rate-limit.rate-limit": "false",
	}
	postData, err = json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, postData, testutil.Status(re, http.StatusBadRequest), testutil.StringEqual(re, "config item rate-limit not found")))
}

func (suite *rateLimitConfigTestSuite) checkConfigLimiterConfigByOriginAPI(cluster *tests.TestCluster) {
	re := suite.Require()

	// this test case is used to test updating `limiter-config` by origin API simply
	leader := cluster.GetLeaderServer()
	urlPrefix := leader.GetAddr() + "/pd/api/v1"
	url := fmt.Sprintf("%s/service-middleware/config", urlPrefix)
	dimensionConfig := ratelimit.DimensionConfig{QPS: 1}
	limiterConfig := map[string]any{
		"CreateOperator": dimensionConfig,
	}
	ms := map[string]any{
		"limiter-config": limiterConfig,
	}
	postData, err := json.Marshal(ms)
	re.NoError(err)
	re.NoError(testutil.CheckPostJSON(tests.TestDialClient, url, postData, testutil.StatusOK(re)))
	sc := &config.ServiceMiddlewareConfig{}
	re.NoError(testutil.ReadGetJSON(re, tests.TestDialClient, url, sc))
	re.Equal(1., sc.RateLimitConfig.LimiterConfig["CreateOperator"].QPS)
}

func (suite *rateLimitConfigTestSuite) TestConcurrentRateLimitPersistence() {
	suite.env.RunTest(suite.checkConcurrentRateLimitPersistence)
}

func (suite *rateLimitConfigTestSuite) checkConcurrentRateLimitPersistence(cluster *tests.TestCluster) {
	re := suite.Require()
	svr := cluster.GetLeaderServer().GetServer()
	url := cluster.GetLeaderServer().GetAddr() + "/pd/api/v1/service-middleware/config/grpc-rate-limit"
	labels := []string{"GetMembers", "Tso", "Bootstrap", "IsBootstrapped", "AllocID", "GetStore", "PutStore", "GetAllStores", "StoreHeartbeat", "RegionHeartbeat"}
	post := func(qps int) {
		var wg sync.WaitGroup
		for _, label := range labels {
			wg.Go(func() {
				resp, err := tests.TestDialClient.Post(url, "application/json",
					bytes.NewReader(fmt.Appendf(nil, `{"label":%q,"qps":%d}`, label, qps)))
				if suite.NoError(err) {
					suite.Equal(http.StatusOK, resp.StatusCode)
					suite.NoError(resp.Body.Close())
				}
			})
		}
		wg.Wait()
	}
	post(100)
	cfg := config.NewServiceMiddlewareConfig()
	_, err := svr.GetStorage().LoadServiceMiddlewareConfig(cfg)
	re.NoError(err)
	for _, label := range labels {
		re.Equal(100., cfg.GRPCRateLimitConfig.LimiterConfig[label].QPS, label)
	}
	post(0)
}
