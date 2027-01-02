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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync"

	"github.com/unrolled/render"

	"github.com/pingcap/errors"

	"github.com/tikv/pd/pkg/ratelimit"
	"github.com/tikv/pd/pkg/utils/apiutil"
	"github.com/tikv/pd/pkg/utils/jsonutil"
	"github.com/tikv/pd/pkg/utils/reflectutil"
	"github.com/tikv/pd/server"
	"github.com/tikv/pd/server/config"
)

type serviceMiddlewareHandler struct {
	// mu serializes config updates: each one reads, modifies and saves the whole config.
	mu  sync.Mutex
	svr *server.Server
	rd  *render.Render
}

func newServiceMiddlewareHandler(svr *server.Server, rd *render.Render) *serviceMiddlewareHandler {
	return &serviceMiddlewareHandler{
		svr: svr,
		rd:  rd,
	}
}

// GetServiceMiddlewareConfig gets the service middleware config.
//
//	@Tags		service_middleware
//	@Summary	Get Service Middleware config.
//	@Produce	json
//	@Success	200	{object}	config.Config
//	@Router		/service-middleware/config [get]
func (h *serviceMiddlewareHandler) GetServiceMiddlewareConfig(w http.ResponseWriter, _ *http.Request) {
	h.rd.JSON(w, http.StatusOK, h.svr.GetServiceMiddlewareConfig())
}

// SetServiceMiddlewareConfig sets the service middleware config.
//
//	@Tags		service_middleware
//	@Summary	Update some service-middleware's config items.
//	@Accept		json
//	@Param		body	body	object	false	"json params"
//	@Produce	json
//	@Success	200	{string}	string	"The config is updated."
//	@Failure	400	{string}	string	"The input is invalid."
//	@Failure	500	{string}	string	"PD server failed to proceed the request."
//	@Router		/service-middleware/config [post]
func (h *serviceMiddlewareHandler) SetServiceMiddlewareConfig(w http.ResponseWriter, r *http.Request) {
	data, err := io.ReadAll(r.Body)
	r.Body.Close()
	if err != nil {
		h.rd.Text(w, http.StatusInternalServerError, err.Error())
		return
	}

	conf := make(map[string]any)
	if err := json.Unmarshal(data, &conf); err != nil {
		h.rd.Text(w, http.StatusBadRequest, err.Error())
		return
	}

	if len(conf) == 0 {
		h.rd.Text(w, http.StatusOK, "The input is empty.")
	}

	status, msg := h.applyConfigUpdates(conf)
	h.rd.Text(w, status, msg)
}

// applyConfigUpdates applies conf under h.mu and returns the response status
// and message; the caller writes the response after the lock is released so a
// stalled reader cannot block other updates.
func (h *serviceMiddlewareHandler) applyConfigUpdates(conf map[string]any) (int, string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	cfg := h.svr.GetServiceMiddlewareConfig()
	for k, v := range conf {
		if s := strings.Split(k, "."); len(s) > 1 {
			if err := h.updateServiceMiddlewareConfig(cfg, k, v); err != nil {
				return http.StatusBadRequest, err.Error()
			}
			continue
		}
		key := reflectutil.FindJSONFullTagByChildTag(reflect.TypeFor[config.ServiceMiddlewareConfig](), k)
		if key == "" {
			return http.StatusBadRequest, fmt.Sprintf("config item %s not found", k)
		}
		if err := h.updateServiceMiddlewareConfig(cfg, key, v); err != nil {
			return http.StatusBadRequest, err.Error()
		}
	}
	return http.StatusOK, "The service-middleware config is updated."
}

func (h *serviceMiddlewareHandler) updateServiceMiddlewareConfig(cfg *config.ServiceMiddlewareConfig, key string, value any) error {
	kp := strings.Split(key, ".")
	switch kp[0] {
	case "audit":
		return h.updateAudit(cfg, kp[len(kp)-1], value)
	case "rate-limit":
		return h.svr.UpdateRateLimit(&cfg.RateLimitConfig, kp[len(kp)-1], value)
	case "grpc-rate-limit":
		return h.svr.UpdateGRPCRateLimit(&cfg.GRPCRateLimitConfig, kp[len(kp)-1], value)
	}
	return errors.Errorf("config prefix %s not found", kp[0])
}

func (h *serviceMiddlewareHandler) updateAudit(config *config.ServiceMiddlewareConfig, key string, value any) error {
	updated, found, err := jsonutil.AddKeyValue(&config.AuditConfig, key, value)
	if err != nil {
		return err
	}

	if !found {
		return errors.Errorf("config item %s not found", key)
	}

	if updated {
		err = h.svr.SetAuditConfig(config.AuditConfig)
	}
	return err
}

// SetRateLimitConfig updates the rate limit config.
//
//	@Tags		service_middleware
//	@Summary	update ratelimit config
//	@Param		body	body	object	string	"json params"
//	@Produce	json
//	@Success	200	{string}	string
//	@Failure	400	{string}	string	"The input is invalid."
//	@Failure	500	{string}	string	"config item not found"
//	@Router		/service-middleware/config/rate-limit [post]
func (h *serviceMiddlewareHandler) SetRateLimitConfig(w http.ResponseWriter, r *http.Request) {
	var input map[string]any
	if err := apiutil.ReadJSONRespondError(h.rd, w, r.Body, &input); err != nil {
		return
	}
	typeStr, ok := input["type"].(string)
	if !ok {
		h.rd.Text(w, http.StatusBadRequest, "The type is empty.")
		return
	}
	var serviceLabel string
	switch typeStr {
	case "label":
		serviceLabel, ok = input["label"].(string)
		if !ok || len(serviceLabel) == 0 {
			h.rd.Text(w, http.StatusBadRequest, "The label is empty.")
			return
		}
		if len(h.svr.GetServiceLabels(serviceLabel)) == 0 {
			h.rd.Text(w, http.StatusBadRequest, "There is no label matched.")
			return
		}
	case "path":
		method, _ := input["method"].(string)
		path, ok := input["path"].(string)
		if !ok || len(path) == 0 {
			h.rd.Text(w, http.StatusBadRequest, "The path is empty.")
			return
		}
		serviceLabel = h.svr.GetAPIAccessServiceLabel(apiutil.NewAccessPath(path, method))
		if len(serviceLabel) == 0 {
			h.rd.Text(w, http.StatusBadRequest, "There is no label matched.")
			return
		}
	default:
		h.rd.Text(w, http.StatusBadRequest, "The type is invalid.")
		return
	}
	if h.svr.IsInRateLimitAllowList(serviceLabel) {
		h.rd.Text(w, http.StatusBadRequest, "This service is in allow list whose config can not be changed.")
		return
	}
	status, msg := h.setRateLimiter(input, serviceLabel, false)
	h.rd.Text(w, status, msg)
}

// SetGRPCRateLimitConfig updates the gRPC rate limit config.
//
//	@Tags		service_middleware
//	@Summary	update gRPC ratelimit config
//	@Param		body	body	object	string	"json params"
//	@Produce	json
//	@Success	200	{string}	string
//	@Failure	400	{string}	string	"The input is invalid."
//	@Failure	500	{string}	string	"config item not found"
//	@Router		/service-middleware/config/grpc-rate-limit [post]
func (h *serviceMiddlewareHandler) SetGRPCRateLimitConfig(w http.ResponseWriter, r *http.Request) {
	var input map[string]any
	if err := apiutil.ReadJSONRespondError(h.rd, w, r.Body, &input); err != nil {
		return
	}

	serviceLabel, ok := input["label"].(string)
	if !ok || len(serviceLabel) == 0 {
		h.rd.Text(w, http.StatusBadRequest, "The label is empty.")
		return
	}
	if !h.svr.IsGRPCServiceLabelExist(serviceLabel) {
		h.rd.Text(w, http.StatusBadRequest, "There is no label matched.")
		return
	}

	status, msg := h.setRateLimiter(input, serviceLabel, true)
	h.rd.Text(w, status, msg)
}

// setRateLimiter updates the limiter under h.mu and returns the response
// status and message; the caller writes the response after the lock is
// released so a stalled reader cannot block other updates.
func (h *serviceMiddlewareHandler) setRateLimiter(input map[string]any, label string, grpc bool) (int, string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var old ratelimit.DimensionConfig
	limiter := h.svr.GetServiceRateLimiter()
	persist := h.svr.UpdateRateLimitConfig
	key, name := "limiter-config", "Rate limiter"
	remove := func() error {
		cfg := h.svr.GetServiceMiddlewareConfig()
		delete(cfg.RateLimitConfig.LimiterConfig, label)
		return h.svr.SetRateLimitConfig(cfg.RateLimitConfig)
	}
	if grpc {
		old = h.svr.GetGRPCRateLimitConfig().Clone().LimiterConfig[label]
		limiter, persist = h.svr.GetGRPCRateLimiter(), h.svr.UpdateGRPCRateLimitConfig
		key, name = "grpc-limiter-config", "gRPC limiter"
		remove = func() error {
			cfg := h.svr.GetServiceMiddlewareConfig()
			delete(cfg.GRPCRateLimitConfig.LimiterConfig, label)
			return h.svr.SetGRPCRateLimitConfig(cfg.GRPCRateLimitConfig)
		}
	} else {
		old = h.svr.GetRateLimitConfig().Clone().LimiterConfig[label]
	}
	cfg := old
	if !updateLimiterConfig(&cfg, input) {
		return http.StatusOK, name + " is not changed."
	}
	oldQPS, oldBurst := limiter.GetQPSLimiterStatus(label)
	oldConcurrency, _ := limiter.GetConcurrencyLimiterStatus(label)
	if limiter.Update(label, ratelimit.UpdateDimensionConfig(&cfg))&ratelimit.LimiterDeleted != 0 {
		if err := remove(); err != nil {
			limiter.Update(label, ratelimit.UpdateDimensionConfig(&old))
			return http.StatusInternalServerError, err.Error()
		}
		return http.StatusOK, name + " is deleted."
	}
	if err := persist(key, label, cfg); err != nil {
		// A QPS-to-concurrency switch used to take the delete path and restore old on error.
		qps, burst := limiter.GetQPSLimiterStatus(label)
		concurrency, _ := limiter.GetConcurrencyLimiterStatus(label)
		if (oldQPS != 0 || oldBurst != 0) && oldConcurrency == 0 && concurrency > 0 && qps == 0 && burst == 0 {
			limiter.Update(label, ratelimit.UpdateDimensionConfig(&old))
		}
		return http.StatusInternalServerError, err.Error()
	}
	return http.StatusOK, name + " is updated."
}

func updateLimiterConfig(cfg *ratelimit.DimensionConfig, input map[string]any) bool {
	// update concurrency limiter
	concurrencyFloat, okc := input["concurrency"].(float64)
	if okc {
		cfg.ConcurrencyLimit = uint64(concurrencyFloat)
	}
	// update qps rate limiter
	qps, okq := input["qps"].(float64)
	if okq {
		burst := 0
		if int(qps) > 1 {
			burst = int(qps)
		} else if qps > 0 {
			burst = 1
		}
		cfg.QPS = qps
		cfg.QPSBurst = burst
	}
	return okc || okq
}
