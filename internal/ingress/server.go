package ingress

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"

	"llm-continuity-gateway/internal/config"
	"llm-continuity-gateway/internal/observability"
	"llm-continuity-gateway/internal/orchestrator"
	"llm-continuity-gateway/internal/scheduler"
	"llm-continuity-gateway/internal/store"
)

// Server 封装全部数据面（支持多对多分组与任意多模态能力路径）与管理面 HTTP 路由处理器。
type Server struct {
	cfgMgr    *config.Manager
	orch      *orchestrator.Orchestrator
	scheduler *scheduler.Scheduler
	store     store.Store
	metrics   *observability.Metrics
	logger    *slog.Logger
	startedAt time.Time
	mux       *http.ServeMux
}

// NewServer 构建 HTTP 路由与鉴权中间件。
func NewServer(
	cfgMgr *config.Manager,
	orch *orchestrator.Orchestrator,
	sched *scheduler.Scheduler,
	st store.Store,
	metrics *observability.Metrics,
	logger *slog.Logger,
) *Server {
	s := &Server{
		cfgMgr:    cfgMgr,
		orch:      orch,
		scheduler: sched,
		store:     st,
		metrics:   metrics,
		logger:    logger,
		startedAt: time.Now(),
		mux:       http.NewServeMux(),
	}
	s.registerRoutes()
	return s
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("/healthz", s.handleHealthz)
	s.mux.HandleFunc("/metrics", s.handleMetrics)
	s.mux.HandleFunc("/admin/v1/status", s.handleAdminStatus)
	s.mux.HandleFunc("/admin/v1/reload", s.handleAdminReload)
	s.mux.HandleFunc("/admin/v1/providers/", s.handleAdminProviderAction)
	// 所有数据面路径（默认出口 /v1/...、命名多出口 /groups/{group}/... 以及任意自定义多模态/决策路径）统一经由分组路由器处理。
	s.mux.HandleFunc("/", s.handleDataPlane)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) handleDataPlane(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/admin/") {
		writeAPIError(w, http.StatusNotFound, "not_found", "未找到对应管理端点")
		return
	}

	isAnthropicPath := strings.HasSuffix(r.URL.Path, "/v1/messages")
	keyCfg, authed := s.authenticateDataPlane(r)
	if !authed {
		writeDataPlaneError(w, isAnthropicPath, http.StatusUnauthorized, "authentication_error", "无效或缺失的 API Key")
		return
	}

	cfg := s.cfgMgr.Get()
	groupID, subPath, explicitGroup := splitGroupPath(r.URL.Path)
	if explicitGroup && groupID == "" {
		writeDataPlaneError(w, isAnthropicPath, http.StatusNotFound, "group_not_found", "请求路径缺少有效的路由分组 ID")
		return
	}
	if !explicitGroup {
		if hdrGroup := strings.TrimSpace(r.Header.Get("X-Continuity-Group")); hdrGroup != "" {
			groupID = hdrGroup
			explicitGroup = true
		} else if keyCfg != nil && keyCfg.DefaultGroup != "" {
			groupID = keyCfg.DefaultGroup
		}
	}

	group, ok := cfg.ResolveGroup(groupID)
	if !ok || group == nil {
		writeDataPlaneError(w, isAnthropicPath, http.StatusNotFound, "group_not_found", "未找到指定的路由分组: "+groupID)
		return
	}
	isAnthropic := isAnthropicPath || subPath == "/v1/messages" || group.Adapter == "messages"

	// 检查当前 API Key 是否有权限访问目标出口分组。
	if keyCfg != nil && !keyCfg.AllowsGroup(group.ID) {
		writeDataPlaneError(w, isAnthropic, http.StatusForbidden, "permission_error", "当前 API Key 无权访问分组: "+group.ID)
		return
	}

	// 分组专属 /v1/models 目录查询
	if subPath == "/v1/models" {
		if r.Method != http.MethodGet {
			writeDataPlaneError(w, isAnthropic, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 GET 请求")
			return
		}
		s.serveGroupModels(w, group)
		return
	}

	// 对已知标准 LLM 端点仍保留方法约束校验；其他任意多模态/决策端点允许任意 HTTP Method（POST/GET/PUT/PATCH/DELETE）。
	switch subPath {
	case "/v1/responses", "/v1/responses/compact", "/v1/chat/completions", "/v1/messages":
		if r.Method != http.MethodPost {
			writeDataPlaneError(w, isAnthropic, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 POST 请求")
			return
		}
	}

	requireBody := r.Method == http.MethodPost && (subPath == "/v1/responses" || subPath == "/v1/responses/compact" || subPath == "/v1/messages" || subPath == "/v1/chat/completions")
	body, ok := s.readBodyWithLimit(w, r, requireBody, isAnthropic)
	if !ok {
		return
	}

	s.orch.HandleRequest(w, r, group, subPath, body)
}

// splitGroupPath 解析 /groups/{group_id}/{subPath...} 前缀；无前缀时返回 ("", rawPath, false)。
func splitGroupPath(rawPath string) (groupID, subPath string, hasGroup bool) {
	const prefix = "/groups/"
	if !strings.HasPrefix(rawPath, prefix) {
		return "", rawPath, false
	}
	rest := strings.TrimPrefix(rawPath, prefix)
	slash := strings.IndexByte(rest, '/')
	if slash < 0 {
		return strings.TrimSpace(rest), "/", true
	}
	groupID = strings.TrimSpace(rest[:slash])
	subPath = rest[slash:]
	if subPath == "" {
		subPath = "/"
	}
	return groupID, subPath, true
}

func (s *Server) serveGroupModels(w http.ResponseWriter, group *config.ResolvedGroup) {
	modelSet := make(map[string]struct{})
	for _, m := range group.Members {
		if m == nil || !m.Enabled || m.Provider == nil {
			continue
		}
		for _, model := range m.Provider.Models {
			model = strings.TrimSpace(model)
			if model == "" || model == "*" {
				continue
			}
			modelSet[model] = struct{}{}
		}
	}

	models := make([]string, 0, len(modelSet))
	for m := range modelSet {
		models = append(models, m)
	}
	sort.Strings(models)

	nowUnix := time.Now().Unix()
	data := make([]map[string]any, 0, len(models))
	for _, m := range models {
		data = append(data, map[string]any{
			"id":       m,
			"object":   "model",
			"created":  nowUnix,
			"owned_by": "llm-continuity-gateway",
			"group":    group.ID,
		})
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"group":  group.ID,
		"data":   data,
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 GET 或 HEAD 请求")
		return
	}
	cfg := s.cfgMgr.Get()
	enabledProviders := 0
	for i := range cfg.Providers {
		if cfg.Providers[i].IsEnabled() {
			enabledProviders++
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":            "ok",
		"uptime_seconds":    int64(time.Since(s.startedAt).Seconds()),
		"enabled_providers": enabledProviders,
		"groups":            len(cfg.AllGroups()),
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 GET 请求")
		return
	}
	cfg := s.cfgMgr.Get()
	if cfg.Auth.MetricsRequireAuth && !s.authenticateAdmin(r) {
		writeAPIError(w, http.StatusUnauthorized, "authentication_error", "无效或缺失的 Admin API Key")
		return
	}
	s.metrics.ServeHTTP(w, r)
}

func (s *Server) handleAdminStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 GET 请求")
		return
	}
	if !s.authenticateAdmin(r) {
		writeAPIError(w, http.StatusUnauthorized, "authentication_error", "无效或缺失的 Admin API Key")
		return
	}
	cfg := s.cfgMgr.Get()
	var storeStats store.Stats
	if s.store != nil {
		storeStats = s.store.Stats()
	}

	allGroups := cfg.AllGroups()
	groupSummaries := make([]map[string]any, 0, len(allGroups))
	for _, g := range allGroups {
		members := make([]map[string]any, 0, len(g.Members))
		for _, m := range g.Members {
			members = append(members, map[string]any{
				"provider": m.PhysicalProvider.ID,
				"enabled":  m.Enabled,
				"tier":     m.Tier,
				"weight":   m.Weight,
			})
		}
		groupSummaries = append(groupSummaries, map[string]any{
			"id":       g.ID,
			"default":  g.Default,
			"adapter":  g.Adapter,
			"strategy": g.Routing.Strategy,
			"members":  members,
		})
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"uptime_seconds": int64(time.Since(s.startedAt).Seconds()),
		"routing": map[string]any{
			"strategy":             cfg.Routing.Strategy,
			"total_attempt_budget": cfg.Routing.TotalAttemptBudget.Std().String(),
		},
		"store":     storeStats,
		"groups":    groupSummaries,
		"providers": s.scheduler.Status(),
	})
}

func (s *Server) handleAdminReload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 POST 请求")
		return
	}
	if !s.authenticateAdmin(r) {
		writeAPIError(w, http.StatusUnauthorized, "authentication_error", "无效或缺失的 Admin API Key")
		return
	}
	next, err := s.cfgMgr.Reload()
	if err != nil {
		if s.logger != nil {
			s.logger.Error("热重载配置失败", slog.String("error", err.Error()))
		}
		writeAPIError(w, http.StatusBadRequest, "reload_failed", err.Error())
		return
	}
	if s.logger != nil {
		s.logger.Info("已通过管理接口完成配置热重载",
			slog.Int("providers", len(next.Providers)),
			slog.Int("groups", len(next.AllGroups())),
		)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":    "reloaded",
		"providers": len(next.Providers),
		"groups":    len(next.AllGroups()),
	})
}

func (s *Server) handleAdminProviderAction(w http.ResponseWriter, r *http.Request) {
	if !s.authenticateAdmin(r) {
		writeAPIError(w, http.StatusUnauthorized, "authentication_error", "无效或缺失的 Admin API Key")
		return
	}
	trimmed := strings.TrimPrefix(r.URL.Path, "/admin/v1/providers/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] != "reset" {
		writeAPIError(w, http.StatusNotFound, "not_found", "未找到对应管理端点")
		return
	}
	if r.Method != http.MethodPost {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 POST 请求")
		return
	}
	providerID := parts[0]
	if !s.scheduler.ResetProvider(providerID) {
		writeAPIError(w, http.StatusNotFound, "provider_not_found", "未找到指定的 provider: "+providerID)
		return
	}
	if s.logger != nil {
		s.logger.Info("已手动重置提供商熔断器与动态能力上限", slog.String("provider_id", providerID))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":      "reset",
		"provider_id": providerID,
	})
}

func (s *Server) readBodyWithLimit(w http.ResponseWriter, r *http.Request, requireNonEmpty bool, isAnthropic bool) ([]byte, bool) {
	if r.Body == nil {
		if requireNonEmpty {
			writeDataPlaneError(w, isAnthropic, http.StatusBadRequest, "invalid_request_error", "请求体不能为空")
			return nil, false
		}
		return nil, true
	}
	limit := s.cfgMgr.Get().Server.MaxRequestBodyBytes
	if limit <= 0 {
		limit = 32 << 20
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeDataPlaneError(w, isAnthropic, http.StatusRequestEntityTooLarge, "request_too_large", "请求体超出最大大小限制")
			return nil, false
		}
		writeDataPlaneError(w, isAnthropic, http.StatusBadRequest, "invalid_request_error", "读取请求体失败: "+err.Error())
		return nil, false
	}
	if requireNonEmpty && len(body) == 0 {
		writeDataPlaneError(w, isAnthropic, http.StatusBadRequest, "invalid_request_error", "请求体不能为空")
		return nil, false
	}
	return body, true
}

func (s *Server) authenticateDataPlane(r *http.Request) (*config.APIKeyConfig, bool) {
	cfg := s.cfgMgr.Get()
	if cfg.Auth.AllowUnauthenticated && len(cfg.Auth.APIKeys) == 0 {
		return nil, true
	}
	token := extractToken(r)
	if token == "" {
		return nil, false
	}
	for i := range cfg.Auth.APIKeys {
		k := &cfg.Auth.APIKeys[i]
		if constantTimeEqual(token, k.Key) {
			return k, true
		}
	}
	return nil, false
}

func (s *Server) authenticateAdmin(r *http.Request) bool {
	adminKey := strings.TrimSpace(s.cfgMgr.Get().Auth.AdminAPIKey)
	if adminKey == "" {
		return false
	}
	token := extractToken(r)
	if token == "" {
		return false
	}
	return constantTimeEqual(token, adminKey)
}

func extractToken(r *http.Request) string {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	if key := strings.TrimSpace(r.Header.Get("x-api-key")); key != "" {
		return key
	}
	return ""
}

func constantTimeEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeDataPlaneError(w http.ResponseWriter, isAnthropic bool, status int, errType, message string) {
	if isAnthropic {
		writeAnthropicAPIError(w, status, errType, message)
		return
	}
	writeAPIError(w, status, errType, message)
}

func writeAPIError(w http.ResponseWriter, status int, errType, message string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"type":    errType,
			"message": message,
		},
	})
}

func writeAnthropicAPIError(w http.ResponseWriter, status int, errType, message string) {
	writeJSON(w, status, map[string]any{
		"type": "error",
		"error": map[string]any{
			"type":    errType,
			"message": message,
		},
	})
}
