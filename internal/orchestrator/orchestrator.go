package orchestrator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"llm-continuity-gateway/internal/classifier"
	"llm-continuity-gateway/internal/config"
	"llm-continuity-gateway/internal/inspector"
	"llm-continuity-gateway/internal/observability"
	"llm-continuity-gateway/internal/sanitizer"
	"llm-continuity-gateway/internal/scheduler"
	"llm-continuity-gateway/internal/staging"
	"llm-continuity-gateway/internal/store"
)

// Orchestrator 协调单请求全生命周期：单次特征提取 -> 逐梯队选路 -> 无损协议/媒体适配 -> 流前暂存 -> 语义分类与切商重试。
type Orchestrator struct {
	cfgMgr    *config.Manager
	scheduler *scheduler.Scheduler
	sanitizer *sanitizer.Sanitizer
	proxy     *staging.Proxy
	store     store.Store
	metrics   *observability.Metrics
	logger    *slog.Logger

	clsMu      sync.RWMutex
	classifier *classifier.Classifier
}

// New 构造编排器实例并绑定熔断状态变更指标回调。
func New(
	cfgMgr *config.Manager,
	sched *scheduler.Scheduler,
	san *sanitizer.Sanitizer,
	proxy *staging.Proxy,
	st store.Store,
	metrics *observability.Metrics,
	logger *slog.Logger,
) *Orchestrator {
	cfg := cfgMgr.Get()
	o := &Orchestrator{
		cfgMgr:     cfgMgr,
		scheduler:  sched,
		sanitizer:  san,
		proxy:      proxy,
		store:      st,
		metrics:    metrics,
		logger:     logger,
		classifier: classifier.New(cfg.ErrorRules),
	}
	sched.SetBreakerChangeHook(func(providerID, model string, state scheduler.BreakerState) {
		metrics.SetBreakerState(providerID, model, state)
	})
	return o
}

// UpdateConfig 热重载时刷新错误分类规则、调度器与净化器配置。
func (o *Orchestrator) UpdateConfig(cfg *config.Config) {
	o.clsMu.Lock()
	o.classifier = classifier.New(cfg.ErrorRules)
	o.clsMu.Unlock()
	o.scheduler.UpdateConfig(cfg)
	o.sanitizer.UpdateConfig(cfg)
}

func (o *Orchestrator) currentClassifier() *classifier.Classifier {
	o.clsMu.RLock()
	defer o.clsMu.RUnlock()
	return o.classifier
}

// HandleRequest 是统一的多对多分组与多能力入口：根据分组 adapter 设置及目标路径自动分发到对应协议适配器。
func (o *Orchestrator) HandleRequest(w http.ResponseWriter, r *http.Request, group *config.ResolvedGroup, subPath string, rawBody []byte) {
	if group == nil {
		group = o.cfgMgr.Get().DefaultGroup()
	}
	proto := resolveAdapter(group, subPath)
	o.handleGeneration(w, r, group, rawBody, proto, subPath)
}

func resolveAdapter(group *config.ResolvedGroup, subPath string) string {
	if group != nil && group.Adapter != "" && group.Adapter != "auto" {
		return group.Adapter
	}
	switch subPath {
	case "/v1/responses", "/v1/responses/compact":
		return inspector.ProtocolResponses
	case "/v1/messages":
		return inspector.ProtocolMessages
	case "/v1/chat/completions":
		return inspector.ProtocolChatCompletions
	default:
		return inspector.ProtocolGenericHTTP
	}
}

// HandleResponses 处理 POST /v1/responses（默认分组兼容入口）。
func (o *Orchestrator) HandleResponses(w http.ResponseWriter, r *http.Request, rawBody []byte) {
	o.handleGeneration(w, r, o.cfgMgr.Get().DefaultGroup(), rawBody, inspector.ProtocolResponses, "/v1/responses")
}

// HandleCompact 处理 POST /v1/responses/compact（默认分组兼容入口）。
func (o *Orchestrator) HandleCompact(w http.ResponseWriter, r *http.Request, rawBody []byte) {
	o.handleGeneration(w, r, o.cfgMgr.Get().DefaultGroup(), rawBody, inspector.ProtocolResponses, "/v1/responses/compact")
}

// HandleMessages 处理 POST /v1/messages（默认分组兼容入口）。
func (o *Orchestrator) HandleMessages(w http.ResponseWriter, r *http.Request, rawBody []byte) {
	o.handleGeneration(w, r, o.cfgMgr.Get().DefaultGroup(), rawBody, inspector.ProtocolMessages, "/v1/messages")
}

// HandleChatCompletions 处理 POST /v1/chat/completions（默认分组兼容入口）。
func (o *Orchestrator) HandleChatCompletions(w http.ResponseWriter, r *http.Request, rawBody []byte) {
	o.handleGeneration(w, r, o.cfgMgr.Get().DefaultGroup(), rawBody, inspector.ProtocolChatCompletions, "/v1/chat/completions")
}

func (o *Orchestrator) handleGeneration(w http.ResponseWriter, r *http.Request, group *config.ResolvedGroup, rawBody []byte, proto, upstreamPath string) {
	reqStart := time.Now()
	reqID := newRequestID()
	cfg := o.cfgMgr.Get()
	cls := o.currentClassifier()

	if group == nil {
		group = cfg.DefaultGroup()
	}
	groupID := "default"
	routingCfg := cfg.Routing
	stagingCfg := cfg.Staging
	modelField := ""
	if group != nil {
		groupID = group.ID
		routingCfg = group.Routing
		stagingCfg = group.Staging
		modelField = group.ModelField
	}

	isCompact := proto == inspector.ProtocolResponses && upstreamPath == "/v1/responses/compact"

	var (
		features *inspector.RequestFeatures
		err      error
	)
	if proto == inspector.ProtocolGenericHTTP {
		features, err = inspector.InspectGenericHTTP(r.Method, upstreamPath, r.Header.Get("Content-Type"), rawBody, r.Header, modelField)
	} else {
		features, err = inspector.InspectByProtocol(proto, rawBody, r.Header, cfg.Continuity.TurnLimit.CountMode)
	}
	if err != nil {
		writeProtocolJSONError(w, proto, http.StatusBadRequest, "invalid_request_error", "", "请求体不是合法的 JSON: "+err.Error())
		return
	}
	if features.Model == "" {
		writeProtocolJSONError(w, proto, http.StatusBadRequest, "invalid_request_error", "", "请求体缺少必填字段 model")
		return
	}
	if isCompact {
		features.Stream = false
	}

	// 会话粘性与密文水位线严格按 (group_id, session_key) 命名空间隔离，防止跨组串台。
	scopedSessionKey := ""
	if features.SessionKey != "" {
		scopedSessionKey = groupID + ":" + features.SessionKey
	}

	var sessionState *store.SessionState
	if scopedSessionKey != "" && o.store != nil {
		if st, ok, err := o.store.Get(r.Context(), scopedSessionKey); err == nil && ok {
			sessionState = st
		} else if err != nil && o.logger != nil {
			o.logger.Warn("读取会话状态失败，降级为无状态路由", slog.String("error", err.Error()))
		}
	}

	budget := routingCfg.TotalAttemptBudget.Std()
	if budget <= 0 {
		budget = 90 * time.Second
	}
	deadline := reqStart.Add(budget)
	maxSwitches := config.IntVal(routingCfg.MaxProviderSwitches, 4)
	if maxSwitches < 0 {
		maxSwitches = 0
	}
	disallowCrossTier := !config.BoolVal(routingCfg.AllowCrossTierFallback, true)

	excluded := make(map[string]bool)
	softExcluded := make(map[string]bool)
	mutated := make(map[string]bool)
	inPlaceImgRetried := make(map[string]bool)
	runtimeWatermarks := make(map[string]struct{})
	if sessionState != nil {
		for d := range sessionState.StrippedDigests {
			runtimeWatermarks[d] = struct{}{}
		}
	}

	var (
		lockedProviderID       string
		forceStripAllEncrypted bool
		lastAttemptProviderID  string
		switches               int
		attempts               []observability.AttemptLog
		distinctProviders      = make(map[string]struct{})

		sawTurnLimitErr     bool
		turnLimitStatus     int
		turnLimitHeaders    http.Header
		turnLimitBody       []byte
		turnLimitFromSSE    bool
		turnLimitProviderID string

		sawHardFailure  bool
		lastFailStatus  int
		lastFailHeaders http.Header
		lastFailBody    []byte
		lastFailFromSSE bool
		noCandReason    scheduler.NoCandidateReason
	)

	finishLog := func(finalProvider string, finalStatus int, outcome string) {
		observability.LogRequestSummary(o.logger, observability.RequestSummaryLog{
			RequestID:        reqID,
			Group:            groupID,
			Protocol:         proto,
			Endpoint:         upstreamPath,
			SessionFP:        inspector.SessionFingerprint(features.SessionKey),
			Model:            features.Model,
			Stream:           features.Stream,
			TurnCount:        features.TurnCount,
			MaxImageBytes:    features.MaxImageBytes,
			Attempts:         attempts,
			FinalProvider:    finalProvider,
			FinalStatus:      finalStatus,
			Outcome:          outcome,
			SwitchedProvider: len(distinctProviders) > 1,
			TotalMs:          time.Since(reqStart).Milliseconds(),
		})
	}

	maxTotalIterations := maxSwitches*3 + 6
	for iter := 0; iter < maxTotalIterations; iter++ {
		if r.Context().Err() != nil {
			finishLog("", 499, "client_canceled")
			return
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}

		// 若已达到最大提供商切换上限，仅允许当前商尚未消耗的单次原地自愈（密文剥离或原地压图），禁止再切换到新提供商。
		if lastAttemptProviderID != "" && switches >= maxSwitches {
			if lockedProviderID == "" {
				if !excluded[lastAttemptProviderID] && softExcluded[lastAttemptProviderID] && !inPlaceImgRetried[lastAttemptProviderID] {
					inPlaceImgRetried[lastAttemptProviderID] = true
					lockedProviderID = lastAttemptProviderID
				} else {
					break
				}
			}
		}

		var sessionLastProvider string
		var sessionUpdatedAt time.Time
		if sessionState != nil {
			sessionLastProvider = sessionState.LastProviderID
			sessionUpdatedAt = sessionState.UpdatedAt
		}

		var lease *scheduler.Lease
		lease, noCandReason = o.scheduler.SelectCandidate(scheduler.SelectRequest{
			Group:                     group,
			Protocol:                  proto,
			Model:                     features.Model,
			TurnCount:                 features.TurnCount,
			IgnoreTurnLimit:           isCompact,
			MaxImageBytes:             features.MaxImageBytes,
			SessionLastProviderID:     sessionLastProvider,
			SessionUpdatedAt:          sessionUpdatedAt,
			Excluded:                  excluded,
			SoftExcluded:              softExcluded,
			LockedProviderID:          lockedProviderID,
			DisallowCrossTierFallback: disallowCrossTier,
		})
		lockedProviderID = ""

		if lease == nil {
			break
		}

		provider := lease.Provider
		if lastAttemptProviderID != "" && provider.ID != lastAttemptProviderID {
			switches++
		}
		lastAttemptProviderID = provider.ID
		distinctProviders[provider.ID] = struct{}{}

		// 仅按目标候选商自身约束计算协议与媒体级无损适配标志（严禁跨商传染图片压缩阈值）。
		flags := sanitizer.MutationFlags{
			WatermarkDigests: runtimeWatermarks,
		}
		if forceStripAllEncrypted {
			flags.StripAllEncrypted = true
		} else if config.BoolVal(cfg.Continuity.EncryptedReasoning.StripOnProviderSwitch, true) &&
			sessionLastProvider != "" && sessionLastProvider != provider.ID && features.HasEncryptedReasoning {
			flags.StripAllEncrypted = true
		}

		if lease.NeedsImageCompress || (lease.EffectiveMaxImg > 0 && features.MaxImageBytes > lease.EffectiveMaxImg) {
			flags.TargetMaxImageBytes = lease.EffectiveMaxImg
		}

		prepared, prepErr := o.sanitizer.PreparePayload(rawBody, features, provider, cfg, flags)
		if prepErr != nil {
			lease.RecordNeutral()
			writeProtocolJSONError(w, proto, http.StatusInternalServerError, "gateway_error", "", "构造上游请求体失败: "+prepErr.Error())
			finishLog(provider.ID, http.StatusInternalServerError, "prepare_payload_error")
			return
		}

		attemptTimeout := cfg.FirstSemanticTimeoutForGroup(group, provider, features.ReasoningEffort)
		if attemptTimeout <= 0 || remaining < attemptTimeout {
			attemptTimeout = remaining
		}

		diagHeaders := map[string]string{
			"X-Continuity-Group":      groupID,
			"X-Continuity-Provider":   provider.ID,
			"X-Continuity-Request-Id": reqID,
		}
		if len(prepared.ContinuityActions) > 0 {
			diagHeaders["X-Continuity-Action"] = strings.Join(prepared.ContinuityActions, ",")
		}

		stagingEnabled := config.BoolVal(stagingCfg.Enabled, true)
		if isCompact {
			stagingEnabled = true
		}

		resolvedPath := provider.ResolvePath(upstreamPath)
		attemptStart := time.Now()
		res := o.proxy.Forward(staging.ForwardRequest{
			ClientContext:        r.Context(),
			ResponseWriter:       w,
			Provider:             provider,
			Protocol:             proto,
			Method:               r.Method,
			Path:                 resolvedPath,
			RawQuery:             r.URL.RawQuery,
			Body:                 prepared.Body,
			ContentType:          prepared.ContentType,
			IncomingHeaders:      r.Header,
			ExpectStream:         features.Stream,
			StagingEnabled:       stagingEnabled,
			MaxStagingBytes:      stagingCfg.MaxStagingBytes,
			FirstSemanticTimeout: attemptTimeout,
			DiagnosticHeaders:    diagHeaders,
			BodyFailureCheck:     cls.MatchesCustomRule,
		})
		attemptDuration := time.Since(attemptStart)
		metricModel := prepared.EffectiveModel

		if res.ClientCanceled {
			lease.ReleaseCanceled()
			o.metrics.IncRequest(provider.ID, metricModel, "client_canceled", "")
			attempts = append(attempts, observability.AttemptLog{
				Provider:   provider.ID,
				Model:      prepared.EffectiveModel,
				DurationMs: attemptDuration.Milliseconds(),
				Committed:  false,
				Status:     499,
				Mutations:  prepared.Mutations,
				StickyHit:  lease.StickyHit,
				IsProbe:    lease.IsProbe,
			})
			finishLog(provider.ID, 499, "client_canceled")
			return
		}

		if res.StagingDuration > 0 {
			o.metrics.ObserveStagingDuration(provider.ID, metricModel, res.StagingDuration.Seconds())
		}

		if res.Committed {
			for _, mut := range prepared.Mutations {
				o.metrics.IncMutation(mut)
			}
			ttftMs := float64(res.TTFT.Microseconds()) / 1000.0
			if res.TTFT > 0 {
				o.metrics.ObserveTTFT(provider.ID, metricModel, res.TTFT.Seconds())
			}

			outcome := "success"
			if res.PostCommitError {
				outcome = "post_commit_error"
				lease.RecordPostCommitError(ttftMs)
			} else {
				lease.RecordSuccess(ttftMs)
			}
			o.metrics.IncRequest(provider.ID, metricModel, outcome, "")

			if scopedSessionKey != "" && o.store != nil {
				allStripped := make([]string, 0, len(prepared.StrippedDigests)+len(runtimeWatermarks))
				allStripped = append(allStripped, prepared.StrippedDigests...)
				for d := range runtimeWatermarks {
					allStripped = append(allStripped, d)
				}
				updateCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				err := o.store.Upsert(updateCtx, scopedSessionKey, func(st *store.SessionState) {
					st.LastProviderID = provider.ID
					st.LastModel = features.Model
					st.AddStrippedDigests(allStripped)
				})
				cancel()
				if err != nil && o.logger != nil {
					o.logger.Warn("更新会话状态失败", slog.String("error", err.Error()))
				}
			}

			attempts = append(attempts, observability.AttemptLog{
				Provider:   provider.ID,
				Model:      prepared.EffectiveModel,
				DurationMs: attemptDuration.Milliseconds(),
				TTFTMs:     res.TTFT.Milliseconds(),
				Committed:  true,
				Status:     res.StatusCode,
				Mutations:  prepared.Mutations,
				StickyHit:  lease.StickyHit,
				IsProbe:    lease.IsProbe,
			})
			finishLog(provider.ID, res.StatusCode, outcome)
			return
		}

		// 未 Commit：进入语义错误分类器决策。
		if res.StagingAbortReason != "" {
			o.metrics.IncStagingAbort(provider.ID, metricModel, res.StagingAbortReason)
		}

		clsRes := cls.Classify(classifier.Input{
			HTTPStatus:         res.StatusCode,
			ResponseHeaders:    res.ResponseHeaders,
			ResponseBody:       res.ErrorBody,
			SSEErrorBody:       res.SSEErrorBody,
			TransportErr:       res.TransportErr,
			StagingAbortReason: res.StagingAbortReason,
			Now:                o.scheduler.Now(),
		})
		o.metrics.IncRequest(provider.ID, metricModel, "attempt_failed", string(clsRes.Action))

		attempts = append(attempts, observability.AttemptLog{
			Provider:    provider.ID,
			Model:       prepared.EffectiveModel,
			DurationMs:  attemptDuration.Milliseconds(),
			Committed:   false,
			Status:      res.StatusCode,
			ErrorAction: string(clsRes.Action),
			AbortReason: res.StagingAbortReason,
			Mutations:   prepared.Mutations,
			StickyHit:   lease.StickyHit,
			IsProbe:     lease.IsProbe,
		})

		fromSSE := len(res.SSEErrorBody) > 0
		failBody := res.ErrorBody
		if fromSSE {
			failBody = res.SSEErrorBody
		}
		lastFailStatus = res.StatusCode
		lastFailHeaders = res.ResponseHeaders
		lastFailBody = failBody
		lastFailFromSSE = fromSSE

		switch clsRes.Action {
		case classifier.ActionRetryMutateStripEncrypted:
			lease.RecordNeutral()
			for _, d := range features.EncryptedItemDigests {
				runtimeWatermarks[d] = struct{}{}
			}
			if scopedSessionKey != "" && o.store != nil && len(features.EncryptedItemDigests) > 0 {
				updateCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = o.store.Upsert(updateCtx, scopedSessionKey, func(st *store.SessionState) {
					st.AddStrippedDigests(features.EncryptedItemDigests)
				})
				cancel()
			}
			mutKey := provider.ID + ":enc"
			if config.BoolVal(cfg.Continuity.EncryptedReasoning.RetryOnInvalidEncryptedError, true) && !mutated[mutKey] {
				mutated[mutKey] = true
				forceStripAllEncrypted = true
				lockedProviderID = provider.ID
				continue
			}
			excluded[provider.ID] = true

		case classifier.ActionRetryMutateImageCompress:
			lease.RecordNeutral()
			limit := clsRes.ExtractedImageLimitBytes
			if limit <= 0 {
				if features.MaxImageBytes > 1024 {
					limit = features.MaxImageBytes - 1
				} else {
					limit = 1048576
				}
			}
			o.scheduler.RecordLearnedImageLimit(provider.ID, limit)
			mutKey := provider.ID + ":img"
			if config.BoolVal(cfg.Continuity.ImageAdaptation.Enabled, true) && !mutated[mutKey] {
				mutated[mutKey] = true
				// 标记软排除：若同 Tier 有不限图商则切去无损直发，否则回落当前商按其自身 EffectiveMaxImg 压图重发 1 次。
				softExcluded[provider.ID] = true
				continue
			}
			excluded[provider.ID] = true

		case classifier.ActionRetrySwitchTurnLimit:
			lease.RecordNeutral()
			limit := clsRes.ExtractedTurnLimit
			switch {
			case limit > 0 && features.TurnCount > 0 && features.TurnCount < limit:
				limit = features.TurnCount
			case limit > 0:
			case features.TurnCount > 0:
				limit = features.TurnCount
			default:
				limit = 1
			}
			o.scheduler.RecordLearnedTurnLimit(provider.ID, limit)
			sawTurnLimitErr = true
			turnLimitStatus = res.StatusCode
			turnLimitHeaders = res.ResponseHeaders
			turnLimitBody = failBody
			turnLimitFromSSE = fromSSE
			turnLimitProviderID = provider.ID
			// 服务端严禁截断历史，将该商加入硬排除并重跑选路寻找无轮数上限提供商。
			excluded[provider.ID] = true

		case classifier.ActionFailClientPassthrough:
			lease.RecordNeutral()
			outStatus := writeClientPassthroughError(w, proto, res.StatusCode, res.ResponseHeaders, failBody, fromSSE, reqID, provider.ID)
			finishLog(provider.ID, outStatus, "client_error_passthrough")
			return

		default: // ActionRetrySwitchProviderHard
			sawHardFailure = true
			lease.RecordHardFailureWithOptions(scheduler.HardFailureOptions{
				IsStagingAbort:  res.StagingAbortReason != "",
				TripImmediately: clsRes.TripImmediately,
				RetryAfter:      clsRes.RetryAfter,
			})
			excluded[provider.ID] = true
		}
	}

	// 若全池候选均受轮数上限约束（含静态过滤为空或动态报错排除后无其他无限轮商），直接向客户端透传 400 session_turn_limit_exceeded。
	if noCandReason == scheduler.ReasonAllTurnLimited || (sawTurnLimitErr && !sawHardFailure && time.Until(deadline) > 0) {
		writeTurnLimitPassthrough(
			w,
			proto,
			features.TurnCount,
			turnLimitStatus,
			turnLimitHeaders,
			turnLimitBody,
			turnLimitFromSSE,
			reqID,
			turnLimitProviderID,
		)
		finishLog(turnLimitProviderID, http.StatusBadRequest, "turn_limit_passthrough")
		return
	}

	// 全部候选商或总时间预算已耗尽。
	status := http.StatusServiceUnavailable
	msg := "没有可用的健康上游提供商可处理该请求"
	if time.Until(deadline) <= 0 {
		status = http.StatusGatewayTimeout
		msg = "上游尝试总时间预算已耗尽"
	} else if lastFailStatus >= 500 || lastFailStatus == http.StatusTooManyRequests {
		status = lastFailStatus
	} else if lastFailStatus == http.StatusOK && len(lastFailBody) > 0 {
		status = http.StatusBadGateway
	}

	w.Header().Set("X-Continuity-Group", groupID)
	w.Header().Set("X-Continuity-Request-Id", reqID)
	w.Header().Set("X-Continuity-Exhausted", "true")
	if len(lastFailBody) > 0 && (lastFailStatus >= 400 || lastFailFromSSE) {
		if lastFailFromSSE {
			w.Header().Set("Content-Type", "application/json")
		} else {
			copyContentTypeHeader(w.Header(), lastFailHeaders)
		}
		w.WriteHeader(status)
		_, _ = w.Write(normalizeErrorPayload(proto, lastFailBody, lastFailFromSSE))
	} else {
		writeProtocolJSONError(w, proto, status, "upstream_exhausted", "", msg)
	}
	finishLog("", status, "exhausted")
}

func writeClientPassthroughError(
	w http.ResponseWriter,
	proto string,
	status int,
	srcHeaders http.Header,
	body []byte,
	fromSSE bool,
	reqID string,
	providerID string,
) int {
	if status < 400 {
		status = http.StatusBadRequest
	}
	if fromSSE {
		w.Header().Set("Content-Type", "application/json")
	} else {
		copyContentTypeHeader(w.Header(), srcHeaders)
	}
	if reqID != "" {
		w.Header().Set("X-Continuity-Request-Id", reqID)
	}
	if providerID != "" {
		w.Header().Set("X-Continuity-Provider", providerID)
	}
	w.WriteHeader(status)
	if len(body) > 0 {
		_, _ = w.Write(normalizeErrorPayload(proto, body, fromSSE))
	}
	return status
}

func writeTurnLimitPassthrough(
	w http.ResponseWriter,
	proto string,
	turnCount int,
	srcStatus int,
	srcHeaders http.Header,
	srcBody []byte,
	fromSSE bool,
	reqID string,
	providerID string,
) {
	w.Header().Set("X-Continuity-Request-Id", reqID)
	if providerID != "" {
		w.Header().Set("X-Continuity-Provider", providerID)
	}
	status := http.StatusBadRequest
	if srcStatus >= 400 && srcStatus < 500 {
		status = srcStatus
	}
	if len(srcBody) > 0 {
		if fromSSE {
			w.Header().Set("Content-Type", "application/json")
		} else {
			copyContentTypeHeader(w.Header(), srcHeaders)
		}
		w.WriteHeader(status)
		_, _ = w.Write(normalizeErrorPayload(proto, srcBody, fromSSE))
		return
	}
	msg := fmt.Sprintf("会话历史轮数（%d 轮）已超出当前所有可用提供商上限，网关不截断对话历史，请在客户端执行 /compact 压缩上下文或新建会话", turnCount)
	writeProtocolJSONError(w, proto, http.StatusBadRequest, "invalid_request_error", "session_turn_limit_exceeded", msg)
}

func copyContentTypeHeader(dst, src http.Header) {
	for k, vals := range src {
		if strings.EqualFold(k, "content-type") {
			for _, v := range vals {
				if !strings.Contains(strings.ToLower(v), "text/event-stream") {
					dst.Add(k, v)
				}
			}
		}
	}
	if dst.Get("Content-Type") == "" {
		dst.Set("Content-Type", "application/json")
	}
}

// normalizeErrorPayload 将 SSE response.failed 事件包裹的错误对象解包为标准 HTTP 错误 JSON，确保客户端 SDK 可直接识别 error.code。
func normalizeErrorPayload(proto string, body []byte, fromSSE bool) []byte {
	if !fromSSE || proto != inspector.ProtocolResponses || len(body) == 0 {
		return body
	}
	var env struct {
		Error    json.RawMessage `json:"error"`
		Response *struct {
			Error json.RawMessage `json:"error"`
		} `json:"response"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return body
	}
	if len(env.Error) == 0 && env.Response != nil && len(env.Response.Error) > 0 && string(env.Response.Error) != "null" {
		if wrapped, err := json.Marshal(map[string]json.RawMessage{"error": env.Response.Error}); err == nil {
			return wrapped
		}
	}
	return body
}

func writeProtocolJSONError(w http.ResponseWriter, proto string, status int, errType, errCode, message string) {
	if proto == inspector.ProtocolMessages {
		errObj := map[string]any{
			"type":    errType,
			"message": message,
		}
		if errCode != "" {
			errObj["code"] = errCode
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type":  "error",
			"error": errObj,
		})
		return
	}
	writeJSONError(w, status, errType, errCode, message)
}

func writeJSONError(w http.ResponseWriter, status int, errType, errCode, message string) {
	errObj := map[string]any{
		"type":    errType,
		"message": message,
	}
	if errCode != "" {
		errObj["code"] = errCode
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": errObj,
	})
}

func newRequestID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("req-%d", time.Now().UnixNano())
	}
	return "req_" + hex.EncodeToString(b[:])
}
