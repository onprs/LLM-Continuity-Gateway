package classifier

import (
	"math"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"llm-continuity-gateway/internal/config"
)

// Action 表示语义错误分类后应执行的调度/自愈动作。
type Action string

const (
	ActionRetryMutateStripEncrypted Action = "RETRY_MUTATE_STRIP_ENCRYPTED"
	ActionRetryMutateImageCompress  Action = "RETRY_MUTATE_IMAGE_COMPRESS"
	ActionRetrySwitchTurnLimit      Action = "RETRY_SWITCH_TURN_LIMIT"
	ActionRetrySwitchProviderHard   Action = "RETRY_SWITCH_PROVIDER_HARD"
	ActionFailClientPassthrough     Action = "FAIL_CLIENT_PASSTHROUGH"
)

// Input 封装单次上游尝试失败时的所有上下文证据。
type Input struct {
	HTTPStatus         int
	ResponseHeaders    http.Header
	ResponseBody       []byte
	SSEErrorBody       []byte
	TransportErr       error
	StagingAbortReason string
	Now                time.Time
}

// Result 是分类器返回的精确决策结果。
type Result struct {
	Action                   Action
	RuleName                 string
	Reason                   string
	TripImmediately          bool
	RetryAfter               time.Duration
	ExtractedImageLimitBytes int64
	ExtractedTurnLimit       int
}

type compiledRule struct {
	name            string
	priority        int
	statusCodes     map[int]struct{}
	patterns        []*regexp.Regexp
	action          Action
	tripImmediately bool
}

// Classifier 将 HTTP 状态码、错误体、SSE 失败事件与传输异常统一归类为可执行动作。
type Classifier struct {
	customRules []compiledRule
}

var (
	reEncryptedError = regexp.MustCompile(`(?i)(invalid_encrypted_content|encrypted[\s_]+content[^\n]*could not be verified|hydration\s+failed|unable to decrypt.*reasoning|encrypted_content.*invalid|invalid\s+signature\s+in\s+thinking\s+block|thinking[^.\n]*signature[^.\n]*(?:invalid|mismatch|failed|verify|required)|invalid[^.\n]*thinking[^.\n]*signature|redacted_thinking[^.\n]*(?:invalid|corrupt|decrypt|verify))`)

	reImageTooLarge = regexp.MustCompile(`(?i)(rejects?\s+images?\s+larger\s+than|image\s+is\s+too\s+large|image\s+(?:size\s+)?exceeds|image\s+too\s+big|exceeds\s+maximum\s+image\s+size|maximum\s+image\s+size)`)
	reImageBytes    = regexp.MustCompile(`(?i)(?:larger\s+than|exceeds?|limit(?:\s+of)?|max(?:imum)?(?:\s+image)?\s+size(?:\s+is)?)(?:\s*[:=])?\s*(\d+(?:\.\d+)?)\s*(bytes?|b|kb|kib|mb|mib)?\b`)

	reTurnLimit      = regexp.MustCompile(`(?i)(session_turn_limit_exceeded|model\s+turns?|turn\s+limit|max(?:imum)?\s+(?:session\s+)?turns?|已回复\s*\d*\s*轮|回复轮数)`)
	reTurnLimitCount = regexp.MustCompile(`(?i)(?:(?:limit|max(?:imum)?|exceeded|over|than)\D{0,16}(\d+)|(\d+)\s*(?:model\s+)?turns?|已回复\s*(\d+)\s*轮)`)

	rePseudoUpstream = regexp.MustCompile(`(?i)(NO_AVAILABLE_MODELS|SERVICE_PAUSED|model_not_found|is not supported by any configured account|is not supported when using|no available channel|upstream_error|service_unavailable|channel_not_found|account_unavailable|overloaded_error|\bapi_error\b)`)

	reClientUnrecoverable = regexp.MustCompile(`(?i)(context_length_exceeded|maximum\s+context\s+length|prompt\s+is\s+too\s+long|content_policy_violation|invalid_json|malformed\s+json|missing_required_parameter|unsupported_parameter|invalid_type|string_above_max_length|input_too_long)`)
)

// New 根据用户自定义错误规则构造分类器。
func New(rules []config.ErrorRuleConfig) *Classifier {
	compiled := make([]compiledRule, 0, len(rules))
	for _, r := range rules {
		cr := compiledRule{
			name:            r.Name,
			priority:        r.Priority,
			action:          Action(strings.ToUpper(strings.TrimSpace(r.Action))),
			tripImmediately: r.TripImmediately,
		}
		if len(r.StatusCodes) > 0 {
			cr.statusCodes = make(map[int]struct{}, len(r.StatusCodes))
			for _, sc := range r.StatusCodes {
				cr.statusCodes[sc] = struct{}{}
			}
		}
		for _, p := range r.BodyPatterns {
			if re, err := regexp.Compile(p); err == nil {
				cr.patterns = append(cr.patterns, re)
			}
		}
		compiled = append(compiled, cr)
	}
	sort.SliceStable(compiled, func(i, j int) bool {
		return compiled[i].priority < compiled[j].priority
	})
	return &Classifier{customRules: compiled}
}

// MatchesCustomRule 检查给定状态码与响应体是否命中任意用户自定义 error_rules（可用于在 HTTP 200 JSON / SSE 业务错误体上触发无损切商）。
func (c *Classifier) MatchesCustomRule(status int, body []byte) bool {
	if c == nil || len(c.customRules) == 0 || len(body) == 0 {
		return false
	}
	bodyText := string(body)
	for _, r := range c.customRules {
		if len(r.statusCodes) > 0 {
			if _, ok := r.statusCodes[status]; !ok {
				continue
			}
		}
		if len(r.patterns) == 0 {
			// HTTP 200 响应体错误探测必须要求规则包含明确的 body_patterns，避免仅靠状态码误判正常响应。
			if status >= 200 && status < 300 {
				continue
			}
			return true
		}
		for _, p := range r.patterns {
			if p.MatchString(bodyText) {
				return true
			}
		}
	}
	return false
}

// Classify 根据输入错误上下文返回精确重试/改写/熔断/透传分类。
func (c *Classifier) Classify(in Input) Result {
	now := in.Now
	if now.IsZero() {
		now = time.Now()
	}
	retryAfter := ParseRetryAfter(in.ResponseHeaders, now)
	bodyText := combinedErrorText(in)

	// 1. 优先匹配带有明确 body_patterns 的用户自定义规则（按 priority 升序）。
	if bodyText != "" && c != nil {
		for _, r := range c.customRules {
			if len(r.patterns) == 0 {
				continue
			}
			if !r.matches(in.HTTPStatus, bodyText) {
				continue
			}
			return c.buildRuleResult(r, bodyText, retryAfter)
		}
	}

	// 2. 纯网络/传输/流前超时/提前 EOF（没有语义错误体）直接归为上游硬故障切换。
	if bodyText == "" && (in.TransportErr != nil || in.StagingAbortReason != "") {
		reason := in.StagingAbortReason
		if reason == "" && in.TransportErr != nil {
			reason = "transport_error"
		}
		return Result{
			Action:     ActionRetrySwitchProviderHard,
			RuleName:   "builtin-transport-or-staging-abort",
			Reason:     reason,
			RetryAfter: retryAfter,
		}
	}

	// 3. 识别可自愈与能力路由类的语义错误（同时覆盖 HTTP 400 与暂存期 SSE response.failed/error）。
	if bodyText != "" {
		if reEncryptedError.MatchString(bodyText) {
			return Result{
				Action:   ActionRetryMutateStripEncrypted,
				RuleName: "builtin-invalid-encrypted-content",
				Reason:   "invalid_encrypted_content",
			}
		}
		if reImageTooLarge.MatchString(bodyText) {
			return Result{
				Action:                   ActionRetryMutateImageCompress,
				RuleName:                 "builtin-image-too-large",
				Reason:                   "image_too_large",
				ExtractedImageLimitBytes: extractImageLimitBytes(bodyText),
			}
		}
		if reTurnLimit.MatchString(bodyText) {
			return Result{
				Action:             ActionRetrySwitchTurnLimit,
				RuleName:           "builtin-turn-limit-exceeded",
				Reason:             "session_turn_limit_exceeded",
				ExtractedTurnLimit: extractTurnLimit(bodyText),
			}
		}
	}

	// 4. 匹配仅声明了 status_codes（无 body_patterns）的用户自定义规则。
	if c != nil {
		for _, r := range c.customRules {
			if len(r.patterns) > 0 {
				continue
			}
			if !r.matches(in.HTTPStatus, bodyText) {
				continue
			}
			return c.buildRuleResult(r, bodyText, retryAfter)
		}
	}

	// 5. 识别常见伪 400/404 与上游不可用错误特征。
	if bodyText != "" && rePseudoUpstream.MatchString(bodyText) {
		return Result{
			Action:     ActionRetrySwitchProviderHard,
			RuleName:   "builtin-pseudo-client-error",
			Reason:     "upstream_unavailable",
			RetryAfter: retryAfter,
		}
	}

	// 6. 识别真实客户端不可恢复错误（严禁切商或罚熔断）。
	if bodyText != "" && reClientUnrecoverable.MatchString(bodyText) {
		return Result{
			Action:   ActionFailClientPassthrough,
			RuleName: "builtin-client-unrecoverable",
			Reason:   "client_unrecoverable",
		}
	}

	// 7. 暂存期 SSE 失败事件 / 非流式 200 体内 failed / 传输中断，默认按上游不可用切商。
	if in.StagingAbortReason != "" || len(in.SSEErrorBody) > 0 || in.TransportErr != nil {
		reason := in.StagingAbortReason
		if reason == "" {
			reason = "sse_error"
		}
		return Result{
			Action:     ActionRetrySwitchProviderHard,
			RuleName:   "builtin-staging-failure",
			Reason:     reason,
			RetryAfter: retryAfter,
		}
	}

	// 8. 兜底按 HTTP 状态码归类。
	switch {
	case in.HTTPStatus >= 500 || in.HTTPStatus == 429 || in.HTTPStatus == 408 || in.HTTPStatus == 401 || in.HTTPStatus == 403:
		return Result{
			Action:     ActionRetrySwitchProviderHard,
			RuleName:   "builtin-http-upstream-status",
			Reason:     "http_" + strconv.Itoa(in.HTTPStatus),
			RetryAfter: retryAfter,
		}
	case in.HTTPStatus >= 400 && in.HTTPStatus < 500:
		return Result{
			Action:   ActionFailClientPassthrough,
			RuleName: "builtin-http-client-4xx",
			Reason:   "http_" + strconv.Itoa(in.HTTPStatus),
		}
	default:
		return Result{
			Action:     ActionRetrySwitchProviderHard,
			RuleName:   "builtin-unknown-failure",
			Reason:     "unknown",
			RetryAfter: retryAfter,
		}
	}
}

func (r compiledRule) matches(status int, bodyText string) bool {
	if len(r.statusCodes) > 0 {
		if _, ok := r.statusCodes[status]; !ok {
			return false
		}
	}
	if len(r.patterns) > 0 {
		for _, p := range r.patterns {
			if p.MatchString(bodyText) {
				return true
			}
		}
		return false
	}
	return true
}

func (c *Classifier) buildRuleResult(r compiledRule, bodyText string, retryAfter time.Duration) Result {
	res := Result{
		Action:          r.action,
		RuleName:        r.name,
		Reason:          r.name,
		TripImmediately: r.tripImmediately,
	}
	if r.action == ActionRetrySwitchProviderHard {
		res.RetryAfter = retryAfter
	}
	if r.action == ActionRetryMutateImageCompress {
		res.ExtractedImageLimitBytes = extractImageLimitBytes(bodyText)
	}
	if r.action == ActionRetrySwitchTurnLimit {
		res.ExtractedTurnLimit = extractTurnLimit(bodyText)
	}
	return res
}

// ParseRetryAfter 解析 HTTP Retry-After 响应头（同时支持秒数与 RFC1123 HTTP-date）。
func ParseRetryAfter(headers http.Header, now time.Time) time.Duration {
	if headers == nil {
		return 0
	}
	raw := strings.TrimSpace(headers.Get("Retry-After"))
	if raw == "" {
		return 0
	}
	if secs, err := strconv.ParseFloat(raw, 64); err == nil {
		if secs <= 0 || math.IsNaN(secs) || math.IsInf(secs, 0) {
			return 0
		}
		return time.Duration(secs * float64(time.Second))
	}
	if now.IsZero() {
		now = time.Now()
	}
	if parsed, err := http.ParseTime(raw); err == nil && parsed.After(now) {
		return parsed.Sub(now)
	}
	return 0
}

func combinedErrorText(in Input) string {
	switch {
	case len(in.SSEErrorBody) > 0 && len(in.ResponseBody) > 0:
		return string(in.SSEErrorBody) + "\n" + string(in.ResponseBody)
	case len(in.SSEErrorBody) > 0:
		return string(in.SSEErrorBody)
	case len(in.ResponseBody) > 0:
		return string(in.ResponseBody)
	default:
		return ""
	}
}

func extractImageLimitBytes(text string) int64 {
	m := reImageBytes.FindStringSubmatch(text)
	if len(m) < 2 {
		return 0
	}
	val, err := strconv.ParseFloat(m[1], 64)
	if err != nil || val <= 0 {
		return 0
	}
	unit := ""
	if len(m) >= 3 {
		unit = strings.ToLower(strings.TrimSpace(m[2]))
	}
	switch unit {
	case "mb":
		return int64(val * 1000 * 1000)
	case "mib":
		return int64(val * 1024 * 1024)
	case "kb":
		return int64(val * 1000)
	case "kib":
		return int64(val * 1024)
	default:
		// 未带单位或 bytes：若数字极小（<= 50）按 MiB 推断，否则按字节。
		if unit == "" && val <= 50 {
			return int64(val * 1024 * 1024)
		}
		return int64(val)
	}
}

func extractTurnLimit(text string) int {
	m := reTurnLimitCount.FindStringSubmatch(text)
	if len(m) == 0 {
		return 0
	}
	for _, g := range m[1:] {
		if g == "" {
			continue
		}
		if n, err := strconv.Atoi(g); err == nil && n > 0 {
			return n
		}
	}
	return 0
}
