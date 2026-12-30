package observability

import (
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"

	"llm-continuity-gateway/internal/scheduler"
)

// AttemptLog 记录单次提供商尝试的结构化观测信息。
type AttemptLog struct {
	Provider    string   `json:"provider"`
	Model       string   `json:"model"`
	DurationMs  int64    `json:"duration_ms"`
	TTFTMs      int64    `json:"ttft_ms,omitempty"`
	Committed   bool     `json:"committed"`
	Status      int      `json:"status,omitempty"`
	ErrorAction string   `json:"error_action,omitempty"`
	AbortReason string   `json:"abort_reason,omitempty"`
	Mutations   []string `json:"mutations,omitempty"`
	StickyHit   bool     `json:"sticky_hit,omitempty"`
	IsProbe     bool     `json:"is_probe,omitempty"`
}

// RequestSummaryLog 记录每次请求的完整结构化决策摘要（不含明文 API Key 与对话正文）。
type RequestSummaryLog struct {
	RequestID        string       `json:"request_id"`
	Group            string       `json:"group,omitempty"`
	Protocol         string       `json:"protocol,omitempty"`
	Endpoint         string       `json:"endpoint"`
	SessionFP        string       `json:"session_fp,omitempty"`
	Model            string       `json:"model"`
	Stream           bool         `json:"stream"`
	TurnCount        int          `json:"turn_count"`
	MaxImageBytes    int64        `json:"max_image_bytes"`
	Attempts         []AttemptLog `json:"attempts"`
	FinalProvider    string       `json:"final_provider,omitempty"`
	FinalStatus      int          `json:"final_status"`
	Outcome          string       `json:"outcome"`
	SwitchedProvider bool         `json:"switched_provider"`
	TotalMs          int64        `json:"total_ms"`
}

// NewJSONLogger 创建输出到标准输出的结构化 JSON 日志记录器。
func NewJSONLogger(w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
}

// LogRequestSummary 以单条结构化 JSON 输出请求决策链。
func LogRequestSummary(logger *slog.Logger, summary RequestSummaryLog) {
	if logger == nil {
		return
	}
	logger.Info("gateway_request",
		slog.String("request_id", summary.RequestID),
		slog.String("group", summary.Group),
		slog.String("protocol", summary.Protocol),
		slog.String("endpoint", summary.Endpoint),
		slog.String("session_fp", summary.SessionFP),
		slog.String("model", summary.Model),
		slog.Bool("stream", summary.Stream),
		slog.Int("turn_count", summary.TurnCount),
		slog.Int64("max_image_bytes", summary.MaxImageBytes),
		slog.Any("attempts", summary.Attempts),
		slog.String("final_provider", summary.FinalProvider),
		slog.Int("final_status", summary.FinalStatus),
		slog.String("outcome", summary.Outcome),
		slog.Bool("switched_provider", summary.SwitchedProvider),
		slog.Int64("total_ms", summary.TotalMs),
	)
}

var defaultLatencyBuckets = []float64{0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 35, 60}

type histogramData struct {
	buckets []uint64 // 与 defaultLatencyBuckets 等长
	count   uint64
	sum     float64
}

type reqMetricKey struct {
	provider    string
	model       string
	outcome     string
	errorAction string
}

type abortMetricKey struct {
	provider string
	model    string
	reason   string
}

type pmKey struct {
	provider string
	model    string
}

// Metrics 实现零外部依赖、线程安全的 Prometheus Text Exposition Format 0.0.4 指标注册表。
type Metrics struct {
	mu              sync.Mutex
	requests        map[reqMetricKey]uint64
	stagingAborts   map[abortMetricKey]uint64
	mutations       map[string]uint64
	breakerStates   map[pmKey]scheduler.BreakerState
	ttftHist        map[pmKey]*histogramData
	stagingDurHist  map[pmKey]*histogramData
}

// NewMetrics 初始化核心 Prometheus 指标收集器。
func NewMetrics() *Metrics {
	return &Metrics{
		requests:       make(map[reqMetricKey]uint64),
		stagingAborts:  make(map[abortMetricKey]uint64),
		mutations:      make(map[string]uint64),
		breakerStates:  make(map[pmKey]scheduler.BreakerState),
		ttftHist:       make(map[pmKey]*histogramData),
		stagingDurHist: make(map[pmKey]*histogramData),
	}
}

// IncRequest 递增 continuity_requests_total。
func (m *Metrics) IncRequest(provider, model, outcome, errorAction string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.requests[reqMetricKey{
		provider:    provider,
		model:       model,
		outcome:     outcome,
		errorAction: errorAction,
	}]++
	m.mu.Unlock()
}

// IncStagingAbort 递增 continuity_staging_aborts_total。
func (m *Metrics) IncStagingAbort(provider, model, reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.stagingAborts[abortMetricKey{
		provider: provider,
		model:    model,
		reason:   reason,
	}]++
	m.mu.Unlock()
}

// IncMutation 递增 continuity_mutations_total。
func (m *Metrics) IncMutation(mutationType string) {
	if m == nil || mutationType == "" {
		return
	}
	m.mu.Lock()
	m.mutations[mutationType]++
	m.mu.Unlock()
}

// SetBreakerState 设置 continuity_breaker_state（0=closed, 1=open, 2=half_open）。
func (m *Metrics) SetBreakerState(provider, model string, state scheduler.BreakerState) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.breakerStates[pmKey{provider: provider, model: model}] = state
	m.mu.Unlock()
}

// ObserveTTFT 记录首有效输出耗时（秒）。
func (m *Metrics) ObserveTTFT(provider, model string, seconds float64) {
	if m == nil || seconds < 0 || math.IsNaN(seconds) {
		return
	}
	m.mu.Lock()
	observeHistLocked(m.ttftHist, pmKey{provider: provider, model: model}, seconds)
	m.mu.Unlock()
}

// ObserveStagingDuration 记录暂存阶段耗时（秒）。
func (m *Metrics) ObserveStagingDuration(provider, model string, seconds float64) {
	if m == nil || seconds < 0 || math.IsNaN(seconds) {
		return
	}
	m.mu.Lock()
	observeHistLocked(m.stagingDurHist, pmKey{provider: provider, model: model}, seconds)
	m.mu.Unlock()
}

func observeHistLocked(m map[pmKey]*histogramData, key pmKey, v float64) {
	h, ok := m[key]
	if !ok {
		h = &histogramData{buckets: make([]uint64, len(defaultLatencyBuckets))}
		m[key] = h
	}
	for i, ub := range defaultLatencyBuckets {
		if v <= ub {
			h.buckets[i]++
		}
	}
	h.count++
	h.sum += v
}

// ServeHTTP 输出标准 Prometheus 文本格式指标。
func (m *Metrics) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, m.Render())
}

// Render 序列化全部指标为 Prometheus Text Exposition Format 0.0.4。
func (m *Metrics) Render() string {
	m.mu.Lock()
	defer m.mu.Unlock()

	var sb strings.Builder

	sb.WriteString("# HELP continuity_requests_total Total upstream attempts and outcomes.\n")
	sb.WriteString("# TYPE continuity_requests_total counter\n")
	reqKeys := make([]reqMetricKey, 0, len(m.requests))
	for k := range m.requests {
		reqKeys = append(reqKeys, k)
	}
	sort.Slice(reqKeys, func(i, j int) bool {
		if reqKeys[i].provider != reqKeys[j].provider {
			return reqKeys[i].provider < reqKeys[j].provider
		}
		if reqKeys[i].model != reqKeys[j].model {
			return reqKeys[i].model < reqKeys[j].model
		}
		if reqKeys[i].outcome != reqKeys[j].outcome {
			return reqKeys[i].outcome < reqKeys[j].outcome
		}
		return reqKeys[i].errorAction < reqKeys[j].errorAction
	})
	for _, k := range reqKeys {
		fmt.Fprintf(&sb, "continuity_requests_total{provider=%q,model=%q,outcome=%q,error_action=%q} %d\n",
			k.provider, k.model, k.outcome, k.errorAction, m.requests[k])
	}

	sb.WriteString("# HELP continuity_staging_aborts_total Total pre-first-output staging aborts.\n")
	sb.WriteString("# TYPE continuity_staging_aborts_total counter\n")
	abortKeys := make([]abortMetricKey, 0, len(m.stagingAborts))
	for k := range m.stagingAborts {
		abortKeys = append(abortKeys, k)
	}
	sort.Slice(abortKeys, func(i, j int) bool {
		if abortKeys[i].provider != abortKeys[j].provider {
			return abortKeys[i].provider < abortKeys[j].provider
		}
		if abortKeys[i].model != abortKeys[j].model {
			return abortKeys[i].model < abortKeys[j].model
		}
		return abortKeys[i].reason < abortKeys[j].reason
	})
	for _, k := range abortKeys {
		fmt.Fprintf(&sb, "continuity_staging_aborts_total{provider=%q,model=%q,reason=%q} %d\n",
			k.provider, k.model, k.reason, m.stagingAborts[k])
	}

	sb.WriteString("# HELP continuity_mutations_total Total continuity payload mutations applied.\n")
	sb.WriteString("# TYPE continuity_mutations_total counter\n")
	mutKeys := make([]string, 0, len(m.mutations))
	for k := range m.mutations {
		mutKeys = append(mutKeys, k)
	}
	sort.Strings(mutKeys)
	for _, k := range mutKeys {
		fmt.Fprintf(&sb, "continuity_mutations_total{type=%q} %d\n", k, m.mutations[k])
	}

	sb.WriteString("# HELP continuity_breaker_state Circuit breaker state per provider and model (0=closed, 1=open, 2=half_open).\n")
	sb.WriteString("# TYPE continuity_breaker_state gauge\n")
	bKeys := make([]pmKey, 0, len(m.breakerStates))
	for k := range m.breakerStates {
		bKeys = append(bKeys, k)
	}
	sortPMKeys(bKeys)
	for _, k := range bKeys {
		fmt.Fprintf(&sb, "continuity_breaker_state{provider=%q,model=%q} %d\n",
			k.provider, k.model, int(m.breakerStates[k]))
	}

	renderHistogram(&sb, "continuity_ttft_seconds", "Time to first semantic output token in seconds.", m.ttftHist)
	renderHistogram(&sb, "continuity_staging_duration_seconds", "Time spent in pre-first-output staging phase in seconds.", m.stagingDurHist)

	return sb.String()
}

func sortPMKeys(keys []pmKey) {
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].provider != keys[j].provider {
			return keys[i].provider < keys[j].provider
		}
		return keys[i].model < keys[j].model
	})
}

func renderHistogram(sb *strings.Builder, name, help string, data map[pmKey]*histogramData) {
	fmt.Fprintf(sb, "# HELP %s %s\n", name, help)
	fmt.Fprintf(sb, "# TYPE %s histogram\n", name)
	keys := make([]pmKey, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	sortPMKeys(keys)
	for _, k := range keys {
		h := data[k]
		for i, ub := range defaultLatencyBuckets {
			fmt.Fprintf(sb, "%s_bucket{provider=%q,model=%q,le=%q} %d\n",
				name, k.provider, k.model, strconv.FormatFloat(ub, 'f', -1, 64), h.buckets[i])
		}
		fmt.Fprintf(sb, "%s_bucket{provider=%q,model=%q,le=\"+Inf\"} %d\n",
			name, k.provider, k.model, h.count)
		fmt.Fprintf(sb, "%s_sum{provider=%q,model=%q} %g\n",
			name, k.provider, k.model, h.sum)
		fmt.Fprintf(sb, "%s_count{provider=%q,model=%q} %d\n",
			name, k.provider, k.model, h.count)
	}
}
