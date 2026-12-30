package e2e

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"llm-continuity-gateway/internal/config"
	"llm-continuity-gateway/internal/ingress"
	"llm-continuity-gateway/internal/inspector"
	"llm-continuity-gateway/internal/observability"
	"llm-continuity-gateway/internal/orchestrator"
	"llm-continuity-gateway/internal/sanitizer"
	"llm-continuity-gateway/internal/scheduler"
	"llm-continuity-gateway/internal/staging"
	"llm-continuity-gateway/internal/store"
)

type testHarness struct {
	server    *httptest.Server
	cfgMgr    *config.Manager
	sched     *scheduler.Scheduler
	san       *sanitizer.Sanitizer
	store     *store.MemoryStore
	metrics   *observability.Metrics
	apiKey    string
	adminKey  string
	configDir string
	cfgPath   string
}

func newTestHarness(t *testing.T, yamlCfg string) *testHarness {
	t.Helper()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("加载测试配置失败: %v", err)
	}
	cfg := cfgMgr.Get()
	st := store.NewMemoryStore(cfg.State.MaxSessions, cfg.State.SessionTTL.Std())
	metrics := observability.NewMetrics()
	sched := scheduler.New(cfg)
	proxy := staging.NewProxy(nil)
	san := sanitizer.New(cfg)
	logger := observability.NewJSONLogger(io.Discard)
	orch := orchestrator.New(cfgMgr, sched, san, proxy, st, metrics, logger)
	cfgMgr.OnReload(func(next *config.Config) {
		orch.UpdateConfig(next)
	})
	srv := httptest.NewServer(ingress.NewServer(cfgMgr, orch, sched, st, metrics, logger))
	t.Cleanup(func() {
		srv.Close()
		_ = st.Close()
	})
	apiKey := ""
	if len(cfg.Auth.APIKeys) > 0 {
		apiKey = cfg.Auth.APIKeys[0].Key
	}
	return &testHarness{
		server:    srv,
		cfgMgr:    cfgMgr,
		sched:     sched,
		san:       san,
		store:     st,
		metrics:   metrics,
		apiKey:    apiKey,
		adminKey:  cfg.Auth.AdminAPIKey,
		configDir: dir,
		cfgPath:   cfgPath,
	}
}

func (h *testHarness) postResponses(ctx context.Context, payload any, headers map[string]string) (*http.Response, []byte, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.server.URL+"/v1/responses", bytes.NewReader(raw))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if h.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+h.apiKey)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp, body, err
}

func (h *testHarness) getAdminStatus(t *testing.T) []scheduler.ModelStatus {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, h.server.URL+"/admin/v1/status", nil)
	req.Header.Set("Authorization", "Bearer "+h.adminKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/admin/v1/status 返回 %d", resp.StatusCode)
	}
	var parsed struct {
		Providers []scheduler.ModelStatus `json:"providers"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		t.Fatal(err)
	}
	return parsed.Providers
}

func findStatus(list []scheduler.ModelStatus, providerID, model string) (scheduler.ModelStatus, bool) {
	for _, st := range list {
		if st.ProviderID == providerID && st.Model == model {
			return st, true
		}
	}
	return scheduler.ModelStatus{}, false
}

func writeSSEEvent(w http.ResponseWriter, flusher http.Flusher, event, data string) {
	if event != "" {
		_, _ = fmt.Fprintf(w, "event: %s\n", event)
	}
	_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
	if flusher != nil {
		flusher.Flush()
	}
}

func writeSuccessSSEStream(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	writeSSEEvent(w, flusher, "response.created", `{"type":"response.created","response":{"id":"resp_ok"}}`)
	writeSSEEvent(w, flusher, "response.output_text.delta", fmt.Sprintf(`{"type":"response.output_text.delta","delta":%q}`, text))
	writeSSEEvent(w, flusher, "response.completed", `{"type":"response.completed","response":{"id":"resp_ok","status":"completed"}}`)
}

// T1: Provider A 返回 HTTP 200 + 控制帧（含空 reasoning_summary_part.added 与空 delta），延时后发 response.failed 并 EOF；同请求无损切 Provider B。
func TestT1_StagingInterceptsHTTP200SSEFailed(t *testing.T) {
	var aHits, bHits atomic.Int32
	providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aHits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEEvent(w, flusher, "response.created", `{"type":"response.created","response":{"id":"resp_a"}}`)
		writeSSEEvent(w, flusher, "response.reasoning_summary_part.added", `{"type":"response.reasoning_summary_part.added","part":{"type":"summary_text","text":""}}`)
		writeSSEEvent(w, flusher, "response.output_text.delta", `{"type":"response.output_text.delta","delta":""}`)
		time.Sleep(50 * time.Millisecond)
		writeSSEEvent(w, flusher, "response.failed", `{"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"upstream dropped"}}}`)
	}))
	defer providerA.Close()

	providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bHits.Add(1)
		writeSuccessSSEStream(w, "hello from provider B")
	}))
	defer providerB.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
routing:
  strategy: "ordered"
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
  - id: "provider-b"
    tier: 1
    base_url: %q
    models: ["m1"]
`, providerA.URL, providerB.URL))

	resp, body, err := h.postResponses(context.Background(), map[string]any{
		"model":  "m1",
		"stream": true,
		"input":  []any{map[string]any{"type": "message", "role": "user", "content": "hi"}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("期望 200, 实际 %d: %s", resp.StatusCode, string(body))
	}
	if got := resp.Header.Get("X-Continuity-Provider"); got != "provider-b" {
		t.Fatalf("期望最终切到 provider-b, 实际 %q", got)
	}
	if strings.Contains(string(body), "response.failed") || !strings.Contains(string(body), "hello from provider B") {
		t.Fatalf("流内容应无损来自 provider B 且不含 A 的 failed 帧: %s", string(body))
	}
	if aHits.Load() != 1 || bHits.Load() != 1 {
		t.Fatalf("调用次数不符合预期: A=%d B=%d", aHits.Load(), bHits.Load())
	}
	stA, ok := findStatus(h.getAdminStatus(t), "provider-a", "m1")
	if !ok || stA.StagingFailures != 1 {
		t.Fatalf("provider-a 应记录 1 次流前失败: %+v", stA)
	}
}

// T2: Provider A 发送 response.in_progress 后卡死超过 first_semantic_timeout，超时快切 Provider B。
func TestT2_StagingFirstSemanticTimeoutSwitch(t *testing.T) {
	aCanceled := make(chan struct{}, 1)
	providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEEvent(w, flusher, "response.in_progress", `{"type":"response.in_progress"}`)
		select {
		case <-r.Context().Done():
			aCanceled <- struct{}{}
		case <-time.After(3 * time.Second):
		}
	}))
	defer providerA.Close()

	providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeSuccessSSEStream(w, "fast recovery from B")
	}))
	defer providerB.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
routing:
  strategy: "ordered"
  total_attempt_budget: 2s
staging:
  enabled: true
  first_semantic_timeout:
    default: 150ms
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
  - id: "provider-b"
    tier: 1
    base_url: %q
    models: ["m1"]
`, providerA.URL, providerB.URL))

	start := time.Now()
	resp, body, err := h.postResponses(context.Background(), map[string]any{
		"model":  "m1",
		"stream": true,
		"input":  []any{map[string]any{"type": "message", "role": "user", "content": "hi"}},
	}, nil)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "fast recovery from B") {
		t.Fatalf("应切至 B 成功返回: status=%d body=%s", resp.StatusCode, string(body))
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("总耗时 %v 超出预算", elapsed)
	}
	select {
	case <-aCanceled:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("超时后应立即中止上游 A 连接")
	}
	stA, _ := findStatus(h.getAdminStatus(t), "provider-a", "m1")
	if stA.StagingFailures != 1 {
		t.Fatalf("provider-a 应记录流前超时失败: %+v", stA)
	}
}

// T3: 会话在 Provider A 完成 2 轮（含 encrypted_content），第 3 轮 A 故障切 B，事前零往返剥离旧密文。
func TestT3_ProactiveStripEncryptedOnProviderSwitch(t *testing.T) {
	var failA atomic.Bool
	providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failA.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"code":"SERVICE_PAUSED"}}`))
			return
		}
		writeSuccessSSEStream(w, "ok from A")
	}))
	defer providerA.Close()

	var bCalls atomic.Int32
	var bSawEncrypted atomic.Bool
	var bSawInclude atomic.Bool
	var bSawUserMsg atomic.Bool
	providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bCalls.Add(1)
		raw, _ := io.ReadAll(r.Body)
		if bytes.Contains(raw, []byte("encrypted_from_a")) {
			bSawEncrypted.Store(true)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"invalid_encrypted_content"}}`))
			return
		}
		if bytes.Contains(raw, []byte("reasoning.encrypted_content")) {
			bSawInclude.Store(true)
		}
		if bytes.Contains(raw, []byte("turn 3 question")) {
			bSawUserMsg.Store(true)
		}
		writeSuccessSSEStream(w, "clean switch to B")
	}))
	defer providerB.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
routing:
  strategy: "ordered"
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
  - id: "provider-b"
    tier: 1
    base_url: %q
    models: ["m1"]
`, providerA.URL, providerB.URL))

	for round := 1; round <= 2; round++ {
		resp, _, err := h.postResponses(context.Background(), map[string]any{
			"model":            "m1",
			"stream":           true,
			"prompt_cache_key": "sess-t3",
			"include":          []string{"reasoning.encrypted_content"},
			"input": []any{
				map[string]any{"type": "message", "role": "user", "content": fmt.Sprintf("round %d", round)},
			},
		}, nil)
		if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("X-Continuity-Provider") != "provider-a" {
			t.Fatalf("第 %d 轮应在 provider-a 成功: err=%v status=%v", round, err, resp)
		}
	}

	failA.Store(true)
	resp, body, err := h.postResponses(context.Background(), map[string]any{
		"model":            "m1",
		"stream":           true,
		"prompt_cache_key": "sess-t3",
		"include":          []string{"reasoning.encrypted_content"},
		"input": []any{
			map[string]any{"type": "message", "role": "user", "content": "round 1"},
			map[string]any{"type": "reasoning", "encrypted_content": "encrypted_from_a_v1"},
			map[string]any{"type": "message", "role": "assistant", "content": "ans 1"},
			map[string]any{"type": "message", "role": "user", "content": "turn 3 question"},
		},
	}, nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("第 3 轮切换 B 失败: err=%v status=%d body=%s", err, resp.StatusCode, string(body))
	}
	if bCalls.Load() != 1 {
		t.Fatalf("B 应一次请求直接成功，不能多跑一轮 400: calls=%d", bCalls.Load())
	}
	if bSawEncrypted.Load() {
		t.Fatal("B 不应收到旧商的 encrypted_content")
	}
	if !bSawInclude.Load() || !bSawUserMsg.Load() {
		t.Fatal("剥离旧密文时必须保留 include 字段与普通对话消息")
	}
}

// T4: 同 Provider 内部报 400 invalid_encrypted_content 以及暂存期 SSE seq=9 报 invalid_encrypted_content：
// 原地剥离重发 1 次成功、不罚熔断，且后续轮次命中水位线直接预剥离。
func TestT4_ReactiveSameProviderStripEncryptedAndWatermark(t *testing.T) {
	runCase := func(t *testing.T, viaSSE bool) {
		var calls atomic.Int32
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			raw, _ := io.ReadAll(r.Body)
			if bytes.Contains(raw, []byte("stale_cipher_blob")) {
				if viaSSE {
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					flusher, _ := w.(http.Flusher)
					writeSSEEvent(w, flusher, "response.created", `{"type":"response.created","sequence_number":0}`)
					writeSSEEvent(w, flusher, "response.output_item.added", `{"type":"response.output_item.added","sequence_number":4,"item":{"type":"reasoning"}}`)
					writeSSEEvent(w, flusher, "response.failed", `{"type":"response.failed","sequence_number":9,"response":{"status":"failed","error":{"code":"invalid_encrypted_content","message":"The encrypted content could not be verified."}}}`)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":"invalid_encrypted_content","message":"The encrypted content could not be verified."}}`))
				return
			}
			writeSuccessSSEStream(w, "recovered on same provider")
		}))
		defer providerA.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
`, providerA.URL))

		reqPayload := map[string]any{
			"model":            "m1",
			"stream":           true,
			"prompt_cache_key": "sess-t4",
			"input": []any{
				map[string]any{"type": "message", "role": "user", "content": "q1"},
				map[string]any{"type": "reasoning", "encrypted_content": "stale_cipher_blob"},
				map[string]any{"type": "message", "role": "assistant", "content": "a1"},
				map[string]any{"type": "message", "role": "user", "content": "q2"},
			},
		}

		resp, body, err := h.postResponses(context.Background(), reqPayload, nil)
		if err != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "recovered on same provider") {
			t.Fatalf("原地剥离重发失败: err=%v status=%d body=%s", err, resp.StatusCode, string(body))
		}
		if calls.Load() != 2 {
			t.Fatalf("首轮应恰好访问 A 2 次（失败 + 原地重发），实际 %d", calls.Load())
		}
		stA, _ := findStatus(h.getAdminStatus(t), "provider-a", "m1")
		if stA.HardFailures != 0 || stA.ConsecutiveFailures != 0 || stA.BreakerState != "closed" {
			t.Fatalf("密文自愈重试绝不能罚熔断: %+v", stA)
		}

		calls.Store(0)
		resp2, _, err := h.postResponses(context.Background(), reqPayload, nil)
		if err != nil || resp2.StatusCode != http.StatusOK {
			t.Fatalf("后续轮次水位线预剥离失败: err=%v status=%d", err, resp2.StatusCode)
		}
		if calls.Load() != 1 {
			t.Fatalf("水位线生效后后续轮次不应再触发报错重试，实际调用 %d 次", calls.Load())
		}
	}

	t.Run("HTTP400", func(t *testing.T) { runCase(t, false) })
	t.Run("StagingSSE_Seq9", func(t *testing.T) { runCase(t, true) })
}

func makeMultiTurnInput(turns int) []any {
	items := make([]any, 0, turns*2+1)
	for i := 1; i <= turns; i++ {
		items = append(items,
			map[string]any{"type": "message", "role": "user", "content": fmt.Sprintf("user turn %d", i)},
			map[string]any{"type": "message", "role": "assistant", "content": fmt.Sprintf("assistant reply %d", i)},
		)
	}
	items = append(items, map[string]any{"type": "message", "role": "user", "content": "final question"})
	return items
}

// T5: 105 轮请求：A 限 100 轮、B 不限轮 -> 事前过滤 A 路由至 B 成功（零历史截断）；
// 动态学习未知限轮商并切向 B；若关闭 B 仅留限轮 A，绝不截断历史，直接透传 400 session_turn_limit_exceeded 给客户端。
func TestT5_TurnLimitPureRoutingAndClientPassthrough(t *testing.T) {
	longInput := makeMultiTurnInput(105)

	t.Run("CapabilityRouteToUnlimitedBWithoutTruncation", func(t *testing.T) {
		var aHits, bHits atomic.Int32
		var bReceivedTurns atomic.Int32
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			aHits.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"session_turn_limit_exceeded"}}`))
		}))
		defer providerA.Close()

		providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			bHits.Add(1)
			raw, _ := io.ReadAll(r.Body)
			feat, _ := inspector.Inspect(raw, nil, "grouped_turns")
			bReceivedTurns.Store(int32(feat.TurnCount))
			writeSuccessSSEStream(w, "unlimited B ok")
		}))
		defer providerB.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
routing:
  strategy: "ordered"
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
    capabilities:
      max_turns: 100
  - id: "provider-b"
    tier: 2
    base_url: %q
    models: ["m1"]
    capabilities:
      max_turns: 0
`, providerA.URL, providerB.URL))

		resp, body, err := h.postResponses(context.Background(), map[string]any{
			"model":  "m1",
			"stream": true,
			"input":  longInput,
		}, nil)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("期望直路由 B 成功: err=%v status=%d body=%s", err, resp.StatusCode, string(body))
		}
		if aHits.Load() != 0 || bHits.Load() != 1 || bReceivedTurns.Load() != 105 {
			t.Fatalf("105 轮应事前跳过 A 且 100%% 保留完整 105 轮历史发往 B: A=%d B=%d turns=%d",
				aHits.Load(), bHits.Load(), bReceivedTurns.Load())
		}
	})

	t.Run("Passthrough400WhenAllStaticLimited", func(t *testing.T) {
		var aHits atomic.Int32
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			aHits.Add(1)
			writeSuccessSSEStream(w, "should not hit")
		}))
		defer providerA.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
    capabilities:
      max_turns: 100
`, providerA.URL))

		resp, body, err := h.postResponses(context.Background(), map[string]any{
			"model":  "m1",
			"stream": true,
			"input":  longInput,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "session_turn_limit_exceeded") {
			t.Fatalf("全池静态限轮时应直接返回 400 session_turn_limit_exceeded: status=%d body=%s", resp.StatusCode, string(body))
		}
		if aHits.Load() != 0 {
			t.Fatalf("静态已知全池限轮时不应截断历史或白发请求: aHits=%d", aHits.Load())
		}
	})

	t.Run("PassthroughUpstream400WhenDynamicAllLimited", func(t *testing.T) {
		var aHits atomic.Int32
		upstreamErr := `{"error":{"type":"invalid_request_error","code":"session_turn_limit_exceeded","message":"会话已回复 100 轮，请压缩上下文"}}`
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			aHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(upstreamErr))
		}))
		defer providerA.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
`, providerA.URL))

		resp, body, err := h.postResponses(context.Background(), map[string]any{
			"model":  "m1",
			"stream": true,
			"input":  longInput,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusBadRequest || string(body) != upstreamErr {
			t.Fatalf("动态发现全池限轮时应原样透传上游 400 错误体: status=%d body=%s", resp.StatusCode, string(body))
		}
		if aHits.Load() != 1 {
			t.Fatalf("不应截断重发，实际调用 A %d 次", aHits.Load())
		}
		stA, _ := findStatus(h.getAdminStatus(t), "provider-a", "m1")
		if stA.LearnedMaxTurns != 100 || stA.HardFailures != 0 || stA.BreakerState != "closed" {
			t.Fatalf("应精确学习到 100 轮上限且绝不罚熔断: %+v", stA)
		}
	})

	t.Run("DynamicLearnTurnLimitAndSwitch", func(t *testing.T) {
		var aHits, bHits atomic.Int32
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			aHits.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"session_turn_limit_exceeded","message":"会话已回复 100 轮"}}`))
		}))
		defer providerA.Close()

		providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			bHits.Add(1)
			writeSuccessSSEStream(w, "switched after dynamic learn")
		}))
		defer providerB.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
routing:
  strategy: "ordered"
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
  - id: "provider-b"
    tier: 1
    base_url: %q
    models: ["m1"]
`, providerA.URL, providerB.URL))

		resp, body, err := h.postResponses(context.Background(), map[string]any{
			"model":  "m1",
			"stream": true,
			"input":  longInput,
		}, nil)
		if err != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "switched after dynamic learn") {
			t.Fatalf("动态学习轮数上限并切商失败: err=%v status=%d body=%s", err, resp.StatusCode, string(body))
		}
		stA, _ := findStatus(h.getAdminStatus(t), "provider-a", "m1")
		if stA.LearnedMaxTurns != 100 || stA.HardFailures != 0 {
			t.Fatalf("应动态学习到 100 轮上限且不记入硬故障: %+v", stA)
		}
		aBefore := aHits.Load()
		resp2, _, err := h.postResponses(context.Background(), map[string]any{
			"model":  "m1",
			"stream": true,
			"input":  longInput,
		}, nil)
		if err != nil || resp2.StatusCode != http.StatusOK || aHits.Load() != aBefore {
			t.Fatalf("动态学习后后续长会话应直接跳过 A: err=%v aHits=%d->%d", err, aBefore, aHits.Load())
		}
	})
}

func makeLargeNoisyPNGDataURL(t *testing.T, minBytes int) (string, int) {
	t.Helper()
	rng := rand.New(rand.NewPCG(42, 99))
	img := image.NewNRGBA(image.Rect(0, 0, 800, 600))
	for y := 0; y < 600; y++ {
		for x := 0; x < 800; x++ {
			img.SetNRGBA(x, y, color.NRGBA{
				R: uint8(rng.UintN(256)),
				G: uint8(rng.UintN(256)),
				B: uint8(rng.UintN(256)),
				A: 255,
			})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	if buf.Len() < minBytes {
		t.Fatalf("生成的测试 PNG 体积 %d 小于预期 %d", buf.Len(), minBytes)
	}
	return "data:image/png;base64," + base64.StdEncoding.EncodeToString(buf.Bytes()), buf.Len()
}

// T6: 1.1 MB 图片请求：
// 1. 同梯队有不限图商 B 时直发 B 原图；
// 2. Tier 1 仅 A 存活（限 1 MB）、Tier 2 B 不限图 -> prefer_same_tier_compress=true 时留在 Tier 1 的 A 自动压图至 <950 KB 成功（不跨 Tier 烧 B），第 2 轮命中缓存；
// 3. 防跨商传染：A 报 1 MB 限图且随后故障切到限 5 MB 的 C 时，绝不按 A 的 1 MB 错压 C。
func TestT6_SameTierImageCompressionCacheAndNoCrossProviderContagion(t *testing.T) {
	largeImgURL, rawSize := makeLargeNoisyPNGDataURL(t, 1100*1024)

	makeImgReq := func() map[string]any {
		return map[string]any{
			"model":  "m1",
			"stream": true,
			"input": []any{
				map[string]any{
					"type": "message",
					"role": "user",
					"content": []any{
						map[string]any{"type": "input_text", "text": "describe image"},
						map[string]any{"type": "input_image", "image_url": largeImgURL},
					},
				},
			},
		}
	}

	t.Run("SameTierUnlimitedProviderGetsOriginalImage", func(t *testing.T) {
		var aHits, bHits atomic.Int32
		var bReceivedBytes atomic.Int64
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			aHits.Add(1)
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer providerA.Close()

		providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			bHits.Add(1)
			raw, _ := io.ReadAll(r.Body)
			feat, _ := inspector.Inspect(raw, nil, "grouped_turns")
			bReceivedBytes.Store(feat.MaxImageBytes)
			writeSuccessSSEStream(w, "original image to B")
		}))
		defer providerB.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
routing:
  strategy: "ordered"
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
    capabilities:
      max_image_bytes: 1048576
  - id: "provider-b"
    tier: 1
    base_url: %q
    models: ["m1"]
    capabilities:
      max_image_bytes: 0
`, providerA.URL, providerB.URL))

		resp, _, err := h.postResponses(context.Background(), makeImgReq(), nil)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("应直接路由给同梯队不限图商 B: err=%v status=%d", err, resp.StatusCode)
		}
		if aHits.Load() != 0 || bHits.Load() != 1 || bReceivedBytes.Load() != int64(rawSize) {
			t.Fatalf("同梯队不限图商应收到原图: A=%d B=%d bytes=%d want=%d",
				aHits.Load(), bHits.Load(), bReceivedBytes.Load(), rawSize)
		}
	})

	t.Run("StayInTier1AndCompressInsteadOfBurningTier2", func(t *testing.T) {
		var aHits, tier2Hits atomic.Int32
		var aSeenBytes atomic.Int64
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			aHits.Add(1)
			raw, _ := io.ReadAll(r.Body)
			feat, _ := inspector.Inspect(raw, nil, "grouped_turns")
			aSeenBytes.Store(feat.MaxImageBytes)
			if feat.MaxImageBytes > 1048576 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"rejects images larger than 1048576 bytes"}`))
				return
			}
			writeSuccessSSEStream(w, "compressed in tier 1")
		}))
		defer providerA.Close()

		providerTier2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tier2Hits.Add(1)
			writeSuccessSSEStream(w, "expensive tier 2")
		}))
		defer providerTier2.Close()

		// 即使 A 未静态声明 max_image_bytes（首次动态学习），开启 prefer_same_tier_compress 时也必须留在 Tier 1 的 A 压图成功，0 次触发 Tier 2！
		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
routing:
  strategy: "ordered"
continuity:
  image_adaptation:
    enabled: true
    prefer_same_tier_compress: true
    safety_margin_ratio: 0.95
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
  - id: "provider-tier2"
    tier: 2
    base_url: %q
    models: ["m1"]
`, providerA.URL, providerTier2.URL))

		resp1, _, err := h.postResponses(context.Background(), makeImgReq(), nil)
		if err != nil || resp1.StatusCode != http.StatusOK {
			t.Fatalf("Tier 1 同梯队压图失败: err=%v status=%d", err, resp1.StatusCode)
		}
		if resp1.Header.Get("X-Continuity-Provider") != "provider-a" || tier2Hits.Load() != 0 {
			t.Fatalf("应留在 Tier 1 的 provider-a 消化，绝不跨梯队打 Tier 2: provider=%q tier2Hits=%d",
				resp1.Header.Get("X-Continuity-Provider"), tier2Hits.Load())
		}
		if !strings.Contains(resp1.Header.Get("X-Continuity-Action"), "image-compress") {
			t.Fatalf("期望诊断头包含 image-compress, 实际 %q", resp1.Header.Get("X-Continuity-Action"))
		}
		if aSeenBytes.Load() <= 0 || aSeenBytes.Load() >= 996147 {
			t.Fatalf("压缩后体积应小于 996147 字节, 实际 %d", aSeenBytes.Load())
		}

		// 第 2 轮重复发送同一历史大图：A 已学到上限，1 次直通且命中 SHA-256 压图缓存。
		aHits.Store(0)
		resp2, _, err := h.postResponses(context.Background(), makeImgReq(), nil)
		if err != nil || resp2.StatusCode != http.StatusOK || aHits.Load() != 1 {
			t.Fatalf("第 2 轮应事前按已学习上限压图 1 次成功: err=%v aHits=%d", err, aHits.Load())
		}
		hits, _, _ := h.san.ImageCacheStats()
		if hits < 1 {
			t.Fatalf("第 2 轮应命中图片压缩缓存, 实际 hits=%d", hits)
		}
	})

	t.Run("NoImageLimitContagionAcrossProviders", func(t *testing.T) {
		var aAttempt atomic.Int32
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := aAttempt.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"rejects images larger than 1048576 bytes"}`))
				return
			}
			// 第 2 次原地压图重发时模拟 A 发生 503 故障，迫使编排器切换到 Tier 2 的 C（上限 5 MiB）。
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"code":"SERVICE_PAUSED"}}`))
		}))
		defer providerA.Close()

		var cReceivedBytes atomic.Int64
		providerC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			feat, _ := inspector.Inspect(raw, nil, "grouped_turns")
			cReceivedBytes.Store(feat.MaxImageBytes)
			writeSuccessSSEStream(w, "uncompressed 1.3MB on 5MB provider C")
		}))
		defer providerC.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
routing:
  strategy: "ordered"
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
  - id: "provider-c"
    tier: 2
    base_url: %q
    models: ["m1"]
    capabilities:
      max_image_bytes: 5242880
`, providerA.URL, providerC.URL))

		resp, _, err := h.postResponses(context.Background(), makeImgReq(), nil)
		if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("X-Continuity-Provider") != "provider-c" {
			t.Fatalf("应切到 provider-c 成功: err=%v provider=%q", err, resp.Header.Get("X-Continuity-Provider"))
		}
		if cReceivedBytes.Load() != int64(rawSize) {
			t.Fatalf("切到 5MiB 上限的 C 商时严禁传染 A 商的 1MiB 压缩阈值: C 收到 %d, 期望原图 %d",
				cReceivedBytes.Load(), rawSize)
		}
	})
}

// T7: 粘性会话因 Tier 1 熔断掉到 Tier 2，60s 后 Tier 1 冷却到期：
// upgrade_policy=after_idle (5m)：5 分钟内热对话继续粘在 Tier 2 保缓存；空闲超 5 分钟后自动回切 Tier 1 并触发 Half-Open 探活恢复。
func TestT7_StickySessionAfterIdleUpgradeAndHalfOpenProbe(t *testing.T) {
	var tier1Fail atomic.Bool
	var tier1Hits, tier2Hits atomic.Int32

	providerTier1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tier1Hits.Add(1)
		if tier1Fail.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"code":"SERVICE_PAUSED"}}`))
			return
		}
		writeSuccessSSEStream(w, "from tier 1")
	}))
	defer providerTier1.Close()

	providerTier2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tier2Hits.Add(1)
		writeSuccessSSEStream(w, "from tier 2")
	}))
	defer providerTier2.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
routing:
  strategy: "ordered"
  sticky_session:
    enabled: true
    prefer_same_provider: true
    upgrade_policy: "after_idle"
    upgrade_idle_threshold: 5m
circuit_breaker:
  consecutive_failures: 1
  base_cooldown: 60s
providers:
  - id: "p-tier1"
    tier: 1
    base_url: %q
    models: ["m1"]
  - id: "p-tier2"
    tier: 2
    base_url: %q
    models: ["m1"]
`, providerTier1.URL, providerTier2.URL))

	var nowMu sync.Mutex
	curNow := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return curNow
	}
	h.sched.SetNowFunc(nowFn)
	h.store.SetNowFunc(nowFn)

	reqPayload := map[string]any{
		"model":            "m1",
		"stream":           true,
		"prompt_cache_key": "sess-t7",
		"input":            []any{map[string]any{"type": "message", "role": "user", "content": "hello"}},
	}

	// 1. Tier 1 故障熔断，会话降级落到 Tier 2。
	tier1Fail.Store(true)
	resp1, _, err := h.postResponses(context.Background(), reqPayload, nil)
	if err != nil || resp1.Header.Get("X-Continuity-Provider") != "p-tier2" {
		t.Fatalf("首轮应降级到 p-tier2: err=%v provider=%q", err, resp1.Header.Get("X-Continuity-Provider"))
	}

	// 2. 65s 后 Tier 1 冷却已到期且上游已恢复，但会话距上次请求仅 65s (< 5m 热缓存窗口)：继续粘在 Tier 2！
	nowMu.Lock()
	curNow = curNow.Add(65 * time.Second)
	nowMu.Unlock()
	tier1Fail.Store(false)
	t1Before := tier1Hits.Load()

	resp2, _, err := h.postResponses(context.Background(), reqPayload, nil)
	if err != nil || resp2.Header.Get("X-Continuity-Provider") != "p-tier2" || tier1Hits.Load() != t1Before {
		t.Fatalf("5 分钟热缓存期内应继续粘在 p-tier2: provider=%q t1Hits=%d->%d",
			resp2.Header.Get("X-Continuity-Provider"), t1Before, tier1Hits.Load())
	}

	// 3. 会话空闲超过 5 分钟（+6m）：自动放弃 Tier 2 粘性，回切 Tier 1 并完成 Half-Open 探活恢复 Closed！
	nowMu.Lock()
	curNow = curNow.Add(6 * time.Minute)
	nowMu.Unlock()

	resp3, _, err := h.postResponses(context.Background(), reqPayload, nil)
	if err != nil || resp3.Header.Get("X-Continuity-Provider") != "p-tier1" {
		t.Fatalf("空闲超过 5 分钟后应自动回切 p-tier1 并触发探活: err=%v provider=%q",
			err, resp3.Header.Get("X-Continuity-Provider"))
	}
	st1, _ := findStatus(h.getAdminStatus(t), "p-tier1", "m1")
	if st1.BreakerState != "closed" {
		t.Fatalf("探活成功后 p-tier1 熔断器应恢复为 closed, 实际 %s", st1.BreakerState)
	}
}

// T8 & T9: trip_immediately=true 确定性不可用 1 次直入 Open、429 Retry-After: 90 冷却 >= 90s、
// 以及同一物理提供商下别名映射 model-a -> upstream-x 与原生 upstream-x 共享物理熔断器。
func TestT8_T9_TripImmediatelyRetryAfterAndMappedModelBreakerSharing(t *testing.T) {
	var aHits, bHits atomic.Int32
	var aMode atomic.Int32 // 1: 400 NO_AVAILABLE_MODELS, 2: 429 Retry-After 90, 0: healthy

	providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aHits.Add(1)
		switch aMode.Load() {
		case 1:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"NO_AVAILABLE_MODELS"}}`))
		case 2:
			w.Header().Set("Retry-After", "90")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"code":"rate_limit_exceeded"}}`))
		default:
			writeSuccessSSEStream(w, "A healthy")
		}
	}))
	defer providerA.Close()

	providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bHits.Add(1)
		writeSuccessSSEStream(w, "B serving")
	}))
	defer providerB.Close()

	// consecutive_failures 故意设为 5，验证 trip_immediately 与 429 Retry-After 均只需 1 次失败即刻 Open。
	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
routing:
  strategy: "ordered"
circuit_breaker:
  consecutive_failures: 5
  base_cooldown: 60s
  max_cooldown: 300s
error_rules:
  - name: "upstream-no-available-models"
    priority: 10
    status_codes: [400]
    body_patterns: ["NO_AVAILABLE_MODELS"]
    action: "RETRY_SWITCH_PROVIDER_HARD"
    trip_immediately: true
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["model-a", "upstream-x"]
    model_mapping:
      "model-a": "upstream-x"
  - id: "provider-b"
    tier: 1
    base_url: %q
    models: ["model-a", "upstream-x"]
`, providerA.URL, providerB.URL))

	var nowMu sync.Mutex
	curNow := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	h.sched.SetNowFunc(func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return curNow
	})

	// 1. 请求别名 model-a，A 返回 1 次 400 NO_AVAILABLE_MODELS -> trip_immediately 立即熔断物理键 (provider-a, upstream-x)。
	aMode.Store(1)
	resp, _, err := h.postResponses(context.Background(), map[string]any{
		"model": "model-a", "stream": true, "input": "ping",
	}, nil)
	if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("X-Continuity-Provider") != "provider-b" {
		t.Fatalf("切 B 失败: err=%v", err)
	}
	stA, ok := findStatus(h.getAdminStatus(t), "provider-a", "upstream-x")
	if !ok || stA.BreakerState != "open" {
		t.Fatalf("1 次 trip_immediately 后物理键 (provider-a, upstream-x) 应立即进入 open, 实际 %+v", stA)
	}

	// 2. T9 验证：立即用原生模型名 upstream-x 请求 -> 共享同一物理熔断器，0 次撞击 A，直接命中 B！
	aHits.Store(0)
	respNative, _, err := h.postResponses(context.Background(), map[string]any{
		"model": "upstream-x", "stream": true, "input": "ping",
	}, nil)
	if err != nil || respNative.StatusCode != http.StatusOK || aHits.Load() != 0 {
		t.Fatalf("原生 upstream-x 应感知物理熔断 0 次撞击 A, 实际 aHits=%d", aHits.Load())
	}

	// 3. 重置 A 后测试 429 Retry-After: 90 -> 冷却应 >= 90s（75s 时仍跳过 A，91s 时放行探针）。
	h.sched.ResetProvider("provider-a")
	aMode.Store(2)
	resp429, _, err := h.postResponses(context.Background(), map[string]any{
		"model": "upstream-x", "stream": true, "input": "ping",
	}, nil)
	if err != nil || resp429.StatusCode != http.StatusOK {
		t.Fatalf("429 切 B 失败: err=%v", err)
	}

	nowMu.Lock()
	curNow = curNow.Add(75 * time.Second)
	nowMu.Unlock()
	aHits.Store(0)
	_, _, _ = h.postResponses(context.Background(), map[string]any{
		"model": "upstream-x", "stream": true, "input": "ping",
	}, nil)
	if aHits.Load() != 0 {
		t.Fatalf("Retry-After 90s 未满（75s）时 A 不应被探活, 实际 aHits=%d", aHits.Load())
	}

	nowMu.Lock()
	curNow = curNow.Add(16 * time.Second) // 累计 91s
	nowMu.Unlock()
	aMode.Store(0)
	respRec, _, err := h.postResponses(context.Background(), map[string]any{
		"model": "upstream-x", "stream": true, "input": "ping",
	}, nil)
	if err != nil || respRec.Header.Get("X-Continuity-Provider") != "provider-a" || aHits.Load() != 1 {
		t.Fatalf("91s 到期后应探活恢复 provider-a: provider=%q aHits=%d", respRec.Header.Get("X-Continuity-Provider"), aHits.Load())
	}
}

// T10: 客户端主动断开连接（context.Canceled），网关立刻取消上游且绝不增加失败计数。
func TestT10_ClientCancelDoesNotPenalizeBreaker(t *testing.T) {
	upstreamStarted := make(chan struct{}, 1)
	upstreamCanceled := make(chan struct{}, 1)

	providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEEvent(w, flusher, "response.created", `{"type":"response.created"}`)
		upstreamStarted <- struct{}{}
		select {
		case <-r.Context().Done():
			upstreamCanceled <- struct{}{}
		case <-time.After(3 * time.Second):
		}
	}))
	defer providerA.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
`, providerA.URL))

	ctx, cancel := context.WithCancel(context.Background())
	doneCh := make(chan error, 1)
	go func() {
		_, _, err := h.postResponses(ctx, map[string]any{
			"model":  "m1",
			"stream": true,
			"input":  []any{map[string]any{"type": "message", "role": "user", "content": "think"}},
		}, nil)
		doneCh <- err
	}()

	select {
	case <-upstreamStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("上游未收到请求")
	}
	cancel()
	<-doneCh

	select {
	case <-upstreamCanceled:
	case <-time.After(1 * time.Second):
		t.Fatal("客户端取消后应立即传播取消信号到上游")
	}

	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		stA, ok := findStatus(h.getAdminStatus(t), "provider-a", "m1")
		if ok && stA.Inflight == 0 {
			if stA.HardFailures != 0 || stA.ConsecutiveFailures != 0 || stA.BreakerState != "closed" {
				t.Fatalf("客户端取消绝不能增加失败计数或触发熔断: %+v", stA)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("客户端取消后 inflight 槽位未归还")
}

// T11: 上游返回真实客户端不可恢复报错（context_length_exceeded，含 HTTP 400 与 HTTP 200 SSE response.failed），
// 不重试、不切商、不罚熔断、以清晰的 HTTP 400 JSON 透传给客户端。
func TestT11_ClientUnrecoverablePassthroughHTTP400AndSSE(t *testing.T) {
	t.Run("HTTP400", func(t *testing.T) {
		var aHits, bHits atomic.Int32
		origErr := `{"error":{"type":"invalid_request_error","code":"context_length_exceeded","message":"Input exceeds context window"}}`

		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			aHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(origErr))
		}))
		defer providerA.Close()

		providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			bHits.Add(1)
			writeSuccessSSEStream(w, "should never be called")
		}))
		defer providerB.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
routing:
  strategy: "ordered"
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
  - id: "provider-b"
    tier: 1
    base_url: %q
    models: ["m1"]
`, providerA.URL, providerB.URL))

		resp, body, err := h.postResponses(context.Background(), map[string]any{
			"model":  "m1",
			"stream": true,
			"input":  []any{map[string]any{"type": "message", "role": "user", "content": "huge"}},
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusBadRequest || string(body) != origErr {
			t.Fatalf("应原样透传 400 错误体: status=%d body=%s", resp.StatusCode, string(body))
		}
		if aHits.Load() != 1 || bHits.Load() != 0 {
			t.Fatalf("客户端错误不应重试或切商: A=%d B=%d", aHits.Load(), bHits.Load())
		}
		stA, _ := findStatus(h.getAdminStatus(t), "provider-a", "m1")
		if stA.HardFailures != 0 || stA.ConsecutiveFailures != 0 {
			t.Fatalf("客户端错误不应计入熔断器失败: %+v", stA)
		}
	})

	t.Run("SSE200ResponseFailedUnwrappedTo400JSON", func(t *testing.T) {
		var aHits, bHits atomic.Int32
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			aHits.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)
			writeSSEEvent(w, flusher, "response.created", `{"type":"response.created"}`)
			writeSSEEvent(w, flusher, "response.failed", `{"type":"response.failed","response":{"status":"failed","error":{"code":"context_length_exceeded","message":"too many tokens"}}}`)
		}))
		defer providerA.Close()

		providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			bHits.Add(1)
			writeSuccessSSEStream(w, "never")
		}))
		defer providerB.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
routing:
  strategy: "ordered"
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1"]
  - id: "provider-b"
    tier: 1
    base_url: %q
    models: ["m1"]
`, providerA.URL, providerB.URL))

		resp, body, err := h.postResponses(context.Background(), map[string]any{
			"model": "m1", "stream": true, "input": "huge",
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(resp.Header.Get("Content-Type"), "application/json") {
			t.Fatalf("SSE 流内客户端错误应规范化为 HTTP 400 application/json, 实际 status=%d ct=%q",
				resp.StatusCode, resp.Header.Get("Content-Type"))
		}
		if !strings.Contains(string(body), `"context_length_exceeded"`) || bHits.Load() != 0 {
			t.Fatalf("错误体未包含 context_length_exceeded 或误切商: body=%s bHits=%d", string(body), bHits.Load())
		}
	})
}

// 管理面与回归边界验证：/v1/responses/compact 跨商密文剥离、max_provider_switches 精确计数、
// allow_cross_tier_fallback: false 防降级、畸形 /groups//... 404、/metrics、reset 与 reload。
func TestEndpointsCompactHealingSwitchLimitsAndHotReload(t *testing.T) {
	var bSawStaleCipher atomic.Bool

	providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":"SERVICE_PAUSED"}}`))
	}))
	defer providerA.Close()

	providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if bytes.Contains(raw, []byte("cipher_from_a")) {
			bSawStaleCipher.Store(true)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"invalid_encrypted_content"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/responses/compact" {
			_, _ = w.Write([]byte(`{"id":"cmp_ok","output":[{"type":"message","role":"developer","content":"compacted"}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"id":"resp_ok","status":"completed","output_text":"ok"}`))
	}))
	defer providerB.Close()

	providerC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer providerC.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
routing:
  strategy: "ordered"
  max_provider_switches: 1
circuit_breaker:
  consecutive_failures: 1
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1", "m2"]
  - id: "provider-b"
    tier: 1
    base_url: %q
    models: ["m1", "m3"]
  - id: "provider-c"
    tier: 2
    base_url: %q
    models: ["m1"]
`, providerA.URL, providerB.URL, providerC.URL))

	// 1. /healthz
	resp, err := http.Get(h.server.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz 失败: err=%v status=%v", err, resp)
	}
	_ = resp.Body.Close()

	// 2. 畸形 /groups//v1/models 必须返回 404，绝不能静默落入默认分组
	reqBadGroup, _ := http.NewRequest(http.MethodGet, h.server.URL+"/groups//v1/models", nil)
	reqBadGroup.Header.Set("Authorization", "Bearer test-key")
	respBadGroup, err := http.DefaultClient.Do(reqBadGroup)
	if err != nil || respBadGroup.StatusCode != http.StatusNotFound {
		t.Fatalf("空 group_id 路径应返回 404, 实际 err=%v status=%v", err, respBadGroup)
	}
	_ = respBadGroup.Body.Close()

	// 3. 预设会话归属在 provider-a，随后调用 /v1/responses/compact（携带旧商 encrypted_content 且历史超过 100 轮）：
	// A 故障切 B 时，/v1/responses/compact 必须同样事前剥离旧商密文且不受常规 max_turns 阻断！
	_ = h.store.Upsert(context.Background(), "default:sess-cmp", func(st *store.SessionState) {
		st.LastProviderID = "provider-a"
	})
	cmpPayload := `{"model":"m1","prompt_cache_key":"sess-cmp","input":[{"type":"message","role":"user","content":"hi"},{"type":"reasoning","encrypted_content":"cipher_from_a"}]}`
	reqCmp, _ := http.NewRequest(http.MethodPost, h.server.URL+"/v1/responses/compact", strings.NewReader(cmpPayload))
	reqCmp.Header.Set("Authorization", "Bearer test-key")
	respCmp, err := http.DefaultClient.Do(reqCmp)
	if err != nil || respCmp.StatusCode != http.StatusOK || bSawStaleCipher.Load() {
		t.Fatalf("/v1/responses/compact 跨商密文剥离切商失败: err=%v status=%v sawCipher=%v", err, respCmp, bSawStaleCipher.Load())
	}
	_ = respCmp.Body.Close()

	// 4. provider-a 已触发熔断 -> 通过 /admin/v1/providers/provider-a/reset 重置
	stA, _ := findStatus(h.getAdminStatus(t), "provider-a", "m1")
	if stA.BreakerState != "open" {
		t.Fatalf("期望 provider-a 为 open, 实际 %s", stA.BreakerState)
	}
	reqReset, _ := http.NewRequest(http.MethodPost, h.server.URL+"/admin/v1/providers/provider-a/reset", nil)
	reqReset.Header.Set("Authorization", "Bearer admin-key")
	respReset, err := http.DefaultClient.Do(reqReset)
	if err != nil || respReset.StatusCode != http.StatusOK {
		t.Fatalf("reset 接口失败: err=%v", err)
	}
	_ = respReset.Body.Close()

	// 触发一次成功请求与一次改写以生成完整 Prometheus 指标集。
	_, _, _ = h.postResponses(context.Background(), map[string]any{
		"model": "m1", "stream": false, "prompt_cache_key": "sess-cmp",
		"input": []any{
			map[string]any{"type": "message", "role": "user", "content": "hi"},
			map[string]any{"type": "reasoning", "encrypted_content": "cipher_from_a"},
		},
	}, nil)

	// 5. /metrics 验证 Prometheus 核心指标名
	respMet, err := http.Get(h.server.URL + "/metrics")
	if err != nil || respMet.StatusCode != http.StatusOK {
		t.Fatalf("/metrics 失败: %v", err)
	}
	metBytes, _ := io.ReadAll(respMet.Body)
	_ = respMet.Body.Close()
	metText := string(metBytes)
	for _, metricName := range []string{
		"continuity_requests_total",
		"continuity_staging_aborts_total",
		"continuity_mutations_total",
		"continuity_breaker_state",
		"continuity_ttft_seconds",
		"continuity_staging_duration_seconds",
	} {
		if !strings.Contains(metText, metricName) {
			t.Fatalf("/metrics 缺少核心指标 %s", metricName)
		}
	}

	// 6. /admin/v1/reload 原子热重载配置（验证 allow_cross_tier_fallback: false 在 Tier 1 熔断时严格拒绝滑落 Tier 2）
	updatedCfg := fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
routing:
  strategy: "ordered"
  allow_cross_tier_fallback: false
circuit_breaker:
  consecutive_failures: 1
providers:
  - id: "provider-a"
    tier: 1
    base_url: %q
    models: ["m1", "m4"]
  - id: "provider-b"
    tier: 2
    base_url: %q
    models: ["m1", "m4"]
`, providerA.URL, providerB.URL)
	if err := os.WriteFile(h.cfgPath, []byte(updatedCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	reqReload, _ := http.NewRequest(http.MethodPost, h.server.URL+"/admin/v1/reload", nil)
	reqReload.Header.Set("Authorization", "Bearer admin-key")
	respReload, err := http.DefaultClient.Do(reqReload)
	if err != nil || respReload.StatusCode != http.StatusOK {
		t.Fatalf("热重载失败: err=%v status=%v", err, respReload)
	}
	_ = respReload.Body.Close()

	// 第 1 次请求 m4：Tier 1 provider-a 失败并熔断，因 allow_cross_tier_fallback: false 绝不降级到 Tier 2 provider-b。
	respNoFallback1, _, err := h.postResponses(context.Background(), map[string]any{
		"model": "m4", "stream": false, "input": "test",
	}, nil)
	if err != nil || respNoFallback1.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("allow_cross_tier_fallback=false 时不应降级到 Tier 2: err=%v status=%d", err, respNoFallback1.StatusCode)
	}
	// 第 2 次请求 m4（此时 Tier 1 已处于 Open 熔断态）：依然严格禁止滑落到 Tier 2！
	respNoFallback2, _, err := h.postResponses(context.Background(), map[string]any{
		"model": "m4", "stream": false, "input": "test",
	}, nil)
	if err != nil || respNoFallback2.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("Tier 1 处于 Open 态时 allow_cross_tier_fallback=false 仍必须禁止滑落 Tier 2: status=%d", respNoFallback2.StatusCode)
	}
}
