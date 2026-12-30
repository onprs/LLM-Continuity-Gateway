package e2e

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"llm-continuity-gateway/internal/inspector"
)

func (h *testHarness) postEndpoint(ctx context.Context, path string, payload any, headers map[string]string) (*http.Response, []byte, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.server.URL+path, bytes.NewReader(raw))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if h.apiKey != "" {
		if path == "/v1/messages" {
			req.Header.Set("x-api-key", h.apiKey)
		} else {
			req.Header.Set("Authorization", "Bearer "+h.apiKey)
		}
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

func writeAnthropicSuccessSSE(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	writeSSEEvent(w, flusher, "message_start", `{"type":"message_start","message":{"id":"msg_ok","role":"assistant"}}`)
	writeSSEEvent(w, flusher, "content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`)
	writeSSEEvent(w, flusher, "content_block_delta", fmt.Sprintf(`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":%q}}`, text))
	writeSSEEvent(w, flusher, "content_block_stop", `{"type":"content_block_stop","index":0}`)
	writeSSEEvent(w, flusher, "message_stop", `{"type":"message_stop"}`)
}

func writeChatSuccessSSE(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	writeSSEEvent(w, flusher, "", `{"id":"chatcmpl_ok","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}`)
	writeSSEEvent(w, flusher, "", fmt.Sprintf(`{"id":"chatcmpl_ok","choices":[{"index":0,"delta":{"content":%q},"finish_reason":null}]}`, text))
	writeSSEEvent(w, flusher, "", `{"id":"chatcmpl_ok","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`)
	writeSSEEvent(w, flusher, "", `[DONE]`)
}

// M3-T1: Anthropic /v1/messages 流前 200 overloaded_error 拦截切商 + x-api-key / anthropic-version 透传补全。
func TestM3_T1_AnthropicStagingOverloadedSwitchAndHeaders(t *testing.T) {
	var aSawKey, aSawVer atomic.Bool
	providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Header.Get("x-api-key") == "key-anth-a" {
			aSawKey.Store(true)
		}
		if r.Header.Get("anthropic-version") == "2023-06-01" {
			aSawVer.Store(true)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		writeSSEEvent(w, flusher, "message_start", `{"type":"message_start","message":{"id":"msg_a"}}`)
		writeSSEEvent(w, flusher, "ping", `{"type":"ping"}`)
		writeSSEEvent(w, flusher, "error", `{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`)
	}))
	defer providerA.Close()

	providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer key-anth-b" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		writeAnthropicSuccessSSE(w, "hello from claude B")
	}))
	defer providerB.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
routing:
  strategy: "ordered"
providers:
  - id: "anth-a"
    tier: 1
    base_url: %q
    api_key: "key-anth-a"
    auth_header: "auto"
    protocols: ["messages"]
    models: ["claude-sonnet-4-5"]
  - id: "anth-b"
    tier: 1
    base_url: %q
    api_key: "key-anth-b"
    auth_header: "bearer"
    protocols: ["messages"]
    models: ["claude-sonnet-4-5"]
`, providerA.URL, providerB.URL))

	resp, body, err := h.postEndpoint(context.Background(), "/v1/messages", map[string]any{
		"model":      "claude-sonnet-4-5",
		"max_tokens": 128,
		"stream":     true,
		"messages":   []any{map[string]any{"role": "user", "content": "hi"}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Continuity-Provider") != "anth-b" {
		t.Fatalf("应无损切到 anth-b: status=%d provider=%q body=%s", resp.StatusCode, resp.Header.Get("X-Continuity-Provider"), string(body))
	}
	if !aSawKey.Load() || !aSawVer.Load() {
		t.Fatalf("Anthropic 上游未收到预期 x-api-key 或默认 anthropic-version 头: key=%v ver=%v", aSawKey.Load(), aSawVer.Load())
	}
	if strings.Contains(string(body), "overloaded_error") || !strings.Contains(string(body), "hello from claude B") {
		t.Fatalf("客户端不应看到 A 的错误帧且应收到 B 完整流: %s", string(body))
	}
}

// M3-T2: Anthropic thinking.signature 与 redacted_thinking 跨商事前剥离 + 同商 400 原地剥离与水位线记忆。
func TestM3_T2_AnthropicThinkingSignatureProactiveAndReactiveStrip(t *testing.T) {
	t.Run("ProactiveStripOnProviderSwitch", func(t *testing.T) {
		var failA atomic.Bool
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if failA.Load() {
				w.WriteHeader(529)
				_, _ = w.Write([]byte(`{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`))
				return
			}
			writeAnthropicSuccessSSE(w, "ok from A")
		}))
		defer providerA.Close()

		var bCalls atomic.Int32
		var bSawSigOrRedacted atomic.Bool
		var bSawToolUse atomic.Bool
		providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			bCalls.Add(1)
			raw, _ := io.ReadAll(r.Body)
			if bytes.Contains(raw, []byte("sig_bound_to_a")) || bytes.Contains(raw, []byte("redacted_from_a")) {
				bSawSigOrRedacted.Store(true)
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"Invalid signature in thinking block"}}`))
				return
			}
			if bytes.Contains(raw, []byte(`"tool_use"`)) {
				bSawToolUse.Store(true)
			}
			writeAnthropicSuccessSSE(w, "clean switch to B")
		}))
		defer providerB.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
routing:
  strategy: "ordered"
providers:
  - id: "anth-a"
    tier: 1
    base_url: %q
    protocols: ["messages"]
    models: ["claude-sonnet-4-5"]
  - id: "anth-b"
    tier: 1
    base_url: %q
    protocols: ["messages"]
    models: ["claude-sonnet-4-5"]
`, providerA.URL, providerB.URL))

		resp1, _, err := h.postEndpoint(context.Background(), "/v1/messages", map[string]any{
			"model":      "claude-sonnet-4-5",
			"max_tokens": 128,
			"stream":     true,
			"metadata":   map[string]any{"user_id": "sess-anth-t2"},
			"messages":   []any{map[string]any{"role": "user", "content": "round 1"}},
		}, nil)
		if err != nil || resp1.StatusCode != http.StatusOK {
			t.Fatalf("首轮失败: err=%v", err)
		}

		failA.Store(true)
		resp2, body2, err := h.postEndpoint(context.Background(), "/v1/messages", map[string]any{
			"model":      "claude-sonnet-4-5",
			"max_tokens": 128,
			"stream":     true,
			"metadata":   map[string]any{"user_id": "sess-anth-t2"},
			"messages": []any{
				map[string]any{"role": "user", "content": "run ls"},
				map[string]any{
					"role": "assistant",
					"content": []any{
						map[string]any{"type": "thinking", "thinking": "hmm", "signature": "sig_bound_to_a"},
						map[string]any{"type": "redacted_thinking", "data": "redacted_from_a"},
						map[string]any{"type": "tool_use", "id": "tu_1", "name": "ls", "input": map[string]any{}},
					},
				},
				map[string]any{
					"role": "user",
					"content": []any{
						map[string]any{"type": "tool_result", "tool_use_id": "tu_1", "content": "README.md"},
					},
				},
			},
		}, nil)
		if err != nil || resp2.StatusCode != http.StatusOK || !strings.Contains(string(body2), "clean switch to B") {
			t.Fatalf("跨商切换失败: err=%v status=%d body=%s", err, resp2.StatusCode, string(body2))
		}
		if bCalls.Load() != 1 || bSawSigOrRedacted.Load() || !bSawToolUse.Load() {
			t.Fatalf("期望一次命中 B 且剥离签名同时保留 tool_use: calls=%d sawSig=%v sawTool=%v", bCalls.Load(), bSawSigOrRedacted.Load(), bSawToolUse.Load())
		}
		if got := resp2.Header.Get("X-Continuity-Action"); !strings.Contains(got, "strip-thinking-signature") {
			t.Fatalf("期望诊断头包含 strip-thinking-signature, 实际 %q", got)
		}
	})

	t.Run("ReactiveSameProvider400AndWatermark", func(t *testing.T) {
		var calls atomic.Int32
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			raw, _ := io.ReadAll(r.Body)
			if bytes.Contains(raw, []byte("stale_sig_1")) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"Invalid signature in thinking block"}}`))
				return
			}
			writeAnthropicSuccessSSE(w, "same provider healed")
		}))
		defer providerA.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
providers:
  - id: "anth-a"
    tier: 1
    base_url: %q
    protocols: ["messages"]
    models: ["claude-sonnet-4-5"]
`, providerA.URL))

		payload := map[string]any{
			"model":      "claude-sonnet-4-5",
			"max_tokens": 128,
			"stream":     true,
			"metadata":   map[string]any{"user_id": "sess-anth-reactive"},
			"messages": []any{
				map[string]any{"role": "user", "content": "q1"},
				map[string]any{
					"role": "assistant",
					"content": []any{
						map[string]any{"type": "thinking", "thinking": "old thought", "signature": "stale_sig_1"},
						map[string]any{"type": "text", "text": "a1"},
					},
				},
				map[string]any{"role": "user", "content": "q2"},
			},
		}

		resp1, _, err := h.postEndpoint(context.Background(), "/v1/messages", payload, nil)
		if err != nil || resp1.StatusCode != http.StatusOK || calls.Load() != 2 {
			t.Fatalf("原地自愈失败: err=%v status=%d calls=%d", err, resp1.StatusCode, calls.Load())
		}
		stA, _ := findStatus(h.getAdminStatus(t), "anth-a", "claude-sonnet-4-5")
		if stA.HardFailures != 0 || stA.BreakerState != "closed" {
			t.Fatalf("签名自愈不应惩罚熔断器: %+v", stA)
		}

		calls.Store(0)
		resp2, _, err := h.postEndpoint(context.Background(), "/v1/messages", payload, nil)
		if err != nil || resp2.StatusCode != http.StatusOK || calls.Load() != 1 {
			t.Fatalf("水位线预剥离未生效: err=%v status=%d calls=%d", err, resp2.StatusCode, calls.Load())
		}
	})
}

// M3-T3: Anthropic base64 大图自适应压缩与缓存复用 + 全池限轮时零历史截断返回 Anthropic 标准 400 错误结构。
func TestM3_T3_AnthropicImageCompressionAndTurnLimitPassthrough(t *testing.T) {
	largeDataURL, _ := makeLargeNoisyPNGDataURL(t, 1100*1024)
	largeB64 := strings.TrimPrefix(largeDataURL, "data:image/png;base64,")

	var sawImgBytes atomic.Int64
	var sawMediaType atomic.Value
	var sawValidJPEG atomic.Bool
	var sawTurnCount atomic.Int32

	providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		feat, _ := inspector.InspectMessages(raw, nil, "grouped_turns")
		sawImgBytes.Store(feat.MaxImageBytes)
		sawTurnCount.Store(int32(feat.TurnCount))

		var body struct {
			Messages []json.RawMessage `json:"messages"`
		}
		_ = json.Unmarshal(raw, &body)
		if bytes.Contains(raw, []byte(`"image/jpeg"`)) {
			sawMediaType.Store("image/jpeg")
			lastMsg := body.Messages[len(body.Messages)-1]
			var lm struct {
				Content []struct {
					Type   string `json:"type"`
					Source *struct {
						Data string `json:"data"`
					} `json:"source"`
				} `json:"content"`
			}
			if err := json.Unmarshal(lastMsg, &lm); err == nil {
				for _, c := range lm.Content {
					if c.Type == "image" && c.Source != nil {
						if dec, err := base64.StdEncoding.DecodeString(c.Source.Data); err == nil && len(dec) > 2 && dec[0] == 0xFF && dec[1] == 0xD8 {
							sawValidJPEG.Store(true)
						}
					}
				}
			}
		}
		if feat.MaxImageBytes > 1048576 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"image limit exceeded"}}`))
			return
		}
		writeAnthropicSuccessSSE(w, "anthropic adapted ok")
	}))
	defer providerA.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
continuity:
  turn_limit:
    enabled: true
  image_adaptation:
    enabled: true
    safety_margin_ratio: 0.95
providers:
  - id: "anth-a"
    tier: 1
    base_url: %q
    protocols: ["messages"]
    models: ["claude-sonnet-4-5"]
    capabilities:
      max_turns: 6
      max_image_bytes: 1048576
`, providerA.URL))

	// 1. 4 轮对话（未超 6 轮上限）+ >1.1MB 图片：完整保留全部 4 轮可见历史并压图成功。
	msgs := []any{
		map[string]any{"role": "user", "content": "turn 1"},
		map[string]any{"role": "assistant", "content": "reply 1"},
		map[string]any{"role": "user", "content": "turn 2"},
		map[string]any{"role": "assistant", "content": "reply 2"},
		map[string]any{"role": "user", "content": "turn 3"},
		map[string]any{"role": "assistant", "content": "reply 3"},
		map[string]any{"role": "user", "content": "turn 4"},
		map[string]any{"role": "assistant", "content": "reply 4"},
		map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "text", "text": "describe"},
				map[string]any{"type": "image", "source": map[string]any{
					"type": "base64", "media_type": "image/png", "data": largeB64,
				}},
			},
		},
	}

	reqPayload := map[string]any{
		"model":      "claude-sonnet-4-5",
		"max_tokens": 256,
		"stream":     true,
		"system":     []any{map[string]any{"type": "text", "text": "You are helpful."}},
		"messages":   msgs,
	}

	resp1, body1, err := h.postEndpoint(context.Background(), "/v1/messages", reqPayload, nil)
	if err != nil || resp1.StatusCode != http.StatusOK {
		t.Fatalf("Anthropic 压图失败: err=%v status=%d body=%s", err, resp1.StatusCode, string(body1))
	}
	if !strings.Contains(resp1.Header.Get("X-Continuity-Action"), "image-compress") || sawTurnCount.Load() != 4 {
		t.Fatalf("应压图并 100%% 保留 4 轮对话历史: action=%q turns=%d", resp1.Header.Get("X-Continuity-Action"), sawTurnCount.Load())
	}
	if sawImgBytes.Load() <= 0 || sawImgBytes.Load() >= 996147 || sawMediaType.Load() != "image/jpeg" || !sawValidJPEG.Load() {
		t.Fatalf("Anthropic 图片压缩不符合预期: bytes=%d media=%v validJPEG=%v", sawImgBytes.Load(), sawMediaType.Load(), sawValidJPEG.Load())
	}

	resp2, _, err := h.postEndpoint(context.Background(), "/v1/messages", reqPayload, nil)
	if err != nil || resp2.StatusCode != http.StatusOK {
		t.Fatalf("第 2 轮请求失败: err=%v", err)
	}
	hits, _, _ := h.san.ImageCacheStats()
	if hits < 1 {
		t.Fatalf("Anthropic 图片压缩第 2 轮应命中缓存, 实际 hits=%d", hits)
	}

	// 2. 7 轮对话（超出唯一商 6 轮上限）：严禁折叠历史，直接返回 Anthropic 规范的 400 session_turn_limit_exceeded。
	overLimitMsgs := append(append([]any(nil), msgs[:8]...),
		map[string]any{"role": "user", "content": "turn 5"},
		map[string]any{"role": "assistant", "content": "reply 5"},
		map[string]any{"role": "user", "content": "turn 6"},
		map[string]any{"role": "assistant", "content": "reply 6"},
		map[string]any{"role": "user", "content": "turn 7"},
	)
	respOver, bodyOver, err := h.postEndpoint(context.Background(), "/v1/messages", map[string]any{
		"model": "claude-sonnet-4-5", "max_tokens": 256, "stream": true, "messages": overLimitMsgs,
	}, nil)
	if err != nil || respOver.StatusCode != http.StatusBadRequest || !strings.Contains(string(bodyOver), `"type":"error"`) || !strings.Contains(string(bodyOver), "session_turn_limit_exceeded") {
		t.Fatalf("Anthropic 全池限轮应返回标准 400 error 结构: status=%d body=%s", respOver.StatusCode, string(bodyOver))
	}
}

// M3-T4 & M3-T5: OpenAI /v1/chat/completions 空 delta 首帧后流内报错切商 + 轮数纯路由跨 Tier 切无限轮商。
func TestM3_T4_T5_ChatCompletionsStagingAndPureTurnRouting(t *testing.T) {
	t.Run("StagingInterceptsEmptyDeltaThenError", func(t *testing.T) {
		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher, _ := w.(http.Flusher)
			writeSSEEvent(w, flusher, "", `{"id":"c_a","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}`)
			writeSSEEvent(w, flusher, "", `{"error":{"message":"upstream channel disconnected","type":"server_error"}}`)
		}))
		defer providerA.Close()

		providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeChatSuccessSSE(w, "chat recovered on B")
		}))
		defer providerB.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
routing:
  strategy: "ordered"
providers:
  - id: "chat-a"
    tier: 1
    base_url: %q
    protocols: ["chat_completions"]
    models: ["gpt-chat"]
  - id: "chat-b"
    tier: 1
    base_url: %q
    protocols: ["chat_completions"]
    models: ["gpt-chat"]
`, providerA.URL, providerB.URL))

		resp, body, err := h.postEndpoint(context.Background(), "/v1/chat/completions", map[string]any{
			"model":    "gpt-chat",
			"stream":   true,
			"messages": []any{map[string]any{"role": "user", "content": "hi"}},
		}, nil)
		if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("X-Continuity-Provider") != "chat-b" {
			t.Fatalf("Chat 流前切商失败: err=%v status=%d provider=%q body=%s", err, resp.StatusCode, resp.Header.Get("X-Continuity-Provider"), string(body))
		}
		if strings.Contains(string(body), "upstream channel disconnected") || !strings.Contains(string(body), "chat recovered on B") {
			t.Fatalf("Chat 响应流不应混入 A 错误帧: %s", string(body))
		}
		stA, _ := findStatus(h.getAdminStatus(t), "chat-a", "gpt-chat")
		if stA.StagingFailures != 1 {
			t.Fatalf("chat-a 应记 1 次流前失败: %+v", stA)
		}
	})

	t.Run("ChatTurnLimitPureRoutePreservesFullHistory", func(t *testing.T) {
		var aHits atomic.Int32
		var bSawFullHistory atomic.Bool

		providerA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			aHits.Add(1)
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer providerA.Close()

		providerB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			feat, _ := inspector.InspectChatCompletions(raw, nil, "grouped_turns")
			if feat.TurnCount == 5 && bytes.Contains(raw, []byte("original system prompt")) && bytes.Contains(raw, []byte("call_old")) {
				bSawFullHistory.Store(true)
			}
			writeChatSuccessSSE(w, "chat full history ok")
		}))
		defer providerB.Close()

		h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
routing:
  strategy: "ordered"
providers:
  - id: "chat-a"
    tier: 1
    base_url: %q
    protocols: ["chat_completions"]
    models: ["gpt-chat"]
    capabilities:
      max_turns: 5
  - id: "chat-b"
    tier: 2
    base_url: %q
    protocols: ["chat_completions"]
    models: ["gpt-chat"]
    capabilities:
      max_turns: 0
`, providerA.URL, providerB.URL))

		msgs := []any{
			map[string]any{"role": "system", "content": "original system prompt"},
			map[string]any{"role": "user", "content": "u1"},
			map[string]any{"role": "assistant", "content": "a1"},
			map[string]any{"role": "user", "content": "u2"},
			map[string]any{
				"role": "assistant",
				"tool_calls": []any{
					map[string]any{"id": "call_old", "type": "function", "function": map[string]any{"name": "ls", "arguments": "{}"}},
				},
			},
			map[string]any{"role": "tool", "tool_call_id": "call_old", "content": "go.mod"},
			map[string]any{"role": "assistant", "content": "a3"},
			map[string]any{"role": "user", "content": "u4"},
			map[string]any{"role": "assistant", "content": "a4"},
			map[string]any{"role": "user", "content": "u5"},
			map[string]any{"role": "assistant", "content": "a5"},
			map[string]any{"role": "user", "content": "u6"},
		}

		resp, _, err := h.postEndpoint(context.Background(), "/v1/chat/completions", map[string]any{
			"model":    "gpt-chat",
			"stream":   true,
			"messages": msgs,
		}, nil)
		if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("X-Continuity-Provider") != "chat-b" {
			t.Fatalf("Chat 轮数路由失败: err=%v status=%d provider=%q", err, resp.StatusCode, resp.Header.Get("X-Continuity-Provider"))
		}
		if aHits.Load() != 0 || !bSawFullHistory.Load() {
			t.Fatalf("应跳过限轮 chat-a 并无损保留完整对话与工具链发给 chat-b: aHits=%d full=%v",
				aHits.Load(), bSawFullHistory.Load())
		}
	})
}

// M3-T6: 同一模型名下按 protocols 严格隔离路由，三个端点互不串台。
func TestM3_T6_ProtocolIsolationRouting(t *testing.T) {
	respSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeSuccessSSEStream(w, "responses backend")
	}))
	defer respSrv.Close()

	msgSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeAnthropicSuccessSSE(w, "messages backend")
	}))
	defer msgSrv.Close()

	chatSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeChatSuccessSSE(w, "chat backend")
	}))
	defer chatSrv.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
routing:
  strategy: "ordered"
providers:
  - id: "p-responses"
    tier: 1
    base_url: %q
    protocols: ["responses"]
    models: ["shared-model"]
  - id: "p-messages"
    tier: 1
    base_url: %q
    protocols: ["messages"]
    models: ["shared-model"]
  - id: "p-chat"
    tier: 1
    base_url: %q
    protocols: ["chat_completions"]
    models: ["shared-model"]
`, respSrv.URL, msgSrv.URL, chatSrv.URL))

	r1, _, err := h.postEndpoint(context.Background(), "/v1/responses", map[string]any{
		"model": "shared-model", "stream": true, "input": "hi",
	}, nil)
	if err != nil || r1.Header.Get("X-Continuity-Provider") != "p-responses" {
		t.Fatalf("/v1/responses 应路由至 p-responses, 实际 %q (err=%v)", r1.Header.Get("X-Continuity-Provider"), err)
	}

	r2, _, err := h.postEndpoint(context.Background(), "/v1/messages", map[string]any{
		"model": "shared-model", "max_tokens": 64, "stream": true,
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	}, nil)
	if err != nil || r2.Header.Get("X-Continuity-Provider") != "p-messages" {
		t.Fatalf("/v1/messages 应路由至 p-messages, 实际 %q (err=%v)", r2.Header.Get("X-Continuity-Provider"), err)
	}

	r3, _, err := h.postEndpoint(context.Background(), "/v1/chat/completions", map[string]any{
		"model": "shared-model", "stream": true,
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	}, nil)
	if err != nil || r3.Header.Get("X-Continuity-Provider") != "p-chat" {
		t.Fatalf("/v1/chat/completions 应路由至 p-chat, 实际 %q (err=%v)", r3.Header.Get("X-Continuity-Provider"), err)
	}
}
