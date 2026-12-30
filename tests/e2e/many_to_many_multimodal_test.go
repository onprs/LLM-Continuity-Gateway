package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// M4-T1: 多对多编排（M 个物理 Provider ↔ N 个逻辑出口 Group）：
// 1. 同一物理提供商在 group-cheap 中为 tier 1，在 group-premium 中为 tier 2；
// 2. 当共享提供商在 group-cheap 触发熔断进入 Open 后，group-premium 立刻共享熔断状态直接跳过它（0 次撞击）。
func TestM4_T1_ManyToManyGroupsAndSharedBreaker(t *testing.T) {
	var sharedHits, premiumHits, backupHits atomic.Int32
	var sharedFail atomic.Bool

	sharedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sharedHits.Add(1)
		if sharedFail.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"code":"SERVICE_PAUSED"}}`))
			return
		}
		writeSuccessSSEStream(w, "from shared provider")
	}))
	defer sharedSrv.Close()

	premiumSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		premiumHits.Add(1)
		writeSuccessSSEStream(w, "from premium provider")
	}))
	defer premiumSrv.Close()

	backupSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backupHits.Add(1)
		writeSuccessSSEStream(w, "from backup provider")
	}))
	defer backupSrv.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
  admin_api_key: "admin-key"
circuit_breaker:
  consecutive_failures: 2
  base_cooldown: 60s
providers:
  - id: "p-shared"
    base_url: %q
    models: ["m1"]
  - id: "p-premium"
    base_url: %q
    models: ["m1"]
  - id: "p-backup"
    base_url: %q
    models: ["m1"]
groups:
  - id: "cheap"
    default: true
    routing:
      strategy: "ordered"
    members:
      - provider: "p-shared"
        tier: 1
      - provider: "p-backup"
        tier: 2
  - id: "premium"
    routing:
      strategy: "ordered"
    members:
      - provider: "p-premium"
        tier: 1
      - provider: "p-shared"
        tier: 2
  - id: "shared-only-fallback"
    routing:
      strategy: "ordered"
    members:
      - provider: "p-shared"
        tier: 1
      - provider: "p-premium"
        tier: 2
`, sharedSrv.URL, premiumSrv.URL, backupSrv.URL))

	reqBody := map[string]any{
		"model":  "m1",
		"stream": true,
		"input":  "ping",
	}

	// cheap 出口（及默认 /v1/responses）首命中 tier 1 的 p-shared。
	r1, _, err := h.postEndpoint(context.Background(), "/groups/cheap/v1/responses", reqBody, nil)
	if err != nil || r1.StatusCode != http.StatusOK || r1.Header.Get("X-Continuity-Provider") != "p-shared" || r1.Header.Get("X-Continuity-Group") != "cheap" {
		t.Fatalf("cheap 分组应命中 p-shared: err=%v provider=%q group=%q", err, r1.Header.Get("X-Continuity-Provider"), r1.Header.Get("X-Continuity-Group"))
	}

	// premium 出口首命中 tier 1 的 p-premium（同模型、不同出口策略）。
	r2, _, err := h.postEndpoint(context.Background(), "/groups/premium/v1/responses", reqBody, nil)
	if err != nil || r2.StatusCode != http.StatusOK || r2.Header.Get("X-Continuity-Provider") != "p-premium" || r2.Header.Get("X-Continuity-Group") != "premium" {
		t.Fatalf("premium 分组应命中 p-premium: err=%v provider=%q group=%q", err, r2.Header.Get("X-Continuity-Provider"), r2.Header.Get("X-Continuity-Group"))
	}

	// 在 cheap 出口连续触发 2 次故障使物理节点 p-shared 进入 Open 熔断态。
	sharedFail.Store(true)
	for i := 0; i < 2; i++ {
		resp, _, err := h.postEndpoint(context.Background(), "/groups/cheap/v1/responses", reqBody, nil)
		if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("X-Continuity-Provider") != "p-backup" {
			t.Fatalf("cheap 故障应切到 p-backup: err=%v provider=%q", err, resp.Header.Get("X-Continuity-Provider"))
		}
	}

	// 立即访问另一个复用 p-shared 作为 tier 1 的分组 shared-only-fallback：
	// 必须全局共享熔断状态，0 次撞击 p-shared，直接落到 tier 2 的 p-premium！
	hitsBefore := sharedHits.Load()
	r3, _, err := h.postEndpoint(context.Background(), "/groups/shared-only-fallback/v1/responses", reqBody, nil)
	if err != nil || r3.StatusCode != http.StatusOK || r3.Header.Get("X-Continuity-Provider") != "p-premium" {
		t.Fatalf("其他分组应共享 p-shared 熔断状态直接走 p-premium: err=%v provider=%q", err, r3.Header.Get("X-Continuity-Provider"))
	}
	if sharedHits.Load() != hitsBefore {
		t.Fatalf("熔断后的物理提供商不应在另一分组被再次撞击: before=%d after=%d", hitsBefore, sharedHits.Load())
	}
}

// M4-T2: 路由生图能力（JSON /v1/images/generations HTTP 200 业务错切商 + path_mapping；
// Multipart /v1/images/edits 表单二进制文件原样保留并支持 model_mapping 重写）。
func TestM4_T2_ImageGenerationAndMultipartEdits(t *testing.T) {
	imgVendorA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 模拟部分生图中转商 HTTP 200 返回业务错误 JSON。
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"code":5001,"error":"UPSTREAM_GPU_BUSY","message":"all gpu workers busy"}`))
	}))
	defer imgVendorA.Close()

	var sawMappedPath atomic.Value
	var sawMappedModel atomic.Value
	var sawBinaryFile atomic.Bool

	imgVendorB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawMappedPath.Store(r.URL.Path)
		if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
			if err := r.ParseMultipartForm(8 << 20); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			sawMappedModel.Store(r.FormValue("model"))
			file, _, err := r.FormFile("image")
			if err == nil {
				data, _ := io.ReadAll(file)
				_ = file.Close()
				if bytes.Equal(data, []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0xAA, 0xBB}) {
					sawBinaryFile.Store(true)
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"created":1700000000,"data":[{"b64_json":"ZWRpdGVk"}]}`))
			return
		}

		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		sawMappedModel.Store(fmt.Sprint(body["model"]))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"created":1700000000,"data":[{"b64_json":"aW1hZ2Utb2s="}]}`))
	}))
	defer imgVendorB.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
error_rules:
  - name: "gpu-busy-http200"
    priority: 5
    status_codes: [200]
    body_patterns: ["UPSTREAM_GPU_BUSY"]
    action: "RETRY_SWITCH_PROVIDER_HARD"
providers:
  - id: "img-a"
    base_url: %q
    protocols: ["generic_http"]
    models: ["flux-pro", "*"]
  - id: "img-b"
    base_url: %q
    protocols: ["generic_http"]
    models: ["flux-pro", "*"]
groups:
  - id: "image-gen"
    adapter: "generic_http"
    routing:
      strategy: "ordered"
    members:
      - provider: "img-a"
        tier: 1
      - provider: "img-b"
        tier: 2
        model_mapping:
          "flux-pro": "vendor-b-flux-v2"
        path_mapping:
          "/v1/images/generations": "/api/v2/draw"
          "/v1/images/edits": "/api/v2/inpaint"
`, imgVendorA.URL, imgVendorB.URL))

	// 1. JSON 生图：A 返 HTTP 200 UPSTREAM_GPU_BUSY -> 拦截无损切 B，带模型映射与路径重写。
	resp, body, err := h.postEndpoint(context.Background(), "/groups/image-gen/v1/images/generations", map[string]any{
		"model":  "flux-pro",
		"prompt": "a cyber cat",
		"size":   "1024x1024",
	}, nil)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("JSON 生图切商失败: err=%v status=%d body=%s", err, resp.StatusCode, string(body))
	}
	if resp.Header.Get("X-Continuity-Provider") != "img-b" || !strings.Contains(string(body), "aW1hZ2Utb2s=") {
		t.Fatalf("生图结果应来自 img-b: provider=%q body=%s", resp.Header.Get("X-Continuity-Provider"), string(body))
	}
	if sawMappedPath.Load() != "/api/v2/draw" || sawMappedModel.Load() != "vendor-b-flux-v2" {
		t.Fatalf("路径或模型映射未生效: path=%v model=%v", sawMappedPath.Load(), sawMappedModel.Load())
	}

	// 2. Multipart 图生图 / 编辑：验证二进制文件无损保留 + 表单 model 字段自动重写。
	var mpBuf bytes.Buffer
	mw := multipart.NewWriter(&mpBuf)
	_ = mw.WriteField("model", "flux-pro")
	_ = mw.WriteField("prompt", "add sunglasses")
	fw, _ := mw.CreateFormFile("image", "cat.png")
	_, _ = fw.Write([]byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0xAA, 0xBB})
	_ = mw.Close()

	req, _ := http.NewRequest(http.MethodPost, h.server.URL+"/groups/image-gen/v1/images/edits", &mpBuf)
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()

	if resp2.StatusCode != http.StatusOK || !strings.Contains(string(body2), "ZWRpdGVk") {
		t.Fatalf("Multipart 生图编辑失败: status=%d body=%s", resp2.StatusCode, string(body2))
	}
	if sawMappedPath.Load() != "/api/v2/inpaint" || sawMappedModel.Load() != "vendor-b-flux-v2" || !sawBinaryFile.Load() {
		t.Fatalf("Multipart 转发字段或二进制文件未完整保留: path=%v model=%v bin=%v",
			sawMappedPath.Load(), sawMappedModel.Load(), sawBinaryFile.Load())
	}
}

// M4-T3: 路由语音生成（/v1/audio/speech 返回流式二进制 audio/mpeg）：
// 上游 A 返回 200 audio/mpeg 但 0 字节提前 EOF -> 首有效块暂存截获 -> 无损切到上游 B 流式返回完整音频字节。
func TestM4_T3_SpeechBinaryStreamStagingAndFailover(t *testing.T) {
	ttsA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 模拟上游秒回 200 audio/mpeg 但 0 字节直接断流。
		w.Header().Set("Content-Type", "audio/mpeg")
		w.WriteHeader(http.StatusOK)
	}))
	defer ttsA.Close()

	expectedAudio := append([]byte("ID3\x03\x00"), bytes.Repeat([]byte{0xFF, 0xFB, 0x90, 0x00}, 64)...)
	ttsB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		// 分两段流式输出音频字节，模拟实时 TTS 流。
		_, _ = w.Write(expectedAudio[:32])
		if flusher != nil {
			flusher.Flush()
		}
		time.Sleep(15 * time.Millisecond)
		_, _ = w.Write(expectedAudio[32:])
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer ttsB.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys: ["test-key"]
providers:
  - id: "tts-a"
    base_url: %q
    protocols: ["generic_http"]
    models: ["tts-hd"]
  - id: "tts-b"
    base_url: %q
    protocols: ["generic_http"]
    models: ["tts-hd"]
groups:
  - id: "tts"
    adapter: "generic_http"
    routing:
      strategy: "ordered"
    staging:
      first_semantic_timeout:
        default: 2s
    members:
      - provider: "tts-a"
        tier: 1
      - provider: "tts-b"
        tier: 2
`, ttsA.URL, ttsB.URL))

	resp, body, err := h.postEndpoint(context.Background(), "/groups/tts/v1/audio/speech", map[string]any{
		"model": "tts-hd",
		"voice": "alloy",
		"input": "hello voice gateway",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Continuity-Provider") != "tts-b" {
		t.Fatalf("空音频流应无损切到 tts-b: status=%d provider=%q", resp.StatusCode, resp.Header.Get("X-Continuity-Provider"))
	}
	if !strings.Contains(resp.Header.Get("Content-Type"), "audio/mpeg") || !bytes.Equal(body, expectedAudio) {
		t.Fatalf("音频流内容不完整: ct=%q len=%d want=%d", resp.Header.Get("Content-Type"), len(body), len(expectedAudio))
	}
}

// M4-T4 & M4-T5: 自定义决策服务（model_field: "policy"、GET Query 透传、auth_header: none）
// 以及 API Key 分组权限控制与分组专属 /v1/models 目录。
func TestM4_T4_T5_CustomDecisionServiceAndKeyPermissions(t *testing.T) {
	var sawQuery atomic.Value
	var sawAuthHeader atomic.Value

	decisionA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"engine restarting"}`))
	}))
	defer decisionA.Close()

	decisionB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawQuery.Store(r.URL.RawQuery)
		sawAuthHeader.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"task_id":"t-42","status":"completed","decision":"approve"}`))
			return
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		_, _ = fmt.Fprintf(w, `{"decision":"allow","policy":%q}`, req["policy"])
	}))
	defer decisionB.Close()

	h := newTestHarness(t, fmt.Sprintf(`
auth:
  api_keys:
    - key: "decision-key"
      default_group: "decision"
      allowed_groups: ["decision"]
    - key: "all-key"
      allowed_groups: ["*"]
providers:
  - id: "dec-a"
    base_url: %q
    auth_header: "none"
    protocols: ["generic_http"]
    models: ["risk-v2", "*"]
  - id: "dec-b"
    base_url: %q
    auth_header: "none"
    protocols: ["generic_http"]
    models: ["risk-v2", "*"]
groups:
  - id: "decision"
    adapter: "generic_http"
    model_field: "policy"
    routing:
      strategy: "ordered"
    members:
      - provider: "dec-a"
        tier: 1
      - provider: "dec-b"
        tier: 2
        model_mapping:
          "risk-v2": "risk-v2-prod"
  - id: "other-group"
    members:
      - provider: "dec-b"
        tier: 1
        models: ["only-in-other"]
`, decisionA.URL, decisionB.URL))

	// 1. 使用受限 decision-key 不带路径前缀直接请求 /v1/decide -> 自动命中其 default_group="decision" 并完成故障切换与 policy 字段映射。
	reqPost, _ := http.NewRequest(http.MethodPost, h.server.URL+"/v1/decide", strings.NewReader(`{"policy":"risk-v2","score":0.95}`))
	reqPost.Header.Set("Authorization", "Bearer decision-key")
	reqPost.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(reqPost)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"risk-v2-prod"`) {
		t.Fatalf("决策路由失败: status=%d body=%s", resp.StatusCode, string(body))
	}
	if sawAuthHeader.Load() != "" {
		t.Fatalf("auth_header=none 时不应向上游发送 Authorization 头: %v", sawAuthHeader.Load())
	}

	// 2. 支持 GET 任务查询与 Query String 完整透传。
	reqGet, _ := http.NewRequest(http.MethodGet, h.server.URL+"/groups/decision/v1/tasks/t-42?verbose=true", nil)
	reqGet.Header.Set("Authorization", "Bearer decision-key")
	respGet, err := http.DefaultClient.Do(reqGet)
	if err != nil {
		t.Fatal(err)
	}
	bodyGet, _ := io.ReadAll(respGet.Body)
	_ = respGet.Body.Close()
	if respGet.StatusCode != http.StatusOK || !strings.Contains(string(bodyGet), `"approve"`) || sawQuery.Load() != "verbose=true" {
		t.Fatalf("GET 决策任务查询失败: status=%d query=%v body=%s", respGet.StatusCode, sawQuery.Load(), string(bodyGet))
	}

	// 3. 权限隔离：decision-key 访问未授权的 other-group 必须被 403 拒绝。
	reqDenied, _ := http.NewRequest(http.MethodGet, h.server.URL+"/groups/other-group/v1/models", nil)
	reqDenied.Header.Set("Authorization", "Bearer decision-key")
	respDenied, err := http.DefaultClient.Do(reqDenied)
	if err != nil {
		t.Fatal(err)
	}
	_ = respDenied.Body.Close()
	if respDenied.StatusCode != http.StatusForbidden {
		t.Fatalf("受限 Key 访问未授权分组应返回 403, 实际 %d", respDenied.StatusCode)
	}

	// 4. 分组专属 /v1/models 目录：all-key 查 other-group 仅返回 only-in-other。
	reqModels, _ := http.NewRequest(http.MethodGet, h.server.URL+"/groups/other-group/v1/models", nil)
	reqModels.Header.Set("Authorization", "Bearer all-key")
	respModels, err := http.DefaultClient.Do(reqModels)
	if err != nil {
		t.Fatal(err)
	}
	modelsBody, _ := io.ReadAll(respModels.Body)
	_ = respModels.Body.Close()
	if respModels.StatusCode != http.StatusOK || !strings.Contains(string(modelsBody), `"only-in-other"`) || strings.Contains(string(modelsBody), `"risk-v2"`) {
		t.Fatalf("分组专属模型目录隔离不正确: status=%d body=%s", respModels.StatusCode, string(modelsBody))
	}
}
