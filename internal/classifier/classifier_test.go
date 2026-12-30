package classifier

import (
	"net/http"
	"testing"
	"time"

	"llm-continuity-gateway/internal/config"
)

func TestClassifierCoreCases(t *testing.T) {
	refNow := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	cls := New([]config.ErrorRuleConfig{
		{
			Name:            "custom-vendor-code",
			Priority:        5,
			StatusCodes:     []int{400},
			BodyPatterns:    []string{"VENDOR_TEMP_LOCKED"},
			Action:          "RETRY_SWITCH_PROVIDER_HARD",
			TripImmediately: true,
		},
	})

	hdrRetrySecs := http.Header{}
	hdrRetrySecs.Set("Retry-After", "90")

	hdrRetryDate := http.Header{}
	hdrRetryDate.Set("Retry-After", refNow.Add(120*time.Second).Format(http.TimeFormat))

	cases := []struct {
		name       string
		in         Input
		wantAction Action
		wantImg    int64
		wantTurns  int
		wantTrip   bool
		wantRetry  time.Duration
	}{
		{
			name: "HTTP 400 invalid_encrypted_content",
			in: Input{
				HTTPStatus:   400,
				ResponseBody: []byte(`{"error":{"code":"invalid_encrypted_content","message":"The encrypted content could not be verified."}}`),
			},
			wantAction: ActionRetryMutateStripEncrypted,
		},
		{
			name: "SSE 暂存期 invalid_encrypted_content",
			in: Input{
				HTTPStatus:         200,
				SSEErrorBody:       []byte(`{"type":"response.failed","response":{"error":{"code":"invalid_encrypted_content"}}}`),
				StagingAbortReason: "response.failed",
			},
			wantAction: ActionRetryMutateStripEncrypted,
		},
		{
			name: "大图超限提取字节上限",
			in: Input{
				HTTPStatus:   400,
				ResponseBody: []byte(`{"error":{"message":"upstream rejects images larger than 1048576 bytes"}}`),
			},
			wantAction: ActionRetryMutateImageCompress,
			wantImg:    1048576,
		},
		{
			name: "大图超限支持冒号分隔单位",
			in: Input{
				HTTPStatus:   400,
				ResponseBody: []byte(`{"error":{"message":"maximum image size: 5 MiB"}}`),
			},
			wantAction: ActionRetryMutateImageCompress,
			wantImg:    5 * 1024 * 1024,
		},
		{
			name: "轮数超限归为纯路由切换并提取轮数",
			in: Input{
				HTTPStatus:   400,
				ResponseBody: []byte(`{"error":{"code":"session_turn_limit_exceeded","message":"会话已回复 100 轮，超过限制"}}`),
			},
			wantAction: ActionRetrySwitchTurnLimit,
			wantTurns:  100,
		},
		{
			name: "伪 400 NO_AVAILABLE_MODELS",
			in: Input{
				HTTPStatus:   400,
				ResponseBody: []byte(`{"error":{"code":"NO_AVAILABLE_MODELS"}}`),
			},
			wantAction: ActionRetrySwitchProviderHard,
		},
		{
			name: "伪 400 model_not_found (Codex 账号不支持该模型)",
			in: Input{
				HTTPStatus:   400,
				ResponseBody: []byte(`{"error":{"code":"model_not_found","message":"The 'x' model is not supported when using Codex with a ChatGPT account.","type":"invalid_request_error"}}`),
			},
			wantAction: ActionRetrySwitchProviderHard,
		},
		{
			name: "自定义规则命中并携带 trip_immediately",
			in: Input{
				HTTPStatus:   400,
				ResponseBody: []byte(`{"error":"VENDOR_TEMP_LOCKED"}`),
			},
			wantAction: ActionRetrySwitchProviderHard,
			wantTrip:   true,
		},
		{
			name: "429 Retry-After 秒数解析",
			in: Input{
				HTTPStatus:      429,
				ResponseHeaders: hdrRetrySecs,
				ResponseBody:    []byte(`{"error":"rate_limited"}`),
				Now:             refNow,
			},
			wantAction: ActionRetrySwitchProviderHard,
			wantRetry:  90 * time.Second,
		},
		{
			name: "429 Retry-After HTTP-date 解析",
			in: Input{
				HTTPStatus:      429,
				ResponseHeaders: hdrRetryDate,
				ResponseBody:    []byte(`{"error":"rate_limited"}`),
				Now:             refNow,
			},
			wantAction: ActionRetrySwitchProviderHard,
			wantRetry:  120 * time.Second,
		},
		{
			name: "真实客户端错误 context_length_exceeded",
			in: Input{
				HTTPStatus:   400,
				ResponseBody: []byte(`{"error":{"code":"context_length_exceeded","message":"maximum context length exceeded"}}`),
			},
			wantAction: ActionFailClientPassthrough,
		},
		{
			name: "暂存期首包超时",
			in: Input{
				HTTPStatus:         200,
				StagingAbortReason: "first_semantic_timeout",
			},
			wantAction: ActionRetrySwitchProviderHard,
		},
		{
			name: "Anthropic thinking signature 校验失败",
			in: Input{
				HTTPStatus:   400,
				ResponseBody: []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"Invalid signature in thinking block"}}`),
			},
			wantAction: ActionRetryMutateStripEncrypted,
		},
		{
			name: "Anthropic 529 overloaded_error",
			in: Input{
				HTTPStatus:   529,
				ResponseBody: []byte(`{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`),
			},
			wantAction: ActionRetrySwitchProviderHard,
		},
		{
			name: "Anthropic prompt is too long 原样透传",
			in: Input{
				HTTPStatus:   400,
				ResponseBody: []byte(`{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 210000 tokens > 200000 maximum"}}`),
			},
			wantAction: ActionFailClientPassthrough,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := cls.Classify(tc.in)
			if got.Action != tc.wantAction {
				t.Fatalf("Action 期望 %s, 实际 %s (rule=%s)", tc.wantAction, got.Action, got.RuleName)
			}
			if got.TripImmediately != tc.wantTrip {
				t.Fatalf("TripImmediately 期望 %v, 实际 %v", tc.wantTrip, got.TripImmediately)
			}
			if tc.wantRetry > 0 && got.RetryAfter != tc.wantRetry {
				t.Fatalf("RetryAfter 期望 %v, 实际 %v", tc.wantRetry, got.RetryAfter)
			}
			if tc.wantImg > 0 && got.ExtractedImageLimitBytes != tc.wantImg {
				t.Fatalf("ExtractedImageLimitBytes 期望 %d, 实际 %d", tc.wantImg, got.ExtractedImageLimitBytes)
			}
			if tc.wantTurns > 0 && got.ExtractedTurnLimit != tc.wantTurns {
				t.Fatalf("ExtractedTurnLimit 期望 %d, 实际 %d", tc.wantTurns, got.ExtractedTurnLimit)
			}
		})
	}
}
