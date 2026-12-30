package staging

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"llm-continuity-gateway/internal/config"
)

func TestClassifySSEFrames(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want FrameKind
	}{
		{
			name: "SSE心跳注释",
			raw:  ": keepalive\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "response.created",
			raw:  "event: response.created\ndata: {\"type\":\"response.created\"}\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "无摘要 reasoning added",
			raw:  "event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"reasoning\",\"summary\":[]}}\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "空 reasoning_summary_part.added 不提前 Commit",
			raw:  "event: response.reasoning_summary_part.added\ndata: {\"type\":\"response.reasoning_summary_part.added\",\"part\":{\"type\":\"summary_text\",\"text\":\"\"}}\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "空字符串 output_text.delta 不提前 Commit",
			raw:  "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"\"}\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "rate_limits.updated 控制帧不提前 Commit",
			raw:  "event: rate_limits.updated\ndata: {\"type\":\"rate_limits.updated\"}\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "response.metadata 控制帧不提前 Commit",
			raw:  "event: response.metadata\ndata: {\"type\":\"response.metadata\",\"metadata\":{}}\n\n",
			want: FrameNonCommitting,
		},
		{
			name: "带文本 output_text.delta",
			raw:  "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
			want: FrameCommitting,
		},
		{
			name: "带工具调用 function_call added",
			raw:  "event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"name\":\"bash\"}}\n\n",
			want: FrameCommitting,
		},
		{
			name: "暂存期 response.failed",
			raw:  "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\"}}\n\n",
			want: FrameStagingAbort,
		},
		{
			name: "空流提前 DONE",
			raw:  "data: [DONE]\n\n",
			want: FrameStagingAbort,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, _ := ClassifySSEFrame([]byte(tc.raw))
			if got != tc.want {
				t.Fatalf("期望 %v, 实际 %v", tc.want, got)
			}
		})
	}
}

func TestNonStreamHTTP200FailedAbortsStaging(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"r1","status":"failed","error":{"code":"server_error"}}`))
	}))
	defer srv.Close()

	proxy := NewProxy(nil)
	rec := httptest.NewRecorder()
	res := proxy.Forward(ForwardRequest{
		ClientContext:        context.Background(),
		ResponseWriter:       rec,
		Provider:             &config.ProviderConfig{ID: "p1", BaseURL: srv.URL},
		Path:                 "/v1/responses",
		Body:                 []byte(`{"model":"m1","stream":false}`),
		StagingEnabled:       true,
		FirstSemanticTimeout: 2 * time.Second,
	})
	if res.Committed {
		t.Fatal("非流式 200 status=failed 不应向客户端 Commit")
	}
	if res.StagingAbortReason != "non_stream_failed" {
		t.Fatalf("期望 non_stream_failed, 实际 %q", res.StagingAbortReason)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("未 Commit 时不应写入任何响应体, 实际 %d 字节", rec.Body.Len())
	}
}

func TestMaxStagingBytesForcesCommit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		pad := strings.Repeat("x", 1024)
		for i := 0; i < 4; i++ {
			_, _ = w.Write([]byte("event: response.in_progress\ndata: {\"type\":\"response.in_progress\",\"pad\":\"" + pad + "\"}\n\n"))
			if flusher != nil {
				flusher.Flush()
			}
		}
		_, _ = w.Write([]byte("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"))
	}))
	defer srv.Close()

	proxy := NewProxy(nil)
	rec := httptest.NewRecorder()
	res := proxy.Forward(ForwardRequest{
		ClientContext:        context.Background(),
		ResponseWriter:       rec,
		Provider:             &config.ProviderConfig{ID: "p1", BaseURL: srv.URL},
		Path:                 "/v1/responses",
		Body:                 []byte(`{"model":"m1","stream":true}`),
		ExpectStream:         true,
		StagingEnabled:       true,
		MaxStagingBytes:      2048,
		FirstSemanticTimeout: 2 * time.Second,
	})
	if !res.Committed {
		t.Fatalf("超过 max_staging_bytes 应强制 Commit 防止内存放大: %+v", res)
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte("response.completed")) {
		t.Fatal("强制 Commit 后后续帧应完整直通")
	}
}
