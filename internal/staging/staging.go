package staging

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"llm-continuity-gateway/internal/config"
)

// ForwardRequest 描述发往单个上游提供商的转发参数。
type ForwardRequest struct {
	ClientContext        context.Context
	ResponseWriter       http.ResponseWriter
	Provider             *config.ProviderConfig
	Protocol             string // responses | messages | chat_completions | generic_http
	Method               string // 默认 POST；支持 GET/PUT/PATCH/DELETE 等任意方法
	Path                 string
	RawQuery             string
	Body                 []byte
	ContentType          string // 非空时显式覆写转发 Content-Type
	IncomingHeaders      http.Header
	ExpectStream         bool
	StagingEnabled       bool
	MaxStagingBytes      int
	FirstSemanticTimeout time.Duration
	DiagnosticHeaders    map[string]string
	BodyFailureCheck     func(status int, body []byte) bool // 可选：检查 2xx JSON / SSE 响应是否命中自定义业务错误规则
}

// AttemptResult 汇报单次上游转发结果（区分是否已向客户端 Commit）。
type AttemptResult struct {
	Committed          bool
	ClientCanceled     bool
	PostCommitError    bool
	StatusCode         int
	ResponseHeaders    http.Header
	ErrorBody          []byte
	SSEErrorBody       []byte
	TransportErr       error
	StagingAbortReason string
	TTFT               time.Duration
	StagingDuration    time.Duration
}

// Proxy 执行上游 HTTP 转发与首有效输出前暂存代理。
type Proxy struct {
	client *http.Client
}

// NewProxy 创建基于共享连接池的 Staging Proxy。
func NewProxy(client *http.Client) *Proxy {
	if client == nil {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.MaxIdleConns = 256
		transport.MaxIdleConnsPerHost = 64
		transport.IdleConnTimeout = 90 * time.Second
		transport.ForceAttemptHTTP2 = true
		client = &http.Client{
			Transport: transport,
		}
	}
	return &Proxy{client: client}
}

// HTTPClient 暴露底层复用连接池的客户端。
func (p *Proxy) HTTPClient() *http.Client {
	return p.client
}

func buildUpstreamURL(baseURL, path, rawQuery string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	// 防御用户配置 base_url 带 "/v1" 后缀时与 "/v1/..." 路径重复拼接成 "/v1/v1/..."。
	if strings.HasSuffix(base, "/v1") && (path == "/v1" || strings.HasPrefix(path, "/v1/")) {
		base = strings.TrimSuffix(base, "/v1")
	}
	target := base + path
	if rawQuery != "" {
		target += "?" + rawQuery
	}
	return target
}

// Forward 向指定上游发起请求，并在收到首个实质有效输出事件前于内存暂存控制帧。
func (p *Proxy) Forward(req ForwardRequest) AttemptResult {
	start := time.Now()
	clientCtx := req.ClientContext
	if clientCtx == nil {
		clientCtx = context.Background()
	}

	upstreamCtx, cancelUpstream := context.WithCancel(clientCtx)
	defer cancelUpstream()

	var timedOut atomic.Bool
	var timer *time.Timer
	if req.StagingEnabled && req.FirstSemanticTimeout > 0 {
		timer = time.AfterFunc(req.FirstSemanticTimeout, func() {
			timedOut.Store(true)
			cancelUpstream()
		})
		defer timer.Stop()
	}

	stopFirstOutputTimer := func() {
		if timer != nil {
			timer.Stop()
		}
	}

	method := strings.TrimSpace(req.Method)
	if method == "" {
		method = http.MethodPost
	}
	targetURL := buildUpstreamURL(req.Provider.BaseURL, req.Path, req.RawQuery)
	var bodyReader io.Reader
	if len(req.Body) > 0 {
		bodyReader = bytes.NewReader(req.Body)
	}
	httpReq, err := http.NewRequestWithContext(upstreamCtx, method, targetURL, bodyReader)
	if err != nil {
		return AttemptResult{TransportErr: err, StagingDuration: time.Since(start)}
	}
	prepareUpstreamHeaders(httpReq.Header, req.IncomingHeaders, req.Provider, req.Protocol, req.ContentType, len(req.Body) > 0)

	resp, err := p.client.Do(httpReq)
	if err != nil {
		if clientCtx.Err() != nil {
			return AttemptResult{ClientCanceled: true, StagingDuration: time.Since(start)}
		}
		if timedOut.Load() {
			return AttemptResult{
				TransportErr:       context.DeadlineExceeded,
				StagingAbortReason: "first_semantic_timeout",
				StagingDuration:    time.Since(start),
			}
		}
		return AttemptResult{
			TransportErr:       err,
			StagingAbortReason: "transport_error",
			StagingDuration:    time.Since(start),
		}
	}
	defer resp.Body.Close()

	// 非 2xx 响应直接读取错误体返回编排器分类，绝不写给客户端。
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		stopFirstOutputTimer()
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if clientCtx.Err() != nil {
			return AttemptResult{ClientCanceled: true, StatusCode: resp.StatusCode, StagingDuration: time.Since(start)}
		}
		return AttemptResult{
			Committed:       false,
			StatusCode:      resp.StatusCode,
			ResponseHeaders: resp.Header.Clone(),
			ErrorBody:       errBody,
			StagingDuration: time.Since(start),
		}
	}

	contentType := strings.ToLower(resp.Header.Get("Content-Type"))
	isSSE := strings.Contains(contentType, "text/event-stream")
	isJSON := strings.Contains(contentType, "json")

	if isSSE {
		if !req.StagingEnabled {
			stopFirstOutputTimer()
			return p.streamDirect(req, resp, start, true)
		}
		return p.handleStagedSSE(req, resp, start, &timedOut, stopFirstOutputTimer)
	}
	// 对非 JSON 且非 SSE 的二进制/音频/图像/视频流，执行首有效字节块暂存后零延迟直通。
	if !isJSON && req.Protocol == "generic_http" && resp.StatusCode != http.StatusNoContent {
		if !req.StagingEnabled {
			stopFirstOutputTimer()
			return p.streamDirect(req, resp, start, false)
		}
		return p.handleStagedBinaryStream(req, resp, start, &timedOut, stopFirstOutputTimer)
	}
	return p.handleNonStreamResponse(req, resp, start, &timedOut, stopFirstOutputTimer)
}

func (p *Proxy) handleStagedBinaryStream(
	req ForwardRequest,
	resp *http.Response,
	start time.Time,
	timedOut *atomic.Bool,
	stopTimer func(),
) AttemptResult {
	firstChunk := make([]byte, 32*1024)
	var n int
	var readErr error
	for n == 0 {
		n, readErr = resp.Body.Read(firstChunk)
		if n > 0 || readErr != nil {
			break
		}
	}

	if n == 0 {
		stopTimer()
		if req.ClientContext.Err() != nil {
			return AttemptResult{ClientCanceled: true, StatusCode: resp.StatusCode, StagingDuration: time.Since(start)}
		}
		if timedOut.Load() {
			return AttemptResult{
				Committed:          false,
				StatusCode:         resp.StatusCode,
				TransportErr:       context.DeadlineExceeded,
				StagingAbortReason: "first_semantic_timeout",
				StagingDuration:    time.Since(start),
			}
		}
		if errors.Is(readErr, io.EOF) {
			return AttemptResult{
				Committed:          false,
				StatusCode:         resp.StatusCode,
				StagingAbortReason: "empty_binary_stream",
				StagingDuration:    time.Since(start),
			}
		}
		return AttemptResult{
			Committed:          false,
			StatusCode:         resp.StatusCode,
			TransportErr:       readErr,
			StagingAbortReason: "stream_read_error",
			StagingDuration:    time.Since(start),
		}
	}

	trimmedStart := bytes.TrimLeft(firstChunk[:n], " \t\r\n")
	if len(trimmedStart) > 0 && trimmedStart[0] == '{' && (readErr == io.EOF || bytes.Contains(trimmedStart, []byte(`"error"`))) {
		var rest []byte
		if readErr == nil {
			rest, _ = io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		}
		full := append(append([]byte(nil), firstChunk[:n]...), rest...)
		if isNonStreamBodyFailedByProtocol(req.Protocol, full) || (req.BodyFailureCheck != nil && req.BodyFailureCheck(resp.StatusCode, full)) {
			stopTimer()
			return AttemptResult{
				Committed:          false,
				StatusCode:         resp.StatusCode,
				ResponseHeaders:    resp.Header.Clone(),
				ErrorBody:          full,
				StagingAbortReason: "non_stream_failed",
				StagingDuration:    time.Since(start),
			}
		}
		stopTimer()
		ttft := time.Since(start)
		copyDownstreamHeaders(req.ResponseWriter.Header(), resp.Header, req.DiagnosticHeaders, false)
		req.ResponseWriter.WriteHeader(resp.StatusCode)
		_, _ = req.ResponseWriter.Write(full)
		return AttemptResult{
			Committed:       true,
			StatusCode:      resp.StatusCode,
			TTFT:            ttft,
			StagingDuration: ttft,
		}
	}

	stopTimer()
	ttft := time.Since(start)
	copyDownstreamHeaders(req.ResponseWriter.Header(), resp.Header, req.DiagnosticHeaders, false)
	req.ResponseWriter.WriteHeader(resp.StatusCode)
	flusher, _ := req.ResponseWriter.(http.Flusher)

	// 写下游连接失败属于客户端断开，不计为上游 PostCommitError。
	if _, writeErr := req.ResponseWriter.Write(firstChunk[:n]); writeErr != nil {
		return AttemptResult{
			Committed:       true,
			PostCommitError: false,
			StatusCode:      resp.StatusCode,
			TTFT:            ttft,
			StagingDuration: ttft,
		}
	}
	if flusher != nil {
		flusher.Flush()
	}

	if errors.Is(readErr, io.EOF) {
		return AttemptResult{
			Committed:       true,
			StatusCode:      resp.StatusCode,
			TTFT:            ttft,
			StagingDuration: ttft,
		}
	}
	if readErr != nil {
		return AttemptResult{
			Committed:       true,
			PostCommitError: req.ClientContext.Err() == nil,
			StatusCode:      resp.StatusCode,
			TTFT:            ttft,
			StagingDuration: ttft,
		}
	}

	postErr := relayStreamBody(req.ClientContext, req.ResponseWriter, flusher, resp.Body)
	return AttemptResult{
		Committed:       true,
		PostCommitError: postErr,
		StatusCode:      resp.StatusCode,
		TTFT:            ttft,
		StagingDuration: ttft,
	}
}

func (p *Proxy) handleNonStreamResponse(
	req ForwardRequest,
	resp *http.Response,
	start time.Time,
	timedOut *atomic.Bool,
	stopTimer func(),
) AttemptResult {
	const maxNonStreamBody = 64 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxNonStreamBody))
	stopTimer()

	if err != nil {
		if req.ClientContext.Err() != nil {
			return AttemptResult{ClientCanceled: true, StatusCode: resp.StatusCode, StagingDuration: time.Since(start)}
		}
		if timedOut.Load() {
			return AttemptResult{
				StatusCode:         resp.StatusCode,
				TransportErr:       context.DeadlineExceeded,
				StagingAbortReason: "first_semantic_timeout",
				StagingDuration:    time.Since(start),
			}
		}
		return AttemptResult{
			StatusCode:         resp.StatusCode,
			TransportErr:       err,
			StagingAbortReason: "premature_eof",
			StagingDuration:    time.Since(start),
		}
	}

	if req.StagingEnabled && (isNonStreamBodyFailedByProtocol(req.Protocol, body) || (req.BodyFailureCheck != nil && req.BodyFailureCheck(resp.StatusCode, body))) {
		return AttemptResult{
			Committed:          false,
			StatusCode:         resp.StatusCode,
			ResponseHeaders:    resp.Header.Clone(),
			ErrorBody:          body,
			StagingAbortReason: "non_stream_failed",
			StagingDuration:    time.Since(start),
		}
	}

	ttft := time.Since(start)
	copyDownstreamHeaders(req.ResponseWriter.Header(), resp.Header, req.DiagnosticHeaders, false)
	req.ResponseWriter.WriteHeader(resp.StatusCode)
	_, _ = req.ResponseWriter.Write(body)
	return AttemptResult{
		Committed:       true,
		PostCommitError: false,
		StatusCode:      resp.StatusCode,
		TTFT:            ttft,
		StagingDuration: ttft,
	}
}

func (p *Proxy) streamDirect(req ForwardRequest, resp *http.Response, start time.Time, isSSE bool) AttemptResult {
	copyDownstreamHeaders(req.ResponseWriter.Header(), resp.Header, req.DiagnosticHeaders, isSSE)
	req.ResponseWriter.WriteHeader(resp.StatusCode)
	flusher, _ := req.ResponseWriter.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}

	ttft := time.Since(start)
	postErr := relayStreamBody(req.ClientContext, req.ResponseWriter, flusher, resp.Body)
	return AttemptResult{
		Committed:       true,
		PostCommitError: postErr,
		StatusCode:      resp.StatusCode,
		TTFT:            ttft,
		StagingDuration: ttft,
	}
}

func (p *Proxy) handleStagedSSE(
	req ForwardRequest,
	resp *http.Response,
	start time.Time,
	timedOut *atomic.Bool,
	stopTimer func(),
) AttemptResult {
	reader := bufio.NewReaderSize(resp.Body, 32*1024)
	var stagingBuf bytes.Buffer
	var frameBuf bytes.Buffer
	maxStaging := req.MaxStagingBytes
	if maxStaging <= 0 {
		maxStaging = 4 << 20
	}

	evalFrame := func(frameBytes []byte) (FrameKind, []byte, string) {
		kind, sseErrBody, abortReason := ClassifySSEFrameByProtocol(req.Protocol, frameBytes)
		if kind != FrameStagingAbort && req.BodyFailureCheck != nil {
			if _, data, hasData := splitSSEEventAndData(frameBytes); hasData && req.BodyFailureCheck(resp.StatusCode, data) {
				return FrameStagingAbort, append([]byte(nil), data...), "custom_error_rule"
			}
		}
		return kind, sseErrBody, abortReason
	}

	commit := func(extraFrame []byte) AttemptResult {
		stopTimer()
		ttft := time.Since(start)
		copyDownstreamHeaders(req.ResponseWriter.Header(), resp.Header, req.DiagnosticHeaders, true)
		req.ResponseWriter.WriteHeader(resp.StatusCode)
		flusher, _ := req.ResponseWriter.(http.Flusher)

		if stagingBuf.Len() > 0 {
			if _, err := req.ResponseWriter.Write(stagingBuf.Bytes()); err != nil {
				return AttemptResult{
					Committed:       true,
					PostCommitError: false,
					StatusCode:      resp.StatusCode,
					TTFT:            ttft,
					StagingDuration: ttft,
				}
			}
		}
		if len(extraFrame) > 0 {
			if _, err := req.ResponseWriter.Write(extraFrame); err != nil {
				return AttemptResult{
					Committed:       true,
					PostCommitError: false,
					StatusCode:      resp.StatusCode,
					TTFT:            ttft,
					StagingDuration: ttft,
				}
			}
		}
		if flusher != nil {
			flusher.Flush()
		}

		postErr := relayStreamBody(req.ClientContext, req.ResponseWriter, flusher, reader)
		return AttemptResult{
			Committed:       true,
			PostCommitError: postErr,
			StatusCode:      resp.StatusCode,
			TTFT:            ttft,
			StagingDuration: ttft,
		}
	}

	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			frameBuf.Write(line)
			isBlankLine := bytes.Equal(line, []byte("\n")) || bytes.Equal(line, []byte("\r\n"))
			if isBlankLine {
				frameBytes := frameBuf.Bytes()
				kind, sseErrBody, abortReason := evalFrame(frameBytes)
				switch kind {
				case FrameStagingAbort:
					stopTimer()
					return AttemptResult{
						Committed:          false,
						StatusCode:         resp.StatusCode,
						ResponseHeaders:    resp.Header.Clone(),
						SSEErrorBody:       sseErrBody,
						StagingAbortReason: abortReason,
						StagingDuration:    time.Since(start),
					}
				case FrameCommitting:
					return commit(frameBytes)
				default:
					stagingBuf.Write(frameBytes)
					frameBuf.Reset()
					if stagingBuf.Len() >= maxStaging {
						return commit(nil)
					}
				}
			}
		}

		if err != nil {
			if frameBuf.Len() > 0 {
				frameBytes := frameBuf.Bytes()
				kind, sseErrBody, abortReason := evalFrame(frameBytes)
				if kind == FrameStagingAbort {
					stopTimer()
					return AttemptResult{
						Committed:          false,
						StatusCode:         resp.StatusCode,
						ResponseHeaders:    resp.Header.Clone(),
						SSEErrorBody:       sseErrBody,
						StagingAbortReason: abortReason,
						StagingDuration:    time.Since(start),
					}
				}
				if kind == FrameCommitting {
					return commit(frameBytes)
				}
			}

			stopTimer()
			if req.ClientContext.Err() != nil {
				return AttemptResult{
					ClientCanceled:  true,
					StatusCode:      resp.StatusCode,
					StagingDuration: time.Since(start),
				}
			}
			if timedOut.Load() {
				return AttemptResult{
					Committed:          false,
					StatusCode:         resp.StatusCode,
					TransportErr:       context.DeadlineExceeded,
					StagingAbortReason: "first_semantic_timeout",
					StagingDuration:    time.Since(start),
				}
			}
			if errors.Is(err, io.EOF) {
				return AttemptResult{
					Committed:          false,
					StatusCode:         resp.StatusCode,
					StagingAbortReason: "premature_eof",
					StagingDuration:    time.Since(start),
				}
			}
			return AttemptResult{
				Committed:          false,
				StatusCode:         resp.StatusCode,
				TransportErr:       err,
				StagingAbortReason: "stream_read_error",
				StagingDuration:    time.Since(start),
			}
		}
	}
}

func relayStreamBody(clientCtx context.Context, w http.ResponseWriter, flusher http.Flusher, src io.Reader) bool {
	buf := make([]byte, 16*1024)
	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			// 写下游失败说明客户端已断开连接，不应算作上游提供商的 PostCommitError。
			if _, writeErr := w.Write(buf[:n]); writeErr != nil {
				return false
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return false
			}
			return clientCtx.Err() == nil
		}
	}
}

// FrameKind 定义 SSE 帧在首有效输出前的三态语义分类。
type FrameKind int

const (
	FrameNonCommitting FrameKind = iota
	FrameCommitting
	FrameStagingAbort
)

// ClassifySSEFrame 解析单个原始 OpenAI Responses SSE 帧并返回语义分类。
func ClassifySSEFrame(frame []byte) (kind FrameKind, sseErrBody []byte, abortReason string) {
	eventName, data, hasData := splitSSEEventAndData(frame)
	if !hasData {
		return FrameNonCommitting, nil, ""
	}
	if bytes.Equal(data, []byte("[DONE]")) {
		return FrameStagingAbort, nil, "empty_stream_done"
	}

	var parsed struct {
		Type     string          `json:"type"`
		Delta    json.RawMessage `json:"delta"`
		Error    json.RawMessage `json:"error"`
		Item     *struct {
			Type    string            `json:"type"`
			Role    string            `json:"role"`
			Text    string            `json:"text"`
			Summary []json.RawMessage `json:"summary"`
			Content []json.RawMessage `json:"content"`
		} `json:"item"`
		Part *struct {
			Type    string `json:"type"`
			Text    string `json:"text"`
			Refusal string `json:"refusal"`
		} `json:"part"`
		Response *struct {
			Status string          `json:"status"`
			Error  json.RawMessage `json:"error"`
		} `json:"response"`
	}

	if err := json.Unmarshal(data, &parsed); err != nil {
		lowerEvent := strings.ToLower(eventName)
		if lowerEvent == "error" || lowerEvent == "response.failed" {
			return FrameStagingAbort, append([]byte(nil), data...), lowerEvent
		}
		return FrameCommitting, nil, ""
	}

	evType := strings.ToLower(strings.TrimSpace(parsed.Type))
	if evType == "" {
		evType = strings.ToLower(strings.TrimSpace(eventName))
	}

	switch evType {
	case "response.failed", "error":
		return FrameStagingAbort, append([]byte(nil), data...), evType

	case "response.incomplete":
		return FrameStagingAbort, append([]byte(nil), data...), "response.incomplete"

	case "response.completed":
		if parsed.Response != nil && (strings.EqualFold(parsed.Response.Status, "failed") || hasNonNullJSON(parsed.Response.Error)) {
			return FrameStagingAbort, append([]byte(nil), data...), "response.failed"
		}
		return FrameCommitting, nil, ""

	case "response.created", "response.in_progress", "response.queued", "response.metadata", "ping", "keepalive", "rate_limits.updated":
		return FrameNonCommitting, nil, ""

	case "response.output_item.added", "response.output_item.done":
		if parsed.Item != nil {
			itemType := strings.ToLower(strings.TrimSpace(parsed.Item.Type))
			if itemType == "reasoning" && strings.TrimSpace(parsed.Item.Text) == "" && !hasVisibleSummaryText(parsed.Item.Summary) {
				return FrameNonCommitting, nil, ""
			}
			if evType == "response.output_item.added" && itemType == "message" && len(parsed.Item.Content) == 0 && strings.TrimSpace(parsed.Item.Text) == "" {
				return FrameNonCommitting, nil, ""
			}
		}
		return FrameCommitting, nil, ""

	case "response.content_part.added", "response.reasoning_summary_part.added":
		if parsed.Part != nil && strings.TrimSpace(parsed.Part.Text) == "" && strings.TrimSpace(parsed.Part.Refusal) == "" {
			return FrameNonCommitting, nil, ""
		}
		return FrameCommitting, nil, ""

	case "response.output_text.delta",
		"response.refusal.delta",
		"response.reasoning_summary_text.delta",
		"response.reasoning_text.delta",
		"response.function_call_arguments.delta",
		"response.custom_tool_call_input.delta":
		if !hasSubstantiveDelta(parsed.Delta) {
			return FrameNonCommitting, nil, ""
		}
		return FrameCommitting, nil, ""

	case "response.output_text.done",
		"response.refusal.done",
		"response.reasoning_summary_text.done",
		"response.reasoning_text.done",
		"response.reasoning_summary_part.done",
		"response.function_call_arguments.done",
		"response.custom_tool_call_input.done",
		"response.content_part.done":
		return FrameCommitting, nil, ""

	default:
		if hasNonNullJSON(parsed.Error) {
			return FrameStagingAbort, append([]byte(nil), data...), "error"
		}
		return FrameCommitting, nil, ""
	}
}

func hasSubstantiveDelta(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte(`""`)) || bytes.Equal(trimmed, []byte("{}")) || bytes.Equal(trimmed, []byte("[]")) {
		return false
	}
	return true
}

func hasVisibleSummaryText(summary []json.RawMessage) bool {
	for _, raw := range summary {
		var part struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(raw, &part); err == nil && strings.TrimSpace(part.Text) != "" {
			return true
		}
	}
	return false
}

func isNonStreamBodyFailed(body []byte) bool {
	var parsed struct {
		Status string          `json:"status"`
		Error  json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return false
	}
	if strings.EqualFold(parsed.Status, "failed") {
		return true
	}
	return hasNonNullJSON(parsed.Error)
}

func hasNonNullJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte(`""`)) || bytes.Equal(trimmed, []byte("{}")) {
		return false
	}
	return true
}

var hopByHopHeaders = map[string]struct{}{
	"connection":          {},
	"keep-alive":          {},
	"proxy-authenticate":  {},
	"proxy-authorization": {},
	"te":                  {},
	"trailer":             {},
	"transfer-encoding":   {},
	"upgrade":             {},
	"host":                {},
	"content-length":      {},
	"accept-encoding":     {},
	"authorization":       {},
	"x-api-key":           {},
	"x-continuity-group":  {},
}

func prepareUpstreamHeaders(dst, incoming http.Header, provider *config.ProviderConfig, proto, overrideContentType string, hasBody bool) {
	for k, vals := range incoming {
		lk := strings.ToLower(k)
		if _, skip := hopByHopHeaders[lk]; skip {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
	if overrideContentType != "" {
		dst.Set("Content-Type", overrideContentType)
	} else if dst.Get("Content-Type") == "" && hasBody && proto != "generic_http" {
		dst.Set("Content-Type", "application/json")
	}

	isAnthropic := strings.EqualFold(strings.TrimSpace(proto), "messages")
	if isAnthropic && dst.Get("anthropic-version") == "" {
		dst.Set("anthropic-version", "2023-06-01")
	}

	if provider.APIKey != "" {
		mode := strings.ToLower(strings.TrimSpace(provider.AuthHeader))
		if mode == "" || mode == "auto" {
			if isAnthropic {
				mode = "x-api-key"
			} else {
				mode = "bearer"
			}
		}
		switch mode {
		case "none":
		case "x-api-key":
			dst.Set("x-api-key", provider.APIKey)
		case "both":
			dst.Set("Authorization", "Bearer "+provider.APIKey)
			dst.Set("x-api-key", provider.APIKey)
		default: // bearer
			dst.Set("Authorization", "Bearer "+provider.APIKey)
		}
	}

	for k, v := range provider.Headers {
		dst.Set(k, v)
	}
}

func copyDownstreamHeaders(dst, src http.Header, diag map[string]string, isSSE bool) {
	for k, vals := range src {
		lk := strings.ToLower(k)
		if _, skip := hopByHopHeaders[lk]; skip {
			continue
		}
		if isSSE && lk == "content-encoding" {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
	if isSSE {
		dst.Set("Content-Type", "text/event-stream; charset=utf-8")
		dst.Set("Cache-Control", "no-cache")
		dst.Set("X-Accel-Buffering", "no")
	}
	for k, v := range diag {
		if v != "" {
			dst.Set(k, v)
		}
	}
}
