package staging

import (
	"bytes"
	"encoding/json"
	"strings"
)

// ClassifySSEFrameByProtocol 按协议类型分发解析单帧原始 SSE 事件。
func ClassifySSEFrameByProtocol(proto string, frame []byte) (FrameKind, []byte, string) {
	switch strings.ToLower(strings.TrimSpace(proto)) {
	case "messages":
		return ClassifyAnthropicSSEFrame(frame)
	case "chat_completions":
		return ClassifyChatSSEFrame(frame)
	case "generic_http":
		return ClassifyGenericSSEFrame(frame)
	default:
		return ClassifySSEFrame(frame)
	}
}

// ClassifyGenericSSEFrame 解析通用多模态/决策/流式自定义接口的 SSE 帧。
// 跳过注释心跳，拦截 event: error / 顶层 JSON error / 未输出即 [DONE]，首个实质非空帧即 Commit。
func ClassifyGenericSSEFrame(frame []byte) (FrameKind, []byte, string) {
	eventName, data, hasData := splitSSEEventAndData(frame)
	if !hasData {
		return FrameNonCommitting, nil, ""
	}
	if bytes.Equal(data, []byte("[DONE]")) {
		return FrameStagingAbort, nil, "empty_stream_done"
	}
	lowerEvent := strings.ToLower(strings.TrimSpace(eventName))
	if lowerEvent == "ping" || lowerEvent == "keepalive" || lowerEvent == "heartbeat" {
		return FrameNonCommitting, nil, ""
	}
	if lowerEvent == "error" || lowerEvent == "failed" {
		return FrameStagingAbort, append([]byte(nil), data...), "generic_sse_error"
	}
	if len(data) > 0 && data[0] == '{' {
		var parsed struct {
			Type   string          `json:"type"`
			Status string          `json:"status"`
			Error  json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal(data, &parsed); err == nil {
			if hasNonNullJSON(parsed.Error) || strings.EqualFold(parsed.Type, "error") || strings.EqualFold(parsed.Status, "failed") {
				return FrameStagingAbort, append([]byte(nil), data...), "generic_sse_error"
			}
			t := strings.ToLower(strings.TrimSpace(parsed.Type))
			if t == "ping" || t == "keepalive" || t == "heartbeat" {
				return FrameNonCommitting, nil, ""
			}
		}
	}
	return FrameCommitting, nil, ""
}

func splitSSEEventAndData(frame []byte) (eventName string, data []byte, hasData bool) {
	var dataLines [][]byte
	lines := bytes.Split(frame, []byte("\n"))
	for _, rawLine := range lines {
		line := bytes.TrimSuffix(rawLine, []byte("\r"))
		if len(line) == 0 || line[0] == ':' {
			continue
		}
		if bytes.HasPrefix(line, []byte("event:")) {
			eventName = strings.TrimSpace(string(line[len("event:"):]))
			continue
		}
		if bytes.HasPrefix(line, []byte("data:")) {
			payload := line[len("data:"):]
			if len(payload) > 0 && payload[0] == ' ' {
				payload = payload[1:]
			}
			dataLines = append(dataLines, payload)
		}
	}
	if len(dataLines) == 0 {
		return eventName, nil, false
	}
	joined := bytes.TrimSpace(bytes.Join(dataLines, []byte("\n")))
	if len(joined) == 0 {
		return eventName, nil, false
	}
	return eventName, joined, true
}

// ClassifyAnthropicSSEFrame 解析 Anthropic /v1/messages SSE 帧。
// 在收到首个实质内容（text_delta / thinking_delta / input_json_delta / tool_use start 等）前暂存控制帧，
// 拦截流前 event: error / overloaded_error 并无损切商。
func ClassifyAnthropicSSEFrame(frame []byte) (FrameKind, []byte, string) {
	eventName, data, hasData := splitSSEEventAndData(frame)
	if !hasData {
		return FrameNonCommitting, nil, ""
	}
	if bytes.Equal(data, []byte("[DONE]")) {
		return FrameStagingAbort, nil, "empty_stream_done"
	}

	var parsed struct {
		Type         string          `json:"type"`
		Error        json.RawMessage `json:"error"`
		ContentBlock *struct {
			Type     string `json:"type"`
			Text     string `json:"text"`
			Thinking string `json:"thinking"`
		} `json:"content_block"`
		Delta *struct {
			Type        string `json:"type"`
			Text        string `json:"text"`
			Thinking    string `json:"thinking"`
			PartialJSON string `json:"partial_json"`
			Signature   string `json:"signature"`
		} `json:"delta"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		if strings.EqualFold(eventName, "error") {
			return FrameStagingAbort, append([]byte(nil), data...), "error"
		}
		return FrameCommitting, nil, ""
	}

	evType := strings.ToLower(strings.TrimSpace(parsed.Type))
	if evType == "" {
		evType = strings.ToLower(strings.TrimSpace(eventName))
	}

	switch evType {
	case "error":
		return FrameStagingAbort, append([]byte(nil), data...), "anthropic_sse_error"

	case "ping", "message_start":
		return FrameNonCommitting, nil, ""

	case "content_block_start":
		if parsed.ContentBlock != nil {
			bt := strings.ToLower(strings.TrimSpace(parsed.ContentBlock.Type))
			switch bt {
			case "text":
				if strings.TrimSpace(parsed.ContentBlock.Text) == "" {
					return FrameNonCommitting, nil, ""
				}
			case "thinking":
				if strings.TrimSpace(parsed.ContentBlock.Thinking) == "" {
					return FrameNonCommitting, nil, ""
				}
			case "redacted_thinking":
				return FrameNonCommitting, nil, ""
			}
		}
		return FrameCommitting, nil, ""

	case "content_block_delta":
		if parsed.Delta != nil {
			dt := strings.ToLower(strings.TrimSpace(parsed.Delta.Type))
			switch dt {
			case "signature_delta":
				return FrameNonCommitting, nil, ""
			case "text_delta":
				if parsed.Delta.Text == "" {
					return FrameNonCommitting, nil, ""
				}
			case "thinking_delta":
				if parsed.Delta.Thinking == "" {
					return FrameNonCommitting, nil, ""
				}
			case "input_json_delta":
				if parsed.Delta.PartialJSON == "" {
					return FrameNonCommitting, nil, ""
				}
			}
		}
		return FrameCommitting, nil, ""

	case "content_block_stop":
		// 尚未 Commit 前仅收到空块/纯签名块结束，继续等待有效输出或后续 error。
		return FrameNonCommitting, nil, ""

	case "message_delta", "message_stop":
		if hasNonNullJSON(parsed.Error) {
			return FrameStagingAbort, append([]byte(nil), data...), "anthropic_sse_error"
		}
		return FrameCommitting, nil, ""

	default:
		if hasNonNullJSON(parsed.Error) {
			return FrameStagingAbort, append([]byte(nil), data...), "anthropic_sse_error"
		}
		return FrameCommitting, nil, ""
	}
}

// ClassifyChatSSEFrame 解析 OpenAI /v1/chat/completions SSE 帧。
// 暂存仅含 role/空 content 的首包控制帧，在首个实质增量或有效 finish_reason 到达时 Commit，
// 拦截流内 error 对象、finish_reason="error" 或未输出即 [DONE] 的空流异常。
func ClassifyChatSSEFrame(frame []byte) (FrameKind, []byte, string) {
	eventName, data, hasData := splitSSEEventAndData(frame)
	if !hasData {
		return FrameNonCommitting, nil, ""
	}
	if bytes.Equal(data, []byte("[DONE]")) {
		return FrameStagingAbort, nil, "empty_stream_done"
	}

	var parsed struct {
		Error   json.RawMessage `json:"error"`
		Choices []struct {
			Delta *struct {
				Role             string          `json:"role"`
				Content          *string         `json:"content"`
				Refusal          *string         `json:"refusal"`
				Reasoning        *string         `json:"reasoning"`
				ReasoningContent *string         `json:"reasoning_content"`
				ToolCalls        json.RawMessage `json:"tool_calls"`
				FunctionCall     json.RawMessage `json:"function_call"`
			} `json:"delta"`
			Message      json.RawMessage `json:"message"`
			FinishReason *string         `json:"finish_reason"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		if strings.EqualFold(eventName, "error") {
			return FrameStagingAbort, append([]byte(nil), data...), "chat_sse_error"
		}
		return FrameCommitting, nil, ""
	}

	if hasNonNullJSON(parsed.Error) {
		return FrameStagingAbort, append([]byte(nil), data...), "chat_sse_error"
	}
	if len(parsed.Choices) == 0 {
		return FrameNonCommitting, nil, ""
	}

	hasSubstantive := false
	for _, ch := range parsed.Choices {
		if ch.FinishReason != nil && strings.TrimSpace(*ch.FinishReason) != "" {
			if strings.EqualFold(strings.TrimSpace(*ch.FinishReason), "error") {
				return FrameStagingAbort, append([]byte(nil), data...), "chat_finish_error"
			}
			hasSubstantive = true
		}
		if hasNonNullJSON(ch.Message) {
			hasSubstantive = true
		}
		if ch.Delta != nil {
			if ch.Delta.Content != nil && *ch.Delta.Content != "" {
				hasSubstantive = true
			}
			if ch.Delta.Refusal != nil && *ch.Delta.Refusal != "" {
				hasSubstantive = true
			}
			if ch.Delta.Reasoning != nil && *ch.Delta.Reasoning != "" {
				hasSubstantive = true
			}
			if ch.Delta.ReasoningContent != nil && *ch.Delta.ReasoningContent != "" {
				hasSubstantive = true
			}
			if hasNonEmptyArrayOrObject(ch.Delta.ToolCalls) || hasNonEmptyArrayOrObject(ch.Delta.FunctionCall) {
				hasSubstantive = true
			}
		}
	}

	if hasSubstantive {
		return FrameCommitting, nil, ""
	}
	return FrameNonCommitting, nil, ""
}

func hasNonEmptyArrayOrObject(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("[]")) || bytes.Equal(trimmed, []byte("{}")) {
		return false
	}
	return true
}

func isNonStreamBodyFailedByProtocol(proto string, body []byte) bool {
	switch strings.ToLower(strings.TrimSpace(proto)) {
	case "messages":
		var parsed struct {
			Type  string          `json:"type"`
			Error json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			return false
		}
		return strings.EqualFold(parsed.Type, "error") || hasNonNullJSON(parsed.Error)

	case "chat_completions", "generic_http":
		var parsed struct {
			Status string          `json:"status"`
			Error  json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			return false
		}
		if proto == "generic_http" && strings.EqualFold(parsed.Status, "failed") {
			return true
		}
		return hasNonNullJSON(parsed.Error)

	default:
		return isNonStreamBodyFailed(body)
	}
}
