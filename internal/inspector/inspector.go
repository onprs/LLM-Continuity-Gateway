package inspector

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
)

// 网关支持的协议/能力适配器常量。
const (
	ProtocolResponses       = "responses"
	ProtocolMessages        = "messages"
	ProtocolChatCompletions = "chat_completions"
	ProtocolGenericHTTP     = "generic_http"
)

// RequestFeatures 保存单次解析得到的只读请求特征，贯穿完整重试周期。
type RequestFeatures struct {
	Protocol              string
	Model                 string
	ModelField            string
	HasExplicitModel      bool
	ContentType           string
	Stream                bool
	ReasoningEffort       string
	SessionKey            string
	TurnCount             int
	GroupedTurns          int
	RawAssistantItems     int
	MaxImageBytes         int64
	ImageCount            int
	HasEncryptedReasoning bool
	EncryptedItemDigests  []string
	BodyBytes             int
}

type inspectPayload struct {
	Model          string          `json:"model"`
	Stream         bool            `json:"stream"`
	PromptCacheKey string          `json:"prompt_cache_key"`
	Reasoning      *reasoningBlock `json:"reasoning"`
	Metadata       map[string]any  `json:"metadata"`
	Input          json.RawMessage `json:"input"`
}

type reasoningBlock struct {
	Effort string `json:"effort"`
}

type inputItemHeader struct {
	Type             string          `json:"type"`
	Role             string          `json:"role"`
	EncryptedContent string          `json:"encrypted_content"`
	Content          json.RawMessage `json:"content"`
	ImageURL         json.RawMessage `json:"image_url"`
	Output           json.RawMessage `json:"output"`
}

// InspectByProtocol 按指定协议分发执行单次轻量请求特征提取。
func InspectByProtocol(proto string, rawBody []byte, headers http.Header, turnCountMode string) (*RequestFeatures, error) {
	switch strings.ToLower(strings.TrimSpace(proto)) {
	case ProtocolMessages:
		return InspectMessages(rawBody, headers, turnCountMode)
	case ProtocolChatCompletions:
		return InspectChatCompletions(rawBody, headers, turnCountMode)
	default:
		return Inspect(rawBody, headers, turnCountMode)
	}
}

// Inspect 对 OpenAI Responses API 请求体执行单次轻量特征提取。
func Inspect(rawBody []byte, headers http.Header, turnCountMode string) (*RequestFeatures, error) {
	var p inspectPayload
	if err := json.Unmarshal(rawBody, &p); err != nil {
		return nil, err
	}

	feat := &RequestFeatures{
		Protocol:  ProtocolResponses,
		Model:     strings.TrimSpace(p.Model),
		Stream:    p.Stream,
		BodyBytes: len(rawBody),
	}
	if p.Reasoning != nil {
		feat.ReasoningEffort = strings.ToLower(strings.TrimSpace(p.Reasoning.Effort))
	}
	feat.SessionKey = extractSessionKey(&p, headers)

	trimmedInput := strings.TrimSpace(string(p.Input))
	if strings.HasPrefix(trimmedInput, "[") {
		var rawItems []json.RawMessage
		if err := json.Unmarshal(p.Input, &rawItems); err == nil {
			inspectInputItems(rawItems, feat, turnCountMode)
		}
	}

	return feat, nil
}

func extractSessionKey(p *inspectPayload, headers http.Header) string {
	// 优先级 1：请求体 prompt_cache_key
	if k := strings.TrimSpace(p.PromptCacheKey); k != "" {
		return k
	}
	// 优先级 2：请求头 Session-Id / Session_id
	if k := headerCaseInsensitive(headers, "session-id", "session_id"); k != "" {
		return k
	}
	// 优先级 3：请求头 Thread-Id / Thread_id
	if k := headerCaseInsensitive(headers, "thread-id", "thread_id"); k != "" {
		return k
	}
	// 优先级 4：请求体 metadata.session_id / thread_id / user_id
	if p.Metadata != nil {
		for _, field := range []string{"session_id", "thread_id", "user_id"} {
			if v, ok := p.Metadata[field]; ok {
				if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
					return strings.TrimSpace(s)
				}
			}
		}
	}
	return ""
}

func headerCaseInsensitive(h http.Header, keys ...string) string {
	if h == nil {
		return ""
	}
	for _, want := range keys {
		// 先尝试标准规范键加速查找。
		if v := strings.TrimSpace(h.Get(want)); v != "" {
			return v
		}
		// 兼容非标准下划线键（如 Session_id / Thread_id）。
		for k, vals := range h {
			if strings.EqualFold(k, want) && len(vals) > 0 {
				if v := strings.TrimSpace(vals[0]); v != "" {
					return v
				}
			}
		}
	}
	return ""
}

// IsModelOutputItem 判断一条 Responses input 项是否属于模型输出。
func IsModelOutputItem(itemType, role string) bool {
	itemType = strings.ToLower(strings.TrimSpace(itemType))
	role = strings.ToLower(strings.TrimSpace(role))

	if role == "assistant" {
		return true
	}
	switch itemType {
	case "function_call",
		"custom_tool_call",
		"reasoning",
		"mcp_call",
		"web_search_call",
		"file_search_call",
		"computer_call",
		"code_interpreter_call",
		"image_generation_call":
		return true
	default:
		return false
	}
}

// EncryptedDigest 为加密推理内容生成稳定的 16 位十六进制短摘要，用于水位线比对。
func EncryptedDigest(encryptedContent string) string {
	sum := sha256.Sum256([]byte(encryptedContent))
	return hex.EncodeToString(sum[:8])
}

func inspectInputItems(rawItems []json.RawMessage, feat *RequestFeatures, turnCountMode string) {
	inModelSpan := false
	digestSeen := make(map[string]struct{})

	for _, raw := range rawItems {
		var item inputItemHeader
		if err := json.Unmarshal(raw, &item); err != nil {
			continue
		}

		isModel := IsModelOutputItem(item.Type, item.Role)
		if isModel {
			if !inModelSpan {
				feat.GroupedTurns++
				inModelSpan = true
			}
			// 原始助手项统计忽略纯 reasoning 思维链项，聚焦消息与工具调用输出段。
			if !strings.EqualFold(item.Type, "reasoning") {
				feat.RawAssistantItems++
			}
		} else {
			inModelSpan = false
		}

		// 检查加密推理内容
		if strings.EqualFold(item.Type, "reasoning") && strings.TrimSpace(item.EncryptedContent) != "" {
			feat.HasEncryptedReasoning = true
			d := EncryptedDigest(item.EncryptedContent)
			if _, exists := digestSeen[d]; !exists {
				digestSeen[d] = struct{}{}
				feat.EncryptedItemDigests = append(feat.EncryptedItemDigests, d)
			}
		}

		// 仅在字节流包含 data:image/ 特征时进一步扫描图片，避免对纯文本项做深层解析。
		if strings.Contains(string(raw), "data:image/") {
			var generic any
			if err := json.Unmarshal(raw, &generic); err == nil {
				scanImages(generic, feat)
			}
		}
	}

	switch strings.ToLower(strings.TrimSpace(turnCountMode)) {
	case "raw_assistant_items":
		if feat.RawAssistantItems > feat.GroupedTurns {
			feat.TurnCount = feat.RawAssistantItems
		} else {
			feat.TurnCount = feat.GroupedTurns
		}
	default: // grouped_turns
		feat.TurnCount = feat.GroupedTurns
	}
}

func scanImages(v any, feat *RequestFeatures) {
	switch node := v.(type) {
	case map[string]any:
		for k, child := range node {
			if k == "image_url" || k == "url" || k == "file_data" {
				if s, ok := child.(string); ok {
					if size, isImg := EstimateDataURLBytes(s); isImg {
						feat.ImageCount++
						if size > feat.MaxImageBytes {
							feat.MaxImageBytes = size
						}
						continue
					}
				}
			}
			scanImages(child, feat)
		}
	case []any:
		for _, elem := range node {
			scanImages(elem, feat)
		}
	}
}

// EstimateDataURLBytes 在不解码 base64 的前提下快速估算 data:image/...;base64, 解码后的二进制字节数。
func EstimateDataURLBytes(val string) (int64, bool) {
	if !strings.HasPrefix(val, "data:image/") {
		return 0, false
	}
	idx := strings.Index(val, ";base64,")
	if idx < 0 {
		return 0, false
	}
	return EstimateBase64Bytes(val[idx+len(";base64,"):]), true
}

// EstimateBase64Bytes 在不执行实际解码的前提下快速估算 base64 文本解码后的字节数。
func EstimateBase64Bytes(b64 string) int64 {
	b64 = strings.TrimSpace(b64)
	if len(b64) == 0 {
		return 0
	}

	effectiveLen := len(b64)
	if strings.ContainsAny(b64, "\r\n \t") {
		effectiveLen = 0
		for i := 0; i < len(b64); i++ {
			switch b64[i] {
			case '\r', '\n', ' ', '\t':
			default:
				effectiveLen++
			}
		}
	}
	if effectiveLen == 0 {
		return 0
	}

	padding := 0
	trimmed := strings.TrimRight(b64, " \t\r\n")
	if strings.HasSuffix(trimmed, "==") {
		padding = 2
	} else if strings.HasSuffix(trimmed, "=") {
		padding = 1
	}

	decoded := int64(effectiveLen)*3/4 - int64(padding)
	if decoded < 0 {
		decoded = 0
	}
	return decoded
}

// SessionFingerprint 返回会话键前 8 位 SHA-256 指纹，用于日志脱敏。
func SessionFingerprint(sessionKey string) string {
	if sessionKey == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(sessionKey))
	return hex.EncodeToString(sum[:4])
}
