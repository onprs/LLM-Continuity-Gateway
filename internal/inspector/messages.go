package inspector

import (
	"encoding/json"
	"net/http"
	"strings"
)

type anthropicInspectPayload struct {
	Model        string            `json:"model"`
	Stream       bool              `json:"stream"`
	Metadata     map[string]any    `json:"metadata"`
	Thinking     *anthropicThink   `json:"thinking"`
	OutputConfig *anthropicOutCfg  `json:"output_config"`
	Messages     []json.RawMessage `json:"messages"`
}

type anthropicThink struct {
	Type         string `json:"type"`
	BudgetTokens int    `json:"budget_tokens"`
}

type anthropicOutCfg struct {
	Effort string `json:"effort"`
}

type anthropicMessageHeader struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type anthropicContentBlock struct {
	Type      string `json:"type"`
	Signature string `json:"signature"`
	Data      string `json:"data"`
	Source    *struct {
		Type      string `json:"type"`
		MediaType string `json:"media_type"`
		Data      string `json:"data"`
	} `json:"source"`
	Content json.RawMessage `json:"content"` // tool_result 内部可能嵌套图片块
}

// InspectMessages 对 Anthropic /v1/messages 请求体执行单次轻量特征提取，
// 包含 thinking.signature / redacted_thinking 血缘摘要与内联图片估算。
func InspectMessages(rawBody []byte, headers http.Header, turnCountMode string) (*RequestFeatures, error) {
	var p anthropicInspectPayload
	if err := json.Unmarshal(rawBody, &p); err != nil {
		return nil, err
	}

	feat := &RequestFeatures{
		Protocol:        ProtocolMessages,
		Model:           strings.TrimSpace(p.Model),
		Stream:          p.Stream,
		ReasoningEffort: inferAnthropicEffort(p.Thinking, p.OutputConfig),
		SessionKey:      extractGenericSessionKey("", p.Metadata, "", headers),
		BodyBytes:       len(rawBody),
	}

	inAssistantSpan := false
	digestSeen := make(map[string]struct{})

	for _, rawMsg := range p.Messages {
		var msg anthropicMessageHeader
		if err := json.Unmarshal(rawMsg, &msg); err != nil {
			continue
		}

		isAssistant := strings.EqualFold(strings.TrimSpace(msg.Role), "assistant")
		if isAssistant {
			if !inAssistantSpan {
				feat.GroupedTurns++
				inAssistantSpan = true
			}
			feat.RawAssistantItems++
		} else {
			inAssistantSpan = false
		}

		trimmed := strings.TrimSpace(string(msg.Content))
		if !strings.HasPrefix(trimmed, "[") {
			continue
		}
		var blocks []anthropicContentBlock
		if err := json.Unmarshal(msg.Content, &blocks); err != nil {
			continue
		}
		scanAnthropicBlocks(blocks, feat, digestSeen)
	}

	if strings.EqualFold(strings.TrimSpace(turnCountMode), "raw_assistant_items") && feat.RawAssistantItems > feat.GroupedTurns {
		feat.TurnCount = feat.RawAssistantItems
	} else {
		feat.TurnCount = feat.GroupedTurns
	}

	return feat, nil
}

func scanAnthropicBlocks(blocks []anthropicContentBlock, feat *RequestFeatures, digestSeen map[string]struct{}) {
	for _, blk := range blocks {
		bt := strings.ToLower(strings.TrimSpace(blk.Type))
		switch bt {
		case "thinking":
			if sig := strings.TrimSpace(blk.Signature); sig != "" {
				feat.HasEncryptedReasoning = true
				d := EncryptedDigest("sig:" + sig)
				if _, exists := digestSeen[d]; !exists {
					digestSeen[d] = struct{}{}
					feat.EncryptedItemDigests = append(feat.EncryptedItemDigests, d)
				}
			}
		case "redacted_thinking":
			if data := strings.TrimSpace(blk.Data); data != "" {
				feat.HasEncryptedReasoning = true
				d := EncryptedDigest("redacted:" + data)
				if _, exists := digestSeen[d]; !exists {
					digestSeen[d] = struct{}{}
					feat.EncryptedItemDigests = append(feat.EncryptedItemDigests, d)
				}
			}
		case "image":
			if blk.Source != nil && strings.EqualFold(blk.Source.Type, "base64") && blk.Source.Data != "" {
				sz := EstimateBase64Bytes(blk.Source.Data)
				feat.ImageCount++
				if sz > feat.MaxImageBytes {
					feat.MaxImageBytes = sz
				}
			}
		case "tool_result":
			trimmed := strings.TrimSpace(string(blk.Content))
			if strings.HasPrefix(trimmed, "[") {
				var nested []anthropicContentBlock
				if err := json.Unmarshal(blk.Content, &nested); err == nil {
					scanAnthropicBlocks(nested, feat, digestSeen)
				}
			}
		}
	}
}

func inferAnthropicEffort(th *anthropicThink, outCfg *anthropicOutCfg) string {
	if outCfg != nil && strings.TrimSpace(outCfg.Effort) != "" {
		return strings.ToLower(strings.TrimSpace(outCfg.Effort))
	}
	if th == nil {
		return ""
	}
	t := strings.ToLower(strings.TrimSpace(th.Type))
	if t == "disabled" {
		return "none"
	}
	if t == "adaptive" {
		return "high"
	}
	if t == "enabled" {
		switch {
		case th.BudgetTokens >= 16000:
			return "xhigh"
		case th.BudgetTokens >= 8000:
			return "high"
		case th.BudgetTokens >= 2000:
			return "medium"
		default:
			return "low"
		}
	}
	return ""
}

func extractGenericSessionKey(promptCacheKey string, metadata map[string]any, userField string, headers http.Header) string {
	if k := strings.TrimSpace(promptCacheKey); k != "" {
		return k
	}
	if k := headerCaseInsensitive(headers, "session-id", "session_id"); k != "" {
		return k
	}
	if k := headerCaseInsensitive(headers, "thread-id", "thread_id"); k != "" {
		return k
	}
	if metadata != nil {
		for _, field := range []string{"session_id", "thread_id", "user_id"} {
			if v, ok := metadata[field]; ok {
				if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
					return strings.TrimSpace(s)
				}
			}
		}
	}
	if k := strings.TrimSpace(userField); k != "" {
		return k
	}
	return ""
}
