package inspector

import (
	"encoding/json"
	"net/http"
	"strings"
)

type chatInspectPayload struct {
	Model           string            `json:"model"`
	Stream          bool              `json:"stream"`
	PromptCacheKey  string            `json:"prompt_cache_key"`
	ReasoningEffort string            `json:"reasoning_effort"`
	Reasoning       *reasoningBlock   `json:"reasoning"`
	Metadata        map[string]any    `json:"metadata"`
	User            string            `json:"user"`
	Messages        []json.RawMessage `json:"messages"`
}

type chatMessageHeader struct {
	Role             string          `json:"role"`
	EncryptedContent string          `json:"encrypted_content"`
	ReasoningDetails json.RawMessage `json:"reasoning_details"`
}

// InspectChatCompletions 对 OpenAI /v1/chat/completions 请求体执行单次轻量特征提取。
func InspectChatCompletions(rawBody []byte, headers http.Header, turnCountMode string) (*RequestFeatures, error) {
	var p chatInspectPayload
	if err := json.Unmarshal(rawBody, &p); err != nil {
		return nil, err
	}

	effort := strings.ToLower(strings.TrimSpace(p.ReasoningEffort))
	if effort == "" && p.Reasoning != nil {
		effort = strings.ToLower(strings.TrimSpace(p.Reasoning.Effort))
	}

	feat := &RequestFeatures{
		Protocol:        ProtocolChatCompletions,
		Model:           strings.TrimSpace(p.Model),
		Stream:          p.Stream,
		ReasoningEffort: effort,
		SessionKey:      extractGenericSessionKey(p.PromptCacheKey, p.Metadata, p.User, headers),
		BodyBytes:       len(rawBody),
	}

	inAssistantSpan := false
	digestSeen := make(map[string]struct{})

	for _, rawMsg := range p.Messages {
		var msg chatMessageHeader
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

		if enc := strings.TrimSpace(msg.EncryptedContent); enc != "" {
			feat.HasEncryptedReasoning = true
			d := EncryptedDigest(enc)
			if _, exists := digestSeen[d]; !exists {
				digestSeen[d] = struct{}{}
				feat.EncryptedItemDigests = append(feat.EncryptedItemDigests, d)
			}
		}
		if len(msg.ReasoningDetails) > 0 && string(msg.ReasoningDetails) != "null" && string(msg.ReasoningDetails) != "[]" {
			trimmed := strings.TrimSpace(string(msg.ReasoningDetails))
			if strings.Contains(trimmed, "encrypted") || strings.Contains(trimmed, "signature") || strings.Contains(trimmed, "data") {
				feat.HasEncryptedReasoning = true
				d := EncryptedDigest("rd:" + trimmed)
				if _, exists := digestSeen[d]; !exists {
					digestSeen[d] = struct{}{}
					feat.EncryptedItemDigests = append(feat.EncryptedItemDigests, d)
				}
			}
		}

		if strings.Contains(string(rawMsg), "data:image/") {
			var generic any
			if err := json.Unmarshal(rawMsg, &generic); err == nil {
				scanImages(generic, feat)
			}
		}
	}

	if strings.EqualFold(strings.TrimSpace(turnCountMode), "raw_assistant_items") && feat.RawAssistantItems > feat.GroupedTurns {
		feat.TurnCount = feat.RawAssistantItems
	} else {
		feat.TurnCount = feat.GroupedTurns
	}

	return feat, nil
}
