package sanitizer

import (
	"encoding/json"
	"strings"

	"llm-continuity-gateway/internal/inspector"
)

type reasoningEnvelope struct {
	Type             string `json:"type"`
	EncryptedContent string `json:"encrypted_content"`
}

// StripEncryptedReasoning 按策略剥离 Responses input 中的加密推理块。
// 当 stripAll 为 true 时剥离全部含 encrypted_content 的 reasoning 项；
// 否则仅剥离命中 watermarkDigests 水位线集合的历史项。
func StripEncryptedReasoning(
	items []json.RawMessage,
	stripAll bool,
	watermarkDigests map[string]struct{},
	strategy string,
) (out []json.RawMessage, strippedDigests []string, changed bool) {
	if !stripAll && len(watermarkDigests) == 0 {
		return items, nil, false
	}

	out = make([]json.RawMessage, 0, len(items))
	for _, raw := range items {
		var env reasoningEnvelope
		if err := json.Unmarshal(raw, &env); err != nil || !strings.EqualFold(env.Type, "reasoning") || strings.TrimSpace(env.EncryptedContent) == "" {
			out = append(out, raw)
			continue
		}

		digest := inspector.EncryptedDigest(env.EncryptedContent)
		shouldStrip := stripAll
		if !shouldStrip {
			_, shouldStrip = watermarkDigests[digest]
		}
		if !shouldStrip {
			out = append(out, raw)
			continue
		}

		changed = true
		strippedDigests = append(strippedDigests, digest)

		if strings.EqualFold(strategy, "strip_field") {
			var obj map[string]json.RawMessage
			if err := json.Unmarshal(raw, &obj); err == nil {
				delete(obj, "encrypted_content")
				if encoded, err := json.Marshal(obj); err == nil {
					out = append(out, encoded)
					continue
				}
			}
		}
		// 默认策略 drop_item：整条移除该加密 reasoning 项，保留全部用户消息、助手回复与工具调用链。
	}
	return out, strippedDigests, changed
}
