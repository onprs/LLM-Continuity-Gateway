package sanitizer

import (
	"bytes"
	"encoding/json"
	"strings"

	"llm-continuity-gateway/internal/config"
	"llm-continuity-gateway/internal/inspector"
)

// prepareAnthropicPayload 针对 Anthropic /v1/messages 请求执行 thinking signature 剥离与 base64 图片自适应压缩。
func (s *Sanitizer) prepareAnthropicPayload(
	top map[string]json.RawMessage,
	cfg *config.Config,
	flags MutationFlags,
	needStripEnc bool,
	needCompressImg bool,
	res *PreparedPayload,
) (bool, error) {
	rawMsgs, ok := top["messages"]
	if !ok || !strings.HasPrefix(strings.TrimSpace(string(rawMsgs)), "[") {
		return false, nil
	}
	var messages []json.RawMessage
	if err := json.Unmarshal(rawMsgs, &messages); err != nil {
		return false, nil
	}

	changed := false

	// 1. Anthropic thinking.signature 与 redacted_thinking 血缘剥离（保留全部可见对话文本与工具调用链）
	if needStripEnc {
		nextMsgs, stripped, didStrip := StripAnthropicThinkingSignatures(
			messages,
			flags.StripAllEncrypted,
			flags.WatermarkDigests,
			cfg.Continuity.EncryptedReasoning.Strategy,
		)
		if didStrip {
			messages = nextMsgs
			changed = true
			res.StrippedDigests = stripped
			res.Mutations = append(res.Mutations, "strip_encrypted")
			res.ContinuityActions = append(res.ContinuityActions, "strip-thinking-signature")
		}
	}

	// 2. Anthropic base64 图片块自适应缩放压缩
	if needCompressImg {
		nextMsgs, count, didImg := AdaptAnthropicImages(
			messages,
			flags.TargetMaxImageBytes,
			cfg.Continuity.ImageAdaptation,
			s.imageCache,
		)
		if didImg && count > 0 {
			messages = nextMsgs
			changed = true
			res.Mutations = append(res.Mutations, "image_compress")
			res.ContinuityActions = append(res.ContinuityActions, "image-compress")
		}
	}

	if !changed {
		return false, nil
	}
	encodedMsgs, err := json.Marshal(messages)
	if err != nil {
		return false, err
	}
	top["messages"] = encodedMsgs
	return true, nil
}

// StripAnthropicThinkingSignatures 剥离 Anthropic messages 中的 thinking（带 signature）与 redacted_thinking 块。
func StripAnthropicThinkingSignatures(
	messages []json.RawMessage,
	stripAll bool,
	watermarkDigests map[string]struct{},
	strategy string,
) (out []json.RawMessage, strippedDigests []string, changed bool) {
	if !stripAll && len(watermarkDigests) == 0 {
		return messages, nil, false
	}

	out = make([]json.RawMessage, len(messages))
	for i, rawMsg := range messages {
		if !bytes.Contains(rawMsg, []byte("thinking")) {
			out[i] = rawMsg
			continue
		}
		var msgObj map[string]json.RawMessage
		if err := json.Unmarshal(rawMsg, &msgObj); err != nil {
			out[i] = rawMsg
			continue
		}
		rawContent, ok := msgObj["content"]
		if !ok || !strings.HasPrefix(strings.TrimSpace(string(rawContent)), "[") {
			out[i] = rawMsg
			continue
		}
		var blocks []json.RawMessage
		if err := json.Unmarshal(rawContent, &blocks); err != nil {
			out[i] = rawMsg
			continue
		}

		msgChanged := false
		kept := make([]json.RawMessage, 0, len(blocks))
		for _, rawBlk := range blocks {
			var blkMeta struct {
				Type      string `json:"type"`
				Signature string `json:"signature"`
				Data      string `json:"data"`
			}
			if err := json.Unmarshal(rawBlk, &blkMeta); err != nil {
				kept = append(kept, rawBlk)
				continue
			}

			bt := strings.ToLower(strings.TrimSpace(blkMeta.Type))
			var digest string
			switch bt {
			case "thinking":
				if sig := strings.TrimSpace(blkMeta.Signature); sig != "" {
					digest = inspector.EncryptedDigest("sig:" + sig)
				}
			case "redacted_thinking":
				if data := strings.TrimSpace(blkMeta.Data); data != "" {
					digest = inspector.EncryptedDigest("redacted:" + data)
				}
			}

			if digest == "" {
				kept = append(kept, rawBlk)
				continue
			}
			shouldStrip := stripAll
			if !shouldStrip {
				_, shouldStrip = watermarkDigests[digest]
			}
			if !shouldStrip {
				kept = append(kept, rawBlk)
				continue
			}

			msgChanged = true
			changed = true
			strippedDigests = append(strippedDigests, digest)

			if bt == "thinking" && strings.EqualFold(strategy, "strip_field") {
				var blkObj map[string]json.RawMessage
				if err := json.Unmarshal(rawBlk, &blkObj); err == nil {
					delete(blkObj, "signature")
					if enc, err := json.Marshal(blkObj); err == nil {
						kept = append(kept, enc)
					}
				}
			}
			// 默认策略 drop_item：整块移除无效 thinking / redacted_thinking，保留全部 text 与 tool_use 块。
		}

		if !msgChanged {
			out[i] = rawMsg
			continue
		}
		// 防止 assistant 消息仅含 thinking 块被剥离后出现空 content 数组导致 Anthropic 400。
		if len(kept) == 0 {
			placeholder, _ := json.Marshal(map[string]any{
				"type": "text",
				"text": "[previous thinking omitted after provider switch]",
			})
			kept = append(kept, placeholder)
		}
		if encContent, err := json.Marshal(kept); err == nil {
			msgObj["content"] = encContent
			if encMsg, err := json.Marshal(msgObj); err == nil {
				out[i] = encMsg
				continue
			}
		}
		out[i] = rawMsg
	}
	return out, strippedDigests, changed
}

// AdaptAnthropicImages 压缩 Anthropic messages 中的超限 base64 图片块（含 tool_result 嵌套图片）。
func AdaptAnthropicImages(
	messages []json.RawMessage,
	limitBytes int64,
	cfg config.ImageAdaptationConfig,
	cache *ImageCache,
) (out []json.RawMessage, compressedCount int, changed bool) {
	if limitBytes <= 0 || !config.BoolVal(cfg.Enabled, true) {
		return messages, 0, false
	}
	ratio := cfg.SafetyMarginRatio
	if ratio <= 0 || ratio > 1 {
		ratio = 0.95
	}
	targetBytes := int64(float64(limitBytes) * ratio)
	if targetBytes < 1024 {
		targetBytes = 1024
	}

	out = make([]json.RawMessage, len(messages))
	for i, raw := range messages {
		if !bytes.Contains(raw, []byte(`"base64"`)) {
			out[i] = raw
			continue
		}
		var node any
		if err := json.Unmarshal(raw, &node); err != nil {
			out[i] = raw
			continue
		}
		itemChanged := false
		cnt := rewriteAnthropicImageNode(node, targetBytes, cfg, cache, &itemChanged)
		if itemChanged {
			if encoded, err := json.Marshal(node); err == nil {
				out[i] = encoded
				changed = true
				compressedCount += cnt
				continue
			}
		}
		out[i] = raw
	}
	return out, compressedCount, changed
}

func rewriteAnthropicImageNode(v any, targetBytes int64, cfg config.ImageAdaptationConfig, cache *ImageCache, changed *bool) int {
	compressed := 0
	switch node := v.(type) {
	case map[string]any:
		if t, _ := node["type"].(string); strings.EqualFold(t, "image") {
			if src, ok := node["source"].(map[string]any); ok {
				st, _ := src["type"].(string)
				data, _ := src["data"].(string)
				if strings.EqualFold(st, "base64") && data != "" && inspector.EstimateBase64Bytes(data) > targetBytes {
					if nextB64, didChange, err := compressBase64Image(data, targetBytes, cfg, cache); err == nil && didChange {
						src["media_type"] = "image/jpeg"
						src["data"] = nextB64
						*changed = true
						return 1
					}
				}
			}
		}
		for _, child := range node {
			compressed += rewriteAnthropicImageNode(child, targetBytes, cfg, cache, changed)
		}
	case []any:
		for _, elem := range node {
			compressed += rewriteAnthropicImageNode(elem, targetBytes, cfg, cache, changed)
		}
	}
	return compressed
}
