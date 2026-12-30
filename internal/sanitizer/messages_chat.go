package sanitizer

import (
	"bytes"
	"encoding/json"
	"strings"

	"llm-continuity-gateway/internal/config"
	"llm-continuity-gateway/internal/inspector"
)

// prepareChatPayload 针对 OpenAI /v1/chat/completions 执行推理密文清理与超限图片自适应压缩。
func (s *Sanitizer) prepareChatPayload(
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

	// 1. 清理 Chat 兼容扩展中的 encrypted_content / reasoning_details
	if needStripEnc {
		nextMsgs, stripped, didStrip := StripChatEncryptedReasoning(messages, flags.StripAllEncrypted, flags.WatermarkDigests)
		if didStrip {
			messages = nextMsgs
			changed = true
			res.StrippedDigests = stripped
			res.Mutations = append(res.Mutations, "strip_encrypted")
			res.ContinuityActions = append(res.ContinuityActions, "strip-encrypted")
		}
	}

	// 2. 超限内联图片压缩（复用 data:image/...;base64,... 通用适配引擎）
	if needCompressImg {
		nextMsgs, cnt, didImg := AdaptImages(messages, flags.TargetMaxImageBytes, cfg.Continuity.ImageAdaptation, s.imageCache)
		if didImg && cnt > 0 {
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

// StripChatEncryptedReasoning 清理 Chat Completions messages 中不可跨商解密的推理扩展字段。
func StripChatEncryptedReasoning(
	messages []json.RawMessage,
	stripAll bool,
	watermarkDigests map[string]struct{},
) (out []json.RawMessage, strippedDigests []string, changed bool) {
	if !stripAll && len(watermarkDigests) == 0 {
		return messages, nil, false
	}

	out = make([]json.RawMessage, len(messages))
	for i, raw := range messages {
		if !bytes.Contains(raw, []byte("encrypted_content")) && !bytes.Contains(raw, []byte("reasoning_details")) {
			out[i] = raw
			continue
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil {
			out[i] = raw
			continue
		}
		msgChanged := false

		if rawEnc, ok := obj["encrypted_content"]; ok {
			var enc string
			if err := json.Unmarshal(rawEnc, &enc); err == nil && strings.TrimSpace(enc) != "" {
				d := inspector.EncryptedDigest(enc)
				_, inWM := watermarkDigests[d]
				if stripAll || inWM {
					delete(obj, "encrypted_content")
					strippedDigests = append(strippedDigests, d)
					msgChanged = true
				}
			}
		}
		if rawRD, ok := obj["reasoning_details"]; ok {
			trimmed := strings.TrimSpace(string(rawRD))
			if trimmed != "" && trimmed != "null" && trimmed != "[]" {
				d := inspector.EncryptedDigest("rd:" + trimmed)
				_, inWM := watermarkDigests[d]
				if stripAll || inWM {
					delete(obj, "reasoning_details")
					strippedDigests = append(strippedDigests, d)
					msgChanged = true
				}
			}
		}

		if msgChanged {
			changed = true
			if encoded, err := json.Marshal(obj); err == nil {
				out[i] = encoded
				continue
			}
		}
		out[i] = raw
	}
	return out, strippedDigests, changed
}
