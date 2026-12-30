package inspector

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"testing"
)

func TestInspectMessagesAnthropic(t *testing.T) {
	imgB64 := base64.StdEncoding.EncodeToString(make([]byte, 4096))
	payload := map[string]any{
		"model":      "claude-sonnet-4-5",
		"max_tokens": 2048,
		"stream":     true,
		"thinking":   map[string]any{"type": "enabled", "budget_tokens": 16000},
		"metadata":   map[string]any{"user_id": "anth-user-1"},
		"messages": []any{
			map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "text", "text": "check screenshot"},
					map[string]any{"type": "image", "source": map[string]any{
						"type": "base64", "media_type": "image/png", "data": imgB64,
					}},
				},
			},
			map[string]any{
				"role": "assistant",
				"content": []any{
					map[string]any{"type": "thinking", "thinking": "step 1", "signature": "sig_v1_abc"},
					map[string]any{"type": "redacted_thinking", "data": "redacted_blob_xyz"},
					map[string]any{"type": "text", "text": "done"},
				},
			},
			map[string]any{
				"role":    "user",
				"content": "next",
			},
		},
	}
	raw, _ := json.Marshal(payload)

	feat, err := InspectByProtocol(ProtocolMessages, raw, http.Header{}, "grouped_turns")
	if err != nil {
		t.Fatalf("InspectMessages 失败: %v", err)
	}
	if feat.Protocol != ProtocolMessages || feat.Model != "claude-sonnet-4-5" || !feat.Stream {
		t.Fatalf("基础特征异常: %+v", feat)
	}
	if feat.ReasoningEffort != "xhigh" {
		t.Fatalf("budget_tokens=16000 应映射为 xhigh, 实际 %q", feat.ReasoningEffort)
	}
	if feat.SessionKey != "anth-user-1" || feat.TurnCount != 1 {
		t.Fatalf("SessionKey 或 TurnCount 异常: %+v", feat)
	}
	if !feat.HasEncryptedReasoning || len(feat.EncryptedItemDigests) != 2 {
		t.Fatalf("应识别 thinking signature 与 redacted_thinking 共 2 个摘要: %+v", feat)
	}
	if feat.ImageCount != 1 || feat.MaxImageBytes != 4096 {
		t.Fatalf("Anthropic base64 图片估算异常: count=%d max=%d", feat.ImageCount, feat.MaxImageBytes)
	}
}

func TestInspectChatCompletions(t *testing.T) {
	imgURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(make([]byte, 2048))
	payload := map[string]any{
		"model":            "gpt-chat",
		"stream":           true,
		"reasoning_effort": "high",
		"user":             "chat-sess-9",
		"messages": []any{
			map[string]any{"role": "system", "content": "be concise"},
			map[string]any{"role": "user", "content": []any{
				map[string]any{"type": "text", "text": "see"},
				map[string]any{"type": "image_url", "image_url": map[string]any{"url": imgURL}},
			}},
			map[string]any{"role": "assistant", "content": "ok", "encrypted_content": "chat_cipher_1"},
		},
	}
	raw, _ := json.Marshal(payload)

	feat, err := InspectByProtocol(ProtocolChatCompletions, raw, http.Header{}, "grouped_turns")
	if err != nil {
		t.Fatalf("InspectChatCompletions 失败: %v", err)
	}
	if feat.Protocol != ProtocolChatCompletions || feat.ReasoningEffort != "high" || feat.SessionKey != "chat-sess-9" {
		t.Fatalf("Chat 特征异常: %+v", feat)
	}
	if feat.TurnCount != 1 || feat.ImageCount != 1 || feat.MaxImageBytes != 2048 || !feat.HasEncryptedReasoning {
		t.Fatalf("Chat 轮数/图片/密文识别异常: %+v", feat)
	}
}
