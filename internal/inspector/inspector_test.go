package inspector

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"testing"
)

func TestInspectFeatures(t *testing.T) {
	imgBytes := make([]byte, 3000)
	dataURL := "data:image/png;base64," + base64.StdEncoding.EncodeToString(imgBytes)

	payload := map[string]any{
		"model":            "gpt-test",
		"stream":           true,
		"prompt_cache_key": "sess-from-cache-key",
		"reasoning":        map[string]any{"effort": "XHIGH"},
		"input": []any{
			map[string]any{"type": "message", "role": "user", "content": []any{
				map[string]any{"type": "input_text", "text": "look"},
				map[string]any{"type": "input_image", "image_url": dataURL},
			}},
			map[string]any{"type": "reasoning", "encrypted_content": "cipher-abc-123"},
			map[string]any{"type": "function_call", "name": "read_file", "call_id": "c1", "arguments": "{}"},
			map[string]any{"type": "function_call_output", "call_id": "c1", "output": "ok"},
			map[string]any{"type": "message", "role": "assistant", "content": "done"},
		},
	}
	raw, _ := json.Marshal(payload)

	feat, err := Inspect(raw, http.Header{}, "grouped_turns")
	if err != nil {
		t.Fatalf("Inspect 失败: %v", err)
	}
	if feat.Model != "gpt-test" || !feat.Stream || feat.ReasoningEffort != "xhigh" {
		t.Fatalf("基础字段提取错误: %+v", feat)
	}
	if feat.SessionKey != "sess-from-cache-key" {
		t.Fatalf("SessionKey 提取错误: %q", feat.SessionKey)
	}
	if feat.TurnCount != 2 || feat.GroupedTurns != 2 || feat.RawAssistantItems != 2 {
		t.Fatalf("TurnCount 期望 2, 实际 %+v", feat)
	}
	if !feat.HasEncryptedReasoning || len(feat.EncryptedItemDigests) != 1 {
		t.Fatalf("密文推理特征提取错误: %+v", feat)
	}
	if feat.ImageCount != 1 || feat.MaxImageBytes != 3000 {
		t.Fatalf("图片字节估算错误: count=%d max=%d", feat.ImageCount, feat.MaxImageBytes)
	}
}

func TestSessionKeyPriority(t *testing.T) {
	body := []byte(`{"model":"m1","metadata":{"user_id":"u1","session_id":"meta-sess"}}`)

	h := http.Header{}
	h["Session_id"] = []string{"hdr-session-underscore"}
	h.Set("Thread-Id", "hdr-thread")
	feat, err := Inspect(body, h, "grouped_turns")
	if err != nil {
		t.Fatal(err)
	}
	if feat.SessionKey != "hdr-session-underscore" {
		t.Fatalf("Session_id 优先级应高于 Thread-Id 与 metadata, 实际 %q", feat.SessionKey)
	}

	h2 := http.Header{}
	h2.Set("Thread-Id", "hdr-thread")
	feat2, _ := Inspect(body, h2, "grouped_turns")
	if feat2.SessionKey != "hdr-thread" {
		t.Fatalf("Thread-Id 优先级应高于 metadata, 实际 %q", feat2.SessionKey)
	}

	feat3, _ := Inspect(body, http.Header{}, "grouped_turns")
	if feat3.SessionKey != "meta-sess" {
		t.Fatalf("应回退 metadata.session_id, 实际 %q", feat3.SessionKey)
	}
}
