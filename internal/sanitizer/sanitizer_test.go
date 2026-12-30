package sanitizer

import (
	"bytes"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

func TestStripEncryptedFieldStrategy(t *testing.T) {
	items := []json.RawMessage{
		json.RawMessage(`{"type":"message","role":"user","content":"hi"}`),
		json.RawMessage(`{"type":"reasoning","id":"rs_1","encrypted_content":"secret-xyz","summary":[{"type":"summary_text","text":"thinking"}]}`),
	}

	out, digests, changed := StripEncryptedReasoning(items, true, nil, "strip_field")
	if !changed || len(digests) != 1 {
		t.Fatalf("strip_field 应成功剥离并产出摘要: changed=%v digests=%v", changed, digests)
	}
	if len(out) != 2 {
		t.Fatalf("strip_field 应保留原项结构, 实际长度 %d", len(out))
	}
	if bytes.Contains(out[1], []byte("encrypted_content")) {
		t.Fatalf("剥离后不应再包含 encrypted_content: %s", string(out[1]))
	}
	if !bytes.Contains(out[1], []byte("summary_text")) {
		t.Fatalf("剥离字段后应保留其他字段: %s", string(out[1]))
	}
}

func TestImageCacheConcurrentPutGetAndUpdateLimits(t *testing.T) {
	cache := NewImageCache(1024*1024, 5*time.Minute)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				cache.Put("k", "encoded-image-payload")
				_, _ = cache.Get("k")
				if j%10 == 0 {
					cache.UpdateLimits(int64(512*1024+id*1024), 10*time.Minute)
				}
			}
		}(i)
	}
	wg.Wait()
}
