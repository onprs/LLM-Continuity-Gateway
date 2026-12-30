package sanitizer

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"
	"strings"
	"sync"
	"time"

	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"

	"llm-continuity-gateway/internal/config"
	"llm-continuity-gateway/internal/inspector"
)

// ImageCache 为自适应压缩后的图片提供按字节容量与 TTL 淘汰的进程内 LRU 缓存。
type ImageCache struct {
	mu       sync.Mutex
	maxBytes int64
	ttl      time.Duration
	curBytes int64
	ll       *list.List
	entries  map[string]*list.Element
	hits     int64
	misses   int64
}

type imgCacheEntry struct {
	key       string
	value     string
	sizeBytes int64
	expiresAt time.Time
}

// NewImageCache 创建图片压缩缓存。
func NewImageCache(maxBytes int64, ttl time.Duration) *ImageCache {
	if maxBytes <= 0 {
		maxBytes = 64 << 20
	}
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	return &ImageCache{
		maxBytes: maxBytes,
		ttl:      ttl,
		ll:       list.New(),
		entries:  make(map[string]*list.Element),
	}
}

// UpdateLimits 动态更新缓存容量与 TTL。
func (c *ImageCache) UpdateLimits(maxBytes int64, ttl time.Duration) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if maxBytes > 0 {
		c.maxBytes = maxBytes
	}
	if ttl > 0 {
		c.ttl = ttl
	}
	c.evictLocked(time.Now())
}

// Stats 返回缓存命中统计。
func (c *ImageCache) Stats() (hits, misses, curBytes int64) {
	if c == nil {
		return 0, 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses, c.curBytes
}

func (c *ImageCache) Get(key string) (string, bool) {
	if c == nil {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[key]
	if !ok {
		c.misses++
		return "", false
	}
	ent := elem.Value.(*imgCacheEntry)
	if !ent.expiresAt.After(time.Now()) {
		c.removeLocked(elem)
		c.misses++
		return "", false
	}
	c.hits++
	c.ll.MoveToFront(elem)
	return ent.value, true
}

func (c *ImageCache) Put(key, value string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if int64(len(value)) > c.maxBytes {
		return
	}
	now := time.Now()
	if elem, ok := c.entries[key]; ok {
		ent := elem.Value.(*imgCacheEntry)
		c.curBytes -= ent.sizeBytes
		ent.value = value
		ent.sizeBytes = int64(len(value))
		ent.expiresAt = now.Add(c.ttl)
		c.curBytes += ent.sizeBytes
		c.ll.MoveToFront(elem)
	} else {
		ent := &imgCacheEntry{
			key:       key,
			value:     value,
			sizeBytes: int64(len(value)),
			expiresAt: now.Add(c.ttl),
		}
		elem := c.ll.PushFront(ent)
		c.entries[key] = elem
		c.curBytes += ent.sizeBytes
	}
	c.evictLocked(now)
}

func (c *ImageCache) removeLocked(elem *list.Element) {
	c.ll.Remove(elem)
	ent := elem.Value.(*imgCacheEntry)
	c.curBytes -= ent.sizeBytes
	delete(c.entries, ent.key)
}

func (c *ImageCache) evictLocked(now time.Time) {
	for c.curBytes > c.maxBytes {
		back := c.ll.Back()
		if back == nil {
			break
		}
		c.removeLocked(back)
	}
	for i := 0; i < 8; i++ {
		back := c.ll.Back()
		if back == nil {
			break
		}
		ent := back.Value.(*imgCacheEntry)
		if ent.expiresAt.After(now) {
			break
		}
		c.removeLocked(back)
	}
}

// AdaptImages 遍历 input 项并将超出单图字节上限的内联图片压缩至安全余量以内。
func AdaptImages(
	items []json.RawMessage,
	limitBytes int64,
	cfg config.ImageAdaptationConfig,
	cache *ImageCache,
) (out []json.RawMessage, compressedCount int, changed bool) {
	if limitBytes <= 0 || !config.BoolVal(cfg.Enabled, true) {
		return items, 0, false
	}
	ratio := cfg.SafetyMarginRatio
	if ratio <= 0 || ratio > 1 {
		ratio = 0.95
	}
	targetBytes := int64(float64(limitBytes) * ratio)
	if targetBytes < 1024 {
		targetBytes = 1024
	}

	out = make([]json.RawMessage, len(items))
	for i, raw := range items {
		// 热路径剪枝：不包含内联图片的项直接原样复用。
		if !bytes.Contains(raw, []byte("data:image/")) {
			out[i] = raw
			continue
		}
		var node any
		if err := json.Unmarshal(raw, &node); err != nil {
			out[i] = raw
			continue
		}
		itemChanged := false
		count := rewriteImagesInNode(node, targetBytes, cfg, cache, &itemChanged)
		if itemChanged {
			if encoded, err := json.Marshal(node); err == nil {
				out[i] = encoded
				changed = true
				compressedCount += count
				continue
			}
		}
		out[i] = raw
	}
	return out, compressedCount, changed
}

func rewriteImagesInNode(v any, targetBytes int64, cfg config.ImageAdaptationConfig, cache *ImageCache, changed *bool) int {
	compressed := 0
	switch node := v.(type) {
	case map[string]any:
		for k, child := range node {
			if k == "image_url" || k == "url" || k == "file_data" {
				if s, ok := child.(string); ok {
					if est, isImg := inspector.EstimateDataURLBytes(s); isImg && est > targetBytes {
						if next, err := compressDataURLImage(s, targetBytes, cfg, cache); err == nil && next != "" {
							node[k] = next
							*changed = true
							compressed++
							continue
						}
					}
				}
			}
			compressed += rewriteImagesInNode(child, targetBytes, cfg, cache, changed)
		}
	case []any:
		for _, elem := range node {
			compressed += rewriteImagesInNode(elem, targetBytes, cfg, cache, changed)
		}
	}
	return compressed
}

func compressDataURLImage(dataURL string, targetBytes int64, cfg config.ImageAdaptationConfig, cache *ImageCache) (string, error) {
	idx := strings.Index(dataURL, ";base64,")
	if idx < 0 {
		return "", errors.New("非 base64 内联图片")
	}

	b64Part := strings.TrimSpace(dataURL[idx+len(";base64,"):])
	compressedB64, changed, err := compressBase64Image(b64Part, targetBytes, cfg, cache)
	if err != nil {
		return "", err
	}
	if !changed {
		return dataURL, nil
	}
	return "data:image/jpeg;base64," + compressedB64, nil
}

// compressBase64Image 将原始 base64 编码图片自适应缩放重编码为小于 targetBytes 的 JPEG base64 字符串。
// 供 OpenAI data URL 与 Anthropic source.base64 共用同一套压缩与 LRU 缓存。
func compressBase64Image(b64Part string, targetBytes int64, cfg config.ImageAdaptationConfig, cache *ImageCache) (string, bool, error) {
	b64Part = strings.TrimSpace(b64Part)
	hashSum := sha256.Sum256([]byte(b64Part))
	cacheKey := fmt.Sprintf("b64:%s:%d", hex.EncodeToString(hashSum[:]), targetBytes)
	if cached, ok := cache.Get(cacheKey); ok {
		return cached, true, nil
	}

	decoded, err := base64.StdEncoding.DecodeString(b64Part)
	if err != nil {
		cleaned := strings.NewReplacer("\r", "", "\n", "", " ", "", "\t", "").Replace(b64Part)
		decoded, err = base64.StdEncoding.DecodeString(cleaned)
		if err != nil {
			return "", false, fmt.Errorf("解码图片 base64 失败: %w", err)
		}
	}
	if int64(len(decoded)) <= targetBytes {
		return b64Part, false, nil
	}

	srcImg, _, err := image.Decode(bytes.NewReader(decoded))
	if err != nil {
		return "", false, fmt.Errorf("解析图片格式失败: %w", err)
	}

	// 统一转换到不透明白色背景的 RGBA，防止带透明通道的 PNG 转 JPEG 出现黑底。
	baseImg := flattenToOpaqueRGBA(srcImg)
	maxDim := cfg.MaxDimension
	if maxDim <= 0 {
		maxDim = 2048
	}
	if bounds := baseImg.Bounds(); bounds.Dx() > maxDim || bounds.Dy() > maxDim {
		baseImg = resizeProportionally(baseImg, maxDim)
	}

	qualities := cfg.QualitySteps
	if len(qualities) == 0 {
		qualities = []int{85, 75, 65, 55}
	}

	curMax := max(baseImg.Bounds().Dx(), baseImg.Bounds().Dy())
	dimSteps := []int{curMax}
	for _, step := range []int{1536, 1280, 1024, 768, 512, 384, 256} {
		if step < curMax {
			dimSteps = append(dimSteps, step)
		}
	}

	var bestBuf []byte
	for _, dim := range dimSteps {
		workImg := baseImg
		if dim < curMax {
			workImg = resizeProportionally(baseImg, dim)
		}
		for _, q := range qualities {
			encoded, err := encodeJPEG(workImg, q)
			if err != nil {
				continue
			}
			if len(bestBuf) == 0 || len(encoded) < len(bestBuf) {
				bestBuf = encoded
			}
			if int64(len(encoded)) < targetBytes {
				result := base64.StdEncoding.EncodeToString(encoded)
				cache.Put(cacheKey, result)
				return result, true, nil
			}
		}
		for _, q := range []int{45, 35, 25} {
			encoded, err := encodeJPEG(workImg, q)
			if err != nil {
				continue
			}
			if len(bestBuf) == 0 || len(encoded) < len(bestBuf) {
				bestBuf = encoded
			}
			if int64(len(encoded)) < targetBytes {
				result := base64.StdEncoding.EncodeToString(encoded)
				cache.Put(cacheKey, result)
				return result, true, nil
			}
		}
	}

	if len(bestBuf) > 0 && int64(len(bestBuf)) < int64(len(decoded)) {
		result := base64.StdEncoding.EncodeToString(bestBuf)
		cache.Put(cacheKey, result)
		return result, true, nil
	}
	return "", false, errors.New("无法将图片压缩至目标字节上限以内")
}

func flattenToOpaqueRGBA(src image.Image) *image.RGBA {
	b := src.Bounds()
	dst := image.NewRGBA(image.Rect(0, 0, b.Dx(), b.Dy()))
	// 铺白底后再合成原图。
	draw.Draw(dst, dst.Bounds(), &image.Uniform{C: color.White}, image.Point{}, draw.Src)
	draw.Draw(dst, dst.Bounds(), src, b.Min, draw.Over)
	return dst
}

func resizeProportionally(src *image.RGBA, maxDim int) *image.RGBA {
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	if w <= maxDim && h <= maxDim {
		return src
	}
	var newW, newH int
	if w >= h {
		newW = maxDim
		newH = max(1, int(float64(h)*float64(maxDim)/float64(w)))
	} else {
		newH = maxDim
		newW = max(1, int(float64(w)*float64(maxDim)/float64(h)))
	}
	dst := image.NewRGBA(image.Rect(0, 0, newW, newH))
	draw.CatmullRom.Scale(dst, dst.Bounds(), src, b, draw.Over, nil)
	return dst
}

func encodeJPEG(img image.Image, quality int) ([]byte, error) {
	if quality < 1 {
		quality = 1
	}
	if quality > 100 {
		quality = 100
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: quality}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
