package sanitizer

import (
	"encoding/json"
	"strings"

	"llm-continuity-gateway/internal/config"
	"llm-continuity-gateway/internal/inspector"
)

// MutationFlags 控制单次候选提供商尝试时要执行的协议与媒体级无损适配动作。
type MutationFlags struct {
	StripAllEncrypted   bool
	WatermarkDigests    map[string]struct{}
	TargetMaxImageBytes int64
}

// PreparedPayload 是为指定候选提供商适配后的最终请求载荷与变更审计信息。
type PreparedPayload struct {
	Body              []byte
	ContentType       string // 非空时覆写转发 Content-Type（如 multipart 重建后的新 boundary）
	EffectiveModel    string
	Mutations         []string
	ContinuityActions []string
	StrippedDigests   []string
}

// Sanitizer 负责按候选提供商自身约束与会话水位线对原始请求体执行无语义破坏的隔离副本改写。
type Sanitizer struct {
	imageCache *ImageCache
}

// New 创建 Sanitizer 实例。
func New(cfg *config.Config) *Sanitizer {
	imgCfg := cfg.Continuity.ImageAdaptation
	return &Sanitizer{
		imageCache: NewImageCache(imgCfg.CacheMaxBytes, imgCfg.CacheTTL.Std()),
	}
}

// UpdateConfig 热重载时更新图片缓存上限与 TTL。
func (s *Sanitizer) UpdateConfig(cfg *config.Config) {
	if s == nil || cfg == nil {
		return
	}
	imgCfg := cfg.Continuity.ImageAdaptation
	s.imageCache.UpdateLimits(imgCfg.CacheMaxBytes, imgCfg.CacheTTL.Std())
}

// ImageCacheStats 返回图片压缩缓存统计信息（供运维观测与测试验证）。
func (s *Sanitizer) ImageCacheStats() (hits, misses, curBytes int64) {
	if s == nil {
		return 0, 0, 0
	}
	return s.imageCache.Stats()
}

// PreparePayload 基于只读 rawBody 按目标候选商自身约束生成独立适配载荷；无需修改时零拷贝复用原载荷。
func (s *Sanitizer) PreparePayload(
	rawBody []byte,
	features *inspector.RequestFeatures,
	provider *config.ProviderConfig,
	cfg *config.Config,
	flags MutationFlags,
) (*PreparedPayload, error) {
	effectiveModel := features.Model
	if provider != nil {
		effectiveModel = provider.MapModel(features.Model)
	}
	needModelRewrite := effectiveModel != features.Model

	if features.Protocol == inspector.ProtocolGenericHTTP {
		return prepareGenericHTTPPayload(rawBody, features, effectiveModel, needModelRewrite)
	}

	needStripEnc := features.HasEncryptedReasoning && (flags.StripAllEncrypted || len(flags.WatermarkDigests) > 0)
	needCompressImg := config.BoolVal(cfg.Continuity.ImageAdaptation.Enabled, true) &&
		flags.TargetMaxImageBytes > 0 && features.MaxImageBytes > flags.TargetMaxImageBytes

	// 热路径：无需任何载荷改写时直接返回原始字节，避免 JSON 编解码分配。
	if !needModelRewrite && !needStripEnc && !needCompressImg {
		return &PreparedPayload{
			Body:           rawBody,
			EffectiveModel: effectiveModel,
		}, nil
	}

	var top map[string]json.RawMessage
	if err := json.Unmarshal(rawBody, &top); err != nil {
		return nil, err
	}

	res := &PreparedPayload{
		EffectiveModel: effectiveModel,
	}
	bodyChanged := false

	if needModelRewrite {
		encodedModel, err := json.Marshal(effectiveModel)
		if err != nil {
			return nil, err
		}
		top["model"] = encodedModel
		bodyChanged = true
		res.Mutations = append(res.Mutations, "model_map")
	}

	if needStripEnc || needCompressImg {
		switch features.Protocol {
		case inspector.ProtocolMessages:
			changed, err := s.prepareAnthropicPayload(top, cfg, flags, needStripEnc, needCompressImg, res)
			if err != nil {
				return nil, err
			}
			if changed {
				bodyChanged = true
			}

		case inspector.ProtocolChatCompletions:
			changed, err := s.prepareChatPayload(top, cfg, flags, needStripEnc, needCompressImg, res)
			if err != nil {
				return nil, err
			}
			if changed {
				bodyChanged = true
			}

		default: // OpenAI Responses API
			if rawInput, ok := top["input"]; ok && strings.HasPrefix(strings.TrimSpace(string(rawInput)), "[") {
				var items []json.RawMessage
				if err := json.Unmarshal(rawInput, &items); err == nil {
					inputChanged := false

					// 1. 加密推理项剥离（事前跨商剥离 / 水位线预剥离 / 事后全量剥离，100% 保留可见文本与工具调用链）
					if needStripEnc {
						var stripped []string
						var changed bool
						items, stripped, changed = StripEncryptedReasoning(
							items,
							flags.StripAllEncrypted,
							flags.WatermarkDigests,
							cfg.Continuity.EncryptedReasoning.Strategy,
						)
						if changed {
							inputChanged = true
							res.StrippedDigests = stripped
							res.Mutations = append(res.Mutations, "strip_encrypted")
							res.ContinuityActions = append(res.ContinuityActions, "strip-encrypted")
						}
					}

					// 2. 超限内联图片自适应压缩（带 SHA-256 内容缓存，不破坏 Prompt Cache）
					if needCompressImg {
						var compressed int
						var changed bool
						items, compressed, changed = AdaptImages(
							items,
							flags.TargetMaxImageBytes,
							cfg.Continuity.ImageAdaptation,
							s.imageCache,
						)
						if changed && compressed > 0 {
							inputChanged = true
							res.Mutations = append(res.Mutations, "image_compress")
							res.ContinuityActions = append(res.ContinuityActions, "image-compress")
						}
					}

					if inputChanged {
						encodedInput, err := json.Marshal(items)
						if err != nil {
							return nil, err
						}
						top["input"] = encodedInput
						bodyChanged = true
					}
				}
			}
		}
	}

	if !bodyChanged {
		res.Body = rawBody
		return res, nil
	}
	encodedBody, err := json.Marshal(top)
	if err != nil {
		return nil, err
	}
	res.Body = encodedBody
	return res, nil
}
