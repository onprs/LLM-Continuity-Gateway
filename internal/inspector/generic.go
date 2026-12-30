package inspector

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"strings"
)

// InspectGenericHTTP 提取通用多模态/决策/语音/生图 HTTP 请求的路由特征。
// 兼容 application/json、multipart/form-data、原始二进制流及无体 GET/DELETE 请求。
func InspectGenericHTTP(method, path, contentType string, rawBody []byte, headers http.Header, modelField string) (*RequestFeatures, error) {
	if method == "" {
		method = http.MethodPost
	}
	feat := &RequestFeatures{
		Protocol:    ProtocolGenericHTTP,
		ContentType: contentType,
		SessionKey:  extractGenericSessionKey("", nil, "", headers),
		BodyBytes:   len(rawBody),
	}

	mediaType, params, _ := mime.ParseMediaType(contentType)
	lowerMT := strings.ToLower(strings.TrimSpace(mediaType))

	// 1. JSON 请求体（如 /v1/images/generations、/v1/audio/speech、/v1/embeddings、/v1/decisions）
	trimmed := bytes.TrimSpace(rawBody)
	if len(trimmed) > 0 && (strings.Contains(lowerMT, "json") || (lowerMT == "" && trimmed[0] == '{')) {
		var obj map[string]any
		if err := json.Unmarshal(trimmed, &obj); err == nil {
			// 提取 stream 标记（若存在）
			if sv, ok := obj["stream"].(bool); ok {
				feat.Stream = sv
			}
			// 按优先级提取路由模型/目标键：自定义 model_field > model > model_id > voice
			candidates := make([]string, 0, 4)
			if mf := strings.TrimSpace(modelField); mf != "" {
				candidates = append(candidates, mf)
			}
			candidates = append(candidates, "model", "model_id", "voice")
			for _, field := range candidates {
				if v, ok := obj[field].(string); ok && strings.TrimSpace(v) != "" {
					feat.Model = strings.TrimSpace(v)
					feat.ModelField = field
					feat.HasExplicitModel = true
					break
				}
			}

			// 补充提取 JSON 内会话键（若请求头未提供）
			if feat.SessionKey == "" {
				pcKey, _ := obj["prompt_cache_key"].(string)
				userField, _ := obj["user"].(string)
				meta, _ := obj["metadata"].(map[string]any)
				feat.SessionKey = extractGenericSessionKey(pcKey, meta, userField, headers)
				if feat.SessionKey == "" {
					if sid, ok := obj["session_id"].(string); ok && strings.TrimSpace(sid) != "" {
						feat.SessionKey = strings.TrimSpace(sid)
					}
				}
			}
		}
	}

	// 2. multipart/form-data 请求体（如 /v1/images/edits、/v1/audio/transcriptions）
	if lowerMT == "multipart/form-data" && len(rawBody) > 0 {
		if boundary := params["boundary"]; boundary != "" {
			mr := multipart.NewReader(bytes.NewReader(rawBody), boundary)
			customField := strings.TrimSpace(modelField)
			for {
				part, err := mr.NextPart()
				if err != nil {
					break
				}
				// 文件上传段直接跳过，避免无谓拷贝二进制内容。
				if part.FileName() != "" {
					_ = part.Close()
					continue
				}
				name := strings.TrimSpace(part.FormName())
				valBytes, _ := io.ReadAll(io.LimitReader(part, 4096))
				_ = part.Close()
				val := strings.TrimSpace(string(valBytes))
				if val == "" {
					continue
				}
				if !feat.HasExplicitModel {
					switch {
					case customField != "" && name == customField:
						feat.Model = val
						feat.ModelField = name
						feat.HasExplicitModel = true
					case name == "model" || name == "model_id":
						feat.Model = val
						feat.ModelField = name
						feat.HasExplicitModel = true
					}
				}
				if feat.SessionKey == "" && (name == "session_id" || name == "thread_id" || name == "user") {
					feat.SessionKey = val
				}
			}
		}
	}

	// 3. 无显式模型字段时，回退使用规范化端点路由键作为熔断与观测维度，兼容任意 REST/决策服务。
	if feat.Model == "" {
		feat.Model = strings.ToUpper(method) + ":" + path
		feat.HasExplicitModel = false
	}

	return feat, nil
}
