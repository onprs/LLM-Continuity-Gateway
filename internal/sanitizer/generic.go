package sanitizer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/textproto"
	"strings"

	"llm-continuity-gateway/internal/inspector"
)

// prepareGenericHTTPPayload 针对通用多模态/决策接口按需执行 JSON 或 multipart 表单模型键映射；
// 无需映射时零拷贝原样透传原始请求体。
func prepareGenericHTTPPayload(
	rawBody []byte,
	features *inspector.RequestFeatures,
	effectiveModel string,
	needModelRewrite bool,
) (*PreparedPayload, error) {
	if !needModelRewrite || !features.HasExplicitModel || len(rawBody) == 0 {
		return &PreparedPayload{
			Body:           rawBody,
			EffectiveModel: effectiveModel,
		}, nil
	}

	field := features.ModelField
	if field == "" {
		field = "model"
	}

	mediaType, params, _ := mime.ParseMediaType(features.ContentType)
	lowerMT := strings.ToLower(strings.TrimSpace(mediaType))

	// JSON 载荷改写目标模型字段
	trimmed := bytes.TrimSpace(rawBody)
	if strings.Contains(lowerMT, "json") || (lowerMT == "" && len(trimmed) > 0 && trimmed[0] == '{') {
		var top map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &top); err != nil {
			return &PreparedPayload{Body: rawBody, EffectiveModel: effectiveModel}, nil
		}
		encVal, err := json.Marshal(effectiveModel)
		if err != nil {
			return nil, err
		}
		top[field] = encVal
		outBody, err := json.Marshal(top)
		if err != nil {
			return nil, err
		}
		return &PreparedPayload{
			Body:           outBody,
			EffectiveModel: effectiveModel,
			Mutations:      []string{"model_map"},
		}, nil
	}

	// multipart/form-data 载荷：仅替换对应文本表单字段，二进制文件段一字不差流式保留。
	if lowerMT == "multipart/form-data" && params["boundary"] != "" {
		mr := multipart.NewReader(bytes.NewReader(rawBody), params["boundary"])
		var out bytes.Buffer
		mw := multipart.NewWriter(&out)
		replaced := false

		for {
			part, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				return &PreparedPayload{Body: rawBody, EffectiveModel: effectiveModel}, nil
			}
			if part.FileName() == "" && strings.TrimSpace(part.FormName()) == field {
				_ = part.Close()
				if err := mw.WriteField(field, effectiveModel); err != nil {
					return nil, err
				}
				replaced = true
				continue
			}

			// 忠实保留原 part 的 MIME 头（Content-Disposition / Content-Type 等）与完整二进制内容。
			hdr := make(textproto.MIMEHeader, len(part.Header))
			for k, vals := range part.Header {
				hdr[k] = append([]string(nil), vals...)
			}
			pw, err := mw.CreatePart(hdr)
			if err != nil {
				_ = part.Close()
				return nil, fmt.Errorf("重建 multipart 分段失败: %w", err)
			}
			if _, err := io.Copy(pw, part); err != nil {
				_ = part.Close()
				return nil, err
			}
			_ = part.Close()
		}
		if err := mw.Close(); err != nil {
			return nil, err
		}
		if replaced {
			return &PreparedPayload{
				Body:           out.Bytes(),
				ContentType:    mw.FormDataContentType(),
				EffectiveModel: effectiveModel,
				Mutations:      []string{"model_map"},
			}, nil
		}
	}

	return &PreparedPayload{
		Body:           rawBody,
		EffectiveModel: effectiveModel,
	}, nil
}
