# LLM-Continuity-Gateway

面向多提供商场景的多对多弹性路由与会话续跑网关，支持 OpenAI `/v1/responses`、Anthropic `/v1/messages`、OpenAI `/v1/chat/completions` 以及生图、语音生成/转写、决策推理等任意 HTTP/JSON/Multipart/流式二进制能力接口。

## 核心功能

- **多对多路由出口编排**：物理上游节点（`providers`）定义一次，全局共享并发上限、滑动窗口健康度与三态半开熔断；逻辑出口分组（`groups`）可自由复用同一批上游并按组独立覆写梯队优先级、权重、模型映射、路径重写、超时与路由策略。
- **LLM 与多模态/自定义接口统一路由**：同时支持 OpenAI Responses、Anthropic Messages、OpenAI Chat Completions 及通用 HTTP 能力接口（生图、语音生成/转写、向量、重排、决策服务等），兼容 JSON、`multipart/form-data`、SSE 与音频/图像二进制流。
- **首有效输出前无损切商**：在流式响应产生首个有效输出或首个有效二进制块前拦截 `HTTP 200` 业务错误、空流断流与首包超时，并在同一次请求内自动切换至其他健康上游。
- **动态健康路由、半开熔断与空闲回切**：按物理提供商与实际目标模型独立统计健康度与首包延迟，支持分层梯队、会话粘性保缓存、降级会话空闲后自动回切高优先级梯队、确定性故障快速熔断以及 `429 Retry-After` 冷却退避。
- **跨提供商推理密文与签名自愈**：切换提供商前自动剥离不兼容的 OpenAI `reasoning.encrypted_content` 与 Anthropic `thinking.signature` / `redacted_thinking`，遭遇同商号池换号报错时自动原地剥离重试并记录水位线，完整保留对话文本与工具调用记录。
- **单会话轮数路由避让**：将超长轮数会话自动路由至无轮数限制的健康上游，支持在运行中动态记录上游轮数限制；当全部可用上游均受轮数限制时，原样透传上游轮数超限错误交由客户端执行上下文压缩或开启新会话。
- **超限图片同梯队路由与自适应压缩**：同梯队存在无单图大小限制的上游时直接转发原图；同梯队均受限时自动按目标上游上限缩放重编码图片并按内容缓存复用。
- **语义错误分类、分组鉴权与热重载**：准确区分上游故障与真实客户端错误，支持 HTTP 200 自定义业务错误规则、按 API Key 控制分组访问权限，以及 `SIGHUP` / 管理接口无停机热重载。

## 系统要求

- 本地编译运行：Go 1.26 或更高版本
- 容器化部署：Docker 与 Docker Compose

## 快速开始

### 1. 准备配置文件

从模板复制配置文件并填写上游地址、支持模型与能力参数：

```bash
cp configs/config.example.yaml configs/config.yaml
```

按配置文件中引用的变量名导出密钥环境变量：

```bash
export GATEWAY_API_KEY="your-gateway-key"
export GATEWAY_ADMIN_KEY="your-admin-key"
export PROVIDER_A_KEY="your-provider-a-key"
export PROVIDER_B_KEY="your-provider-b-key"
export PROVIDER_FALLBACK_KEY="your-fallback-key"
```

### 2. 本地编译并启动

```bash
go build -o gateway ./cmd/gateway
./gateway -config configs/config.yaml -check
./gateway -config configs/config.yaml
```

### 3. 使用 Docker / Docker Compose 启动

使用预构建多架构镜像（`linux/amd64`、`linux/arm64`）快速启动：

```bash
cp deploy/docker-compose.example.yml deploy/docker-compose.yml
docker compose -f deploy/docker-compose.yml up -d
```

也可直接通过 `docker run` 运行：

```bash
docker run -d --name llm-continuity-gateway \
  -p 8090:8090 \
  -v "$(pwd)/configs/config.yaml:/etc/llm-continuity-gateway/config.yaml:ro" \
  -e GATEWAY_API_KEY \
  -e GATEWAY_ADMIN_KEY \
  -e PROVIDER_A_KEY \
  -e PROVIDER_B_KEY \
  -e PROVIDER_FALLBACK_KEY \
  ghcr.io/onprs/llm-continuity-gateway:latest
```

如需本地从源码构建镜像：

```bash
docker build -f deploy/Dockerfile -t llm-continuity-gateway:local .
```

## API 与管理端点

| 端点 | 鉴权 | 说明 |
|---|---|---|
| `POST /v1/responses` | `auth.api_keys` | 默认分组的 OpenAI Responses API 入口 |
| `POST /v1/responses/compact` | `auth.api_keys` | 默认分组的 Responses 会话压缩入口 |
| `POST /v1/messages` | `auth.api_keys` | 默认分组的 Anthropic Messages API 入口（支持 `x-api-key` 与 `Bearer`） |
| `POST /v1/chat/completions` | `auth.api_keys` | 默认分组的 OpenAI Chat Completions API 入口 |
| `ANY /groups/{group}/...` | `auth.api_keys` | 命名分组多出口（支持 `/v1/responses`、`/v1/messages`、`/v1/chat/completions`、`/v1/images/*`、`/v1/audio/*` 及任意自定义决策/多模态路径） |
| `GET /v1/models`、`GET /groups/{group}/v1/models` | `auth.api_keys` | 汇总默认分组或指定分组下已启用上游的去重模型目录 |
| `GET /healthz` | 无 | 存活与就绪探针 |
| `GET /metrics` | 可选 `admin_api_key` | Prometheus 指标导出 |
| `GET /admin/v1/status` | `auth.admin_api_key` | 查看逻辑分组拓扑以及各提供商及上游模型的熔断状态、延迟、并发与动态学习上限 |
| `POST /admin/v1/providers/{id}/reset` | `auth.admin_api_key` | 手动重置指定提供商熔断状态与动态能力上限 |
| `POST /admin/v1/reload` | `auth.admin_api_key` | 校验并热重载配置文件（Unix 环境同时支持 `SIGHUP`） |

## 常用操作示例

校验健康状态：

```bash
curl -s http://127.0.0.1:8090/healthz
```

查看运行状态：

```bash
curl -s -H "Authorization: Bearer ${GATEWAY_ADMIN_KEY}" http://127.0.0.1:8090/admin/v1/status
```

手动重置单个提供商熔断状态：

```bash
curl -s -X POST -H "Authorization: Bearer ${GATEWAY_ADMIN_KEY}" http://127.0.0.1:8090/admin/v1/providers/provider-a/reset
```

热重载配置：

```bash
curl -s -X POST -H "Authorization: Bearer ${GATEWAY_ADMIN_KEY}" http://127.0.0.1:8090/admin/v1/reload
```

发起 Responses 请求：

```bash
curl -s -X POST http://127.0.0.1:8090/v1/responses \
  -H "Authorization: Bearer ${GATEWAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "model-primary",
    "stream": true,
    "prompt_cache_key": "session-001",
    "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Hello"}]}]
  }'
```

发起 Anthropic Messages 请求：

```bash
curl -s -X POST http://127.0.0.1:8090/v1/messages \
  -H "x-api-key: ${GATEWAY_API_KEY}" \
  -H "anthropic-version: 2023-06-01" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "claude-sonnet-4-5",
    "max_tokens": 1024,
    "stream": true,
    "messages": [{"role": "user", "content": "Hello"}]
  }'
```

发起 Chat Completions 请求：

```bash
curl -s -X POST http://127.0.0.1:8090/v1/chat/completions \
  -H "Authorization: Bearer ${GATEWAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "model-primary",
    "stream": true,
    "messages": [{"role": "user", "content": "Hello"}]
  }'
```

发起指定分组的语音生成请求（返回二进制音频流）：

```bash
curl -s -X POST http://127.0.0.1:8090/groups/tts-voice/v1/audio/speech \
  -H "Authorization: Bearer ${GATEWAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"model": "tts-hd", "voice": "alloy", "input": "Hello world"}' \
  --output speech.mp3
```

发起指定分组的生图或自定义决策请求：

```bash
curl -s -X POST http://127.0.0.1:8090/groups/decision/v1/decide \
  -H "Authorization: Bearer ${GATEWAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"policy": "risk-v2", "features": {"score": 0.91}}'
```

## 与上游分发网关配合使用

将本网关的默认入口或各个 `/groups/{group}` 出口配置为上游分发网关（如 New API）的独立渠道地址，按需透传 `/v1/responses`、`/v1/responses/compact`、`/v1/messages`、`/v1/chat/completions`、`/v1/images/*`、`/v1/audio/*` 与 `/v1/models` 端点，并保留请求体中的 `prompt_cache_key` 以及 `Session-Id` / `Thread-Id` 请求头以维持会话粘性。
