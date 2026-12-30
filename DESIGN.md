# LLM-Continuity-Gateway 架构与工程设计文稿（v2）

## 1. 定位、设计目标与职责红线

### 1.1 问题背景（What & Why）

在面向长程 Coding Agent（Codex CLI、Claude Code、omp、OpenCode 等）及多模态/决策服务的多提供商场景中，仅把多个上游接入传统分发网关远远不够。真实生产流量中的中断主要源于 6 类结构性问题：

| 编号 | 故障现象（What） | 根因机制（Why） |
|---|---|---|
| **F1** | **HTTP 200 SSE 流前/流内失败**<br>上游秒回 `200 OK` 并下发控制事件，等待数十秒后吐出 `response.failed` / `error` 或提前 EOF | 通用网关收到 `200` 及首帧即向客户端 flush 响应头，退出重试状态机；既无法同请求切商，也不计入上游健康度 |
| **F2** | **跨商/跨账号加密推理块校验失败**<br>OpenAI `invalid_encrypted_content` / Anthropic `thinking signature` 校验失败 | 加密推理密文与签名绑定签发账号/组织密钥；不具备自愈能力的客户端（如 Codex CLI）一换商即卡死整条线程 |
| **F3** | **单会话模型回复轮数上限（如 100 轮）** | 部分上游无状态统计请求体中的历史模型回复轮数，超限直接返回 `400 session_turn_limit_exceeded`；不同提供商限制不同，但普通网关既不避让也不区分能力 |
| **F4** | **供应商媒体规格差异与伪 `400/404` 报错** | 不同上游对单图字节数（如 ≤ 1 MB）限制不一，且常把上游池空/暂停/缺模型包装为 `400 NO_AVAILABLE_MODELS` 或 `404 model_not_found`，导致普通网关误判为客户端错直接中止 |
| **F5** | **静态瀑布流重试与无健康熔断记忆** | 顺序分组重试在死节点上反复硬撞；缺乏滑动窗口健康度与半开熔断，后续新请求持续撞向已挂节点 |
| **F6** | **容错能力绑定在个别客户端，不可复制** | 仅少数客户端自带自愈逻辑，更换客户端或换机后长程体验立刻退化 |

### 1.2 服务端 vs 客户端职责红线（核心架构约束）

为了避免网关越权破坏长程任务的上下文质量与缓存命中，严格划定以下职责红线：

- **服务端只做「无损路由 + 协议/传输级适配」，绝不篡改对话可见语义**：
  1. **流前暂存与快切**：在首条实质有效输出前暂存控制帧，拦截 `200` 流前失败并无感切商；
  2. **动态健康路由与三态熔断**：按物理 `(provider_id, upstream_model)` 维护滑动窗口健康度、并发槽位与半开熔断；
  3. **协议密文自愈**：跨商/换号自动剥离不可解密的 `reasoning.encrypted_content` 与 Anthropic `thinking signature` 并维护水位线（**100% 保留所有可见对话文本、工具调用与工具输出**）；
  4. **传输媒体适配**：超限内联图片（如 >1 MB）优先同梯队找不限图商，同梯队全限图时执行近无损重编码压缩至目标阈值以内，并按内容哈希缓存（**不破坏 Prompt Cache**）；
  5. **轮数上限纯路由避让**：事前统计历史轮数、事后动态学习上游轮数上限，自动路由到无轮数上限的健康提供商。
- **服务端严禁做的事（必须交还客户端）**：
  - **严禁在服务端截断、拼接、折叠（`fold`）或私自摘要可见对话历史文本**。
  - **原因**：
    1. *静默上下文失真*：服务端硬截断早期历史与工具输出会让模型悄悄遗忘关键约束或代码 diff，客户端 UI 却显示历史完整；
    2. *打穿 Prompt Cache*：每新增一轮滑动窗口位置就变一次，拼接出来的折叠前缀每轮变化，导致原本 90%+ 命中率的前缀缓存彻底失效；
    3. *双端状态分裂*：语义级上下文压缩本应由客户端（如 Codex CLI / omp / Claude Code 的 `/compact`）一次性重写本地线程历史，兼顾语义完整性与后续高缓存命中。
  - **全池均受轮数上限约束时的正确动作**：网关不私自截断历史，直接将上游清晰的结构化 `400 session_turn_limit_exceeded` 原样透传给客户端，由客户端触发 `/compact` 或新建线程。

### 1.3 四层正交架构

```text
┌──────────────────────────────────────────────────────────────────────────┐
│ Layer 1: 客户端层（专注交互、上下文 /compact 与可选外圈跨站灾备）          │
│  Codex CLI / omp / Claude Code / 任意 OpenAI & Anthropic SDK             │
│  （可选：本地 cc-switch Routing 模式或 Magpie 做主备入口/跨机房灾备）      │
└────────────────────────────────────┬─────────────────────────────────────┘
                                     │ HTTPS
                                     ▼
┌──────────────────────────────────────────────────────────────────────────┐
│ Layer 2: 业务分发与计费网关层（可选，如 New API）                           │
│  用户鉴权 / 令牌管理 / 额度计费 / 公开档位 / 消费审计日志                   │
│  → 通过聚合渠道指向 Layer 3，现有单渠道分组与计费体系保持完全不变           │
└────────────────────────────────────┬─────────────────────────────────────┘
                                     │ HTTP (/v1/* 或 /groups/{group_id}/*)
                                     ▼
┌──────────────────────────────────────────────────────────────────────────┐
│ Layer 3: LLM-Continuity-Gateway（本项目，Go 单二进制，声明式 YAML）         │
│  • 多对多逻辑出口分组（groups）× 物理提供商池（providers）                 │
│  • 多协议适配：Responses / Messages / Chat Completions / Generic HTTP     │
│  • 首有效输出前暂存代理（Pre-First-Output Staging Proxy）                  │
│  • 逐 Tier 能力路由 + 降级空闲回切粘性 + 滑动窗口三态熔断                  │
│  • 密文/签名水位线剥离 + 同 Tier 自适应压图 + 轮数纯路由避让与透传         │
└───────┬──────────────────────┬──────────────────────┬────────────────────┘
        │                      │                      │
        ▼                      ▼                      ▼
┌──────────────────────────────────────────────────────────────────────────┐
│ Layer 4: 单提供商多号池 / 直连上游层                                       │
│  • Sub2API（按提供商独立建组管理同商多账号池与凭据刷新）                    │
│  • 其他标准 LLM / 多模态 / 自定义 HTTP 上游                                │
└──────────────────────────────────────────────────────────────────────────┘
```

---

## 2. 多对多分组与多协议扩展模型

### 2.1 物理节点（`providers`）与逻辑出口分组（`groups`）解耦

- **`providers`（物理层）**：定义真实的上游连接目标、鉴权方式、最大并发 `max_concurrency`、支持协议 `protocols`、默认模型集与物理能力约束（`max_turns`、`max_image_bytes`）。
  - **物理状态全局共享**：同一物理提供商无论被多少个逻辑分组复用，其 `inflight` 并发槽位、滑动窗口健康度、三态熔断状态与动态学习到的能力上限（`learned_max_turns`、`learned_max_image_bytes`）**全局共享**。
- **`groups`（逻辑出口层）**：定义对外暴露的路由视图，支持同一物理提供商被多个分组多对多复用，并在组内独立覆写 `tier`、`weight`、`models`、`model_mapping`、`path_mapping`、`headers`、`routing`、`staging`。
  - **出口寻址优先级**：
    1. URL 前缀 `/groups/{group_id}/{subPath}`
    2. 请求头 `X-Continuity-Group`
    3. 当前数据面 API Key 绑定的 `default_group`
    4. 标记 `default: true` 的默认分组（省略 `groups` 时自动将全部 `providers` 合成 `default` 分组）
  - **权限隔离**：`auth.api_keys` 支持纯字符串简写或对象绑定 `{ key, default_group, allowed_groups }`，越权访问其他分组返回 `403`。
  - **会话命名空间隔离**：会话粘性与密文水位线严格按 `(group_id, session_key)` 存储，防止不同出口分组之间串台。

### 2.2 四类协议适配器（`adapter`）

分组 `adapter` 默认为 `auto`（按路径自动识别），也可显式指定：

| 适配器 | 典型路径 | 特征提取 | 暂存 Commit 语义 | 自愈能力 |
|---|---|---|---|---|
| `responses` | `/v1/responses`、`/v1/responses/compact` | `model`、`reasoning.effort`、`prompt_cache_key`、`input` 轮数与图片、加密推理摘要 | 暂存 `response.created`/`in_progress`/`queued`/空 `reasoning`，首条实质 delta 或非空项到来即 Commit | 密文剥离 + 水位线、轮数纯路由、同 Tier 压图 |
| `messages` | `/v1/messages` | `model`、`metadata.user_id`、`messages` 轮数与 `source.base64` 图片、`thinking.signature` 摘要 | 暂存 `message_start`/`content_block_start`(空)/`ping`，首条实质 `text_delta`/`input_json_delta`/可见 `thinking_delta` 即 Commit | thinking signature 剥离 + 水位线、轮数纯路由、同 Tier 压图 |
| `chat_completions` | `/v1/chat/completions` | `model`、`user`/`session`、`messages` 轮数与 `image_url` | 暂存空 role/空 delta 帧，首条非空 `content`/`reasoning_content`/`tool_calls` delta 即 Commit | 轮数纯路由、同 Tier 压图 |
| `generic_http` | 任意路径（生图/TTS/向量/决策等） | 从 `model_field`（默认 `model`）或路径提取路由键 | 非流式完整校验状态码及 `error_rules`（支持 HTTP 200 JSON 业务错误体拦截）；流式在首字节/首非空帧前暂存 | `path_mapping`、熔断与多商切流 |

---

## 3. 精确选路算法与失败流转（核心修正）

### 3.1 总体请求生命周期

```mermaid
sequenceDiagram
    participant C as 下游调用方
    participant O as Orchestrator
    participant S as Scheduler & Breaker
    participant M as Continuity Sanitizer
    participant P as Staging Proxy
    participant U as 上游提供商

    C->>O: HTTP Request (含 group 路由与 body)
    O->>O: Inspector 单次解析特征 (session_key, turn_count, max_image_bytes, encrypted_digests)
    loop 在 total_attempt_budget 且 switches < max_provider_switches 内
        O->>S: SelectCandidate(group, features, excluded, softExcluded, sessionState)
        alt 无可用候选商 (例如全池均超出轮数上限或熔断)
            O-->>C: 若因全池轮数受限则透传 400 session_turn_limit_exceeded；否则返回 503/504
        else 命中候选商 Lease
            O->>M: PreparePayload(rawBody, lease, sessionState, perProviderFlags)
            M-->>O: AdaptedPayload (仅按目标商自身约束做密文剥离 / 同 Tier 压图 / 模型映射)
            O->>P: ForwardWithStaging(AdaptedPayload, lease.Provider, attemptTimeout)
            P->>U: Upstream Request
            alt 未 Commit 失败 (非 2xx / 暂存期 SSE failed / EOF / 首包超时 / 200 业务错误)
                P-->>O: FailureResult (committed=false)
                O->>O: Classifier 语义归类
                alt RETRY_MUTATE_STRIP_ENCRYPTED
                    O->>O: 抬高会话水位线，锁定当前商原地剥离重发 1 次 (不罚熔断)
                else RETRY_MUTATE_IMAGE_COMPRESS
                    O->>O: 动态学习当前商图片上限，加 softExcluded，重跑选路 (不罚熔断)
                else RETRY_SWITCH_TURN_LIMIT
                    O->>O: 动态学习当前商轮数上限，加 excluded，重跑选路找无上限商 (不罚熔断)
                else RETRY_SWITCH_PROVIDER_HARD
                    O->>S: RecordHardFailure (含 trip_immediately / Retry-After)，加 excluded，switches++
                else FAIL_CLIENT_PASSTHROUGH
                    O-->>C: 原样透传清晰错误体并结束 (不罚熔断)
                end
            else Commit 成功 (首条实质输出到达)
                P->>C: Flush 响应头 + 暂存帧，进入零延迟直通
                O->>S: RecordSuccess(ttft_ms) & 更新 (group_id, session_key) 状态
            end
        end
    end
```

### 3.2 `SelectCandidate` 精确 5 步选路顺序（逐 Tier 判定，修复成本倒挂）

每次选路在组内成员视图 `group.Members` 上严格按以下 5 步执行：

#### 步骤 1：硬可用性过滤（`available`）
只保留同时满足以下条件的成员：
1. 物理提供商与组内成员配置均已启用；
2. 不在本轮硬排除黑名单 `excluded` 中；
3. 若设置了 `MaxTier > 0`，满足 `member.Tier <= MaxTier`；
4. 支持当前协议 `proto` 与请求模型 `model`；
5. 物理并发未满（`physicalRuntime.inflight < provider.MaxConcurrency`）；
6. 物理 **`(provider.ID, effectiveUpstreamModel)`** 熔断器允许通过（`Closed`，或 `Open` 冷却到期且原子抢占唯一 1 个 `Half-Open` 探针槽）。

> **关键设计**：物理熔断器与 EWMA TTFT 的主键必须使用**映射后的上游真实模型名 `effectiveUpstreamModel`**（而非客户端请求的别名）。例如同一家上游把 `gpt-6-astra` 映射为 `gpt-6.3-astra` 时，两种请求底层打的是同一个上游模型，共享同一个物理熔断器，避免别名裂脑导致重复撞墙。

#### 步骤 2：轮数能力硬过滤（因为服务端不做历史截断）
当 `continuity.turn_limit.enabled == true` 且 `features.TurnCount > 0`：
- 判定每个成员是否违反轮数上限：`turnViolation = (effectiveMaxTurns > 0 && features.TurnCount >= effectiveMaxTurns)`。
- 默认（`turn_limit.allow_cross_tier: true`）：过滤掉全部 `turnViolation` 成员，只保留能承接当前轮数的成员（可跨 Tier 切到无上限兜底商）。
- 若配置 `turn_limit.allow_cross_tier: false`：只在当前最低可用 `tier` 内排除 `turnViolation` 成员，不跨 Tier 升价。
- **若过滤后候选集为空（全池均限轮）**：返回专门的 `NoCandidateReason = ReasonAllTurnLimited`。编排器直接返回明确的 `400 session_turn_limit_exceeded`（优先透传本轮已收到的上游错误体，否则返回标准提示引导客户端 `/compact`），**绝不强行截断历史**。

#### 步骤 3：会话粘性与降级回切判定（Sticky Session）
计算步骤 2 剩余池中的最优梯队 `bestTier = min(c.Tier)`。
若开启粘性会话且 `SessionLastProviderID != ""`，在步骤 2 剩余池中查找该成员 `c`：
- **粘性放行条件**：`c` 不在 `softExcluded`、`c.breaker.state == Closed`（非探针态）、窗口加权失败率 `< error_rate_threshold`。
- **同梯队粘性（`c.Tier == bestTier`）**：
  - 若 `c` 同时满足图片限制（或同梯队全员均限图且启用压图），**直接命中粘性返回**，最大化 Prompt Cache 命中率并避免无谓跨商切换。
  - 若 `c` 仅超出图片上限，但同梯队内存在其他不限图的健康成员，则按 `image_adaptation.prefer_sticky_compress_over_switch` 决定（默认 `true`：留在同商压图以保 Prompt Cache 与密文连续性；设为 `false` 时切到同梯队不限图成员）。
- **降级后回切策略（`c.Tier > bestTier`，即上次会话掉进了更贵的兜底梯队，如今更高优梯队已有可用节点）**：
  - 按 `routing.sticky_session.upgrade_policy` 控制：
    - `never`：维持粘性直至 `session_ttl` 过期；
    - `immediate`：立即放弃粘性，交由步骤 4–5 回切 `bestTier`（同时可自然触发 `bestTier` 的 `Half-Open` 探活）；
    - **`after_idle`（推荐默认，配合 `upgrade_idle_threshold: 5m`）**：读取 `SessionState.UpdatedAt`，若距上次成功请求已空闲超过 `upgrade_idle_threshold`（上游 Prompt Cache 已自然过期），**无痛放弃兜底粘性，自动回切 `bestTier`**；若仍在 5 分钟热缓存期内，则继续粘在兜底商直至空闲窗口到来。

#### 步骤 4：锁定最优梯队 + 图片能力同 Tier 内优先消化
在步骤 2 剩余池中（优先排除 `softExcluded`，仅当全部被 `softExcluded` 时才放宽）：
1. **先按梯队分组，取最小梯队 `bestTier`** 的全部成员 `tierPool`；
2. **在 `tierPool` 内部做图片能力筛选（不再跨全池踢掉 Tier 1！）**：
   - 筛出 `tierPool` 内 `!imgViolation`（不超单图上限）的子集 `imgOK`；
   - 若 `len(imgOK) > 0`：候选集收敛为 `imgOK`（同 Tier 无损直发）；
   - 若 `len(imgOK) == 0`（当前 `bestTier` 全员都限图）：
     - 当 `image_adaptation.enabled == true` 且 `image_adaptation.prefer_same_tier_compress == true`（**默认推荐**）：**保留在 `tierPool`，标记 `NeedsImageCompress = true`**，在同梯队内用近无损压缩（带 SHA-256 缓存）消化，不为了 50 KB 跨梯队烧贵号；
     - 仅当 `image_adaptation.enabled == false` 或显式设置 `prefer_same_tier_compress: false` 时，才跳过当前 `bestTier` 向下一梯队寻找不限图商（全池均限图时再回到最小梯队压图或透传错误）。

#### 步骤 5：同梯队策略选商
在步骤 4 确定的最终同梯队候选集中选出 1 个提供商：
- **`weighted_score`（默认）**：
  - 无 TTFT 历史样本（`ewmaTTFTMs <= 0`）时，使用与 `lowest_latency` 一致的中性探索值 `effectiveTTFT = baseline * 0.5`，**禁止用 `0` 导致冷启动/刚恢复节点得分虚高 2 倍以上**；
  - 综合分公式：
    $$\text{score}(p) = \text{weight}(p) \times \max(0.05,\; 1 - \text{fail\_rate}(p))^2 \times \frac{1}{1 + \frac{\text{effectiveTTFT}(p)}{\text{ttft\_baseline}}} \times \frac{1}{1 + \frac{\text{inflight}(p)}{\text{max\_concurrency}(p)}}$$
  - 按分值加权随机抽取，实现跨会话均衡与动态择优。
- **`lowest_latency`**：取 `effectiveTTFT / max(0.05, 1 - fail_rate)` 最低者。
- **`ordered`**：严格按分组内成员声明顺序 `orderIndex` 选第 1 个（适合确定性排序或测试）。

### 3.3 失败流转与防传染约束（修复编排器隐患）

单次请求内每次尝试失败后，编排器严格按以下规则流转：

1. **硬故障（`RETRY_SWITCH_PROVIDER_HARD`）**：
   - 计入物理 `(provider_id, effective_upstream_model)` 失败：
     - 若命中的规则设置了 `trip_immediately: true`（如 `503 SERVICE_PAUSED`、`404 model_not_found`、`400 NO_AVAILABLE_MODELS`），**1 次失败即刻进入 `Open` 冷却**，防止下个新会话再去白撞第 2 次；
     - 若收到 HTTP `429` 且响应头携带合法 `Retry-After`（秒数或 HTTP-date），冷却时间取 `max(backoff_cooldown, min(retry_after, max_cooldown))`；
     - 其他硬错误按常规连续失败阈值或滑动窗口错误率触发熔断。
   - 加入本轮 `excluded`，`switches++`。
   - **严格切换上限**：当 `switches >= routing.max_provider_switches` 时终止循环（修复原先 `>` 多切 1 次的边界偏差）。
2. **轮数超限报错（`RETRY_SWITCH_TURN_LIMIT`）**：
   - **不罚熔断**；解析报错中的轮数或取 `features.TurnCount` 写入 `learned_max_turns`（TTL 6h）；
   - 加入本轮 **`excluded`**（因为服务端不做历史截断，本轮不会再回落该商）；
   - 重跑选路寻找其他无轮数上限提供商；若无剩余合格商，直接将上游原始 `400 session_turn_limit_exceeded` 透传给客户端。
3. **图片超限报错（`RETRY_MUTATE_IMAGE_COMPRESS`）**：
   - **不罚熔断**；解析报错中的字节上限（或按 `features.MaxImageBytes - 1` 保守推断）写入该商的 `learned_max_image_bytes`；
   - **严禁全局 `forceImageLimit` 跨商传染**：压缩阈值**始终只从当前选中 `lease.EffectiveMaxImg` 读取**（即只有当选中的目标商自身上限小于 `features.MaxImageBytes` 时才按该商上限压图，切到不限图或 5 MB 上限的 B 商时绝不按 A 商的 1 MB 错压！）；
   - 对当前商执行 1 次 `softExcluded` 标记：若同 Tier 还有不限图商则切去无损直发；若无其他同 Tier 不限图商（或启用同 Tier 压图）则回落该商按 `lease.EffectiveMaxImg` 自动压图重发 1 次（每商最多压图重试 1 次防死循环）。
4. **密文/签名报错（`RETRY_MUTATE_STRIP_ENCRYPTED`）**：
   - **不罚熔断**；将当前请求全部加密推理/thinking signature 摘要立即写入 `(group_id, session_key)` 水位线；
   - 锁定当前商原地全量剥离重发 1 次（`LockedProviderID = provider.ID`，每商最多 1 次）；若原地仍失败则加 `excluded` 切商。
5. **真实客户端报错（`FAIL_CLIENT_PASSTHROUGH`）**：
   - **不切商、不罚熔断**，原样透传清晰的结构化错误给客户端。
6. **跨梯队开关语义明确化（`allow_cross_tier_fallback: false`）**：
   - 含义明确为“禁止向更低优先级（更大 `tier` 号）降级”，但允许降级会话在满足 `upgrade_policy` 时向更高优梯队（更小 `tier` 号）回切。

---

## 4. 核心子系统详细规格

### 4.1 Request Inspector（单次特征提取）

入口处对请求体仅做一次轻量解析，产出只读 `RequestFeatures`：

```go
type RequestFeatures struct {
    Protocol              string
    Model                 string
    Stream                bool
    ReasoningEffort       string   // none | minimal | low | medium | high | xhigh | max
    SessionKey            string   // 按优先级提取的稳定会话键
    TurnCount             int      // 历史模型回复轮数（仅用于轮数能力路由，不用于服务端截断）
    MaxImageBytes         int64    // 最大单张内联 base64 图片估算解码字节数
    ImageCount            int
    HasEncryptedReasoning bool     // Responses encrypted_content 或 Messages thinking.signature
    EncryptedItemDigests  []string // 加密项短哈希列表，用于水位线精准比对
    BodyBytes             int
}
```

- **会话键优先级**：请求体 `prompt_cache_key` → 请求头 `Session-Id`/`Session_id` → 请求头 `Thread-Id`/`Thread_id` → 请求体 `metadata.session_id`/`metadata.thread_id`/`metadata.user_id`。
- **图片大小快估**：仅扫描含 `data:image/` 或 Anthropic `source.type == "base64"` 的字段，通过 `(len(b64) - padding) * 3 / 4` O(1) 估算解码体积，热路径零解码分配。

### 4.2 Pre-First-Output Staging Proxy（首有效输出前暂存代理）

收到上游 `HTTP 200` 后，在收到**首条实质有效输出事件**之前，将响应头与控制帧暂存在内存缓冲区（`max_staging_bytes`，默认 `4 MiB`）：

- **Non-Committing（暂存控制帧）**：SSE 注释心跳、`response.created`、`response.in_progress`、`response.queued`、空 `reasoning` 的 `response.output_item.added`、`message_start`、`ping`、空 delta chunk。
- **Committing（立刻 flush 响应头 + 暂存帧并转零延迟直通）**：首个非空文本/摘要/工具参数 delta、非空输出项、或通过错误校验的完整非流式响应。
- **Staging-Abort（无损丢弃缓冲、交 `Classifier` 分类重试）**：未 Commit 前收到 `response.failed`/`error`、上游提前 EOF、HTTP/2 `RST_STREAM`、超出按 `reasoning_effort` 分档的 `first_semantic_timeout`、或非流式 `200` 响应体命中错误规则。
- **工程保护**：
  - 单次尝试超时：`min(provider_or_group_effort_timeout, remaining_total_attempt_budget)`；
  - 客户端主动断开（`req.Context().Err() == context.Canceled`）：立刻中止上游并调用 `lease.ReleaseCanceled()`，**绝不罚商**；
  - Commit 后断流（`PostCommitError`）：按 `post_commit_error_weight`（默认 `0.5`）计入窗口健康度，不累加 `consecutive_failures`，但若高频断流拉高窗口加权失败率仍可触发熔断；半开探针阶段后半程断流直接视为恢复未彻底并回退 `Open`。

### 4.3 Continuity Sanitizer（仅保留协议与媒体级无损适配）

> **v2 架构精简**：彻底移除服务端历史截断折叠（`fold`）与摘要端点调用（`summarize`），确保网关零语义篡改、零 Prompt Cache 破坏。

仅保留 3 个纯净、无语义破坏的适配模块：

1. **加密推理 / Thinking Signature 剥离与水位线（`encrypted.go` + `messages_anthropic.go`）**：
   - 跨商切换（`target != session.LastProviderID`）时事前剥离旧商加密推理项；
   - 同商换号触发 `invalid_encrypted_content` / `thinking signature` 校验失败时事后原地剥离重发 1 次并更新水位线；
   - Responses 默认 `drop_item`（移除带 `encrypted_content` 的 `reasoning` 项，可选 `strip_field`）；Messages 仅剥离 `thinking` 块的 `signature` 或按策略移除失效 `redacted_thinking`；完整保留全部可见对话与工具调用链。
2. **超限图片自适应压缩（`image.go`）**：
   - 仅当目标商 `lease.EffectiveMaxImg > 0 && features.MaxImageBytes > lease.EffectiveMaxImg` 时触发；
   - 纯 Go 图像解码与多阶缩放/JPEG 压缩至 `limit * safety_margin_ratio`（默认 `0.95`），透明 PNG 自动铺白底防黑边；
   - 按 `(image_sha256, target_bytes)` 做进程内字节限额 LRU 缓存（默认 64 MiB / 30m），同一会话多轮携带同一历史图时微秒级命中，**保证每次发往上游的 base64 完全一致，不破坏 Prompt Cache**。
3. **模型映射与请求头覆写（`rewrite.go`）**：
   - 按分组覆写优先于物理提供商默认配置，精准改写 `model` 字段、上游路径 `path_mapping` 与自定义请求头。

### 4.4 Semantic Error Classifier（语义错误分类器）

5 类标准动作枚举（v2）：

| 动作枚举 | 含义与流转 |
|---|---|
| `RETRY_MUTATE_STRIP_ENCRYPTED` | 抬高密文/签名水位线，锁定当前商原地剥离重发 1 次（不罚熔断） |
| `RETRY_MUTATE_IMAGE_COMPRESS` | 动态学习当前商图片上限，标记 `softExcluded`，优先同 Tier 不限图商否则按本商上限压图重发（不罚熔断） |
| `RETRY_SWITCH_TURN_LIMIT` | 动态学习当前商轮数上限，标记 `excluded`，切向其他无限轮商；全池均限轮则透传 `400` 让客户端 `/compact`（不罚熔断） |
| `RETRY_SWITCH_PROVIDER_HARD` | 记物理 `(provider, upstream_model)` 失败（支持 `trip_immediately` 1 次直熔与 `429 Retry-After`），标记 `excluded` 并切商 |
| `FAIL_CLIENT_PASSTHROUGH` | 不切商、不罚熔断，原样透传清晰的结构化客户端错误 |

### 4.5 Health Scorer & Circuit Breaker（滑动窗口与三态熔断）

- **独立键位**：按物理 `(provider_id, effective_upstream_model)` 维护 6 × 30s = 3 分钟环形滑动窗口，记录总尝试、成功、硬失败、流前暂存失败、Commit 后断流与 EWMA TTFT（alpha = 0.25）。
- **三态状态机**：
  - `Closed -> Open`：① 命中 `trip_immediately` 确定性不可用错误；② 连续硬失败 ≥ `consecutive_failures`（默认 2）；③ 窗口样本 ≥ `min_samples`（默认 5）且加权失败率 ≥ `error_rate_threshold`（默认 0.50）。
  - `Open` 冷却：指数退避 `base_cooldown`（60s）→ `2x` → `4x` 上限 `max_cooldown`（300s），若 `429` 带 `Retry-After` 则取较大值（不超过 `max_cooldown`）。
  - `Open -> Half-Open`：冷却到期后由 CAS 唯一放行 1 个探针请求；成功则重置窗口与退避阶梯回 `Closed`，失败则退避阶梯 +1 重回 `Open`；客户端取消或中性结果不升级退避并立刻释放探针槽。

---

## 5. 声明式配置规范（v2 公开通用模板）

```yaml
server:
  listen: ":8090"
  read_header_timeout: 15s
  idle_timeout: 120s
  shutdown_grace_period: 90s
  max_request_body_bytes: 33554432 # 32 MiB

auth:
  api_keys:
    - "${GATEWAY_API_KEY}"
    # 对象形式可绑定分组权限：
    # - key: "${GATEWAY_GROUP_KEY}"
    #   default_group: "balanced"
    #   allowed_groups: ["balanced", "fallback-first"]
  admin_api_key: "${GATEWAY_ADMIN_KEY}"
  metrics_require_auth: false

state:
  backend: "memory" # memory | redis
  session_ttl: 2h
  max_sessions: 50000
  # redis_url: "redis://redis:6379/0"
  # redis_key_prefix: "lcg:session:"

routing:
  strategy: "weighted_score" # weighted_score | lowest_latency | ordered
  total_attempt_budget: 90s
  max_provider_switches: 4
  allow_cross_tier_fallback: true
  sticky_session:
    enabled: true
    prefer_same_provider: true
    upgrade_policy: "after_idle"  # never | immediate | after_idle
    upgrade_idle_threshold: 5m    # 仅 after_idle 生效：空闲超过缓存窗口后无痛回切高优梯队

staging:
  enabled: true
  max_staging_bytes: 4194304 # 4 MiB
  first_semantic_timeout:
    default: 25s
    by_effort:
      none: 20s
      minimal: 20s
      low: 20s
      medium: 25s
      high: 35s
      xhigh: 50s
      max: 50s

circuit_breaker:
  window_size: 3m
  bucket_size: 30s
  consecutive_failures: 2
  min_samples: 5
  error_rate_threshold: 0.50
  base_cooldown: 60s
  max_cooldown: 300s
  ttft_baseline_ms: 8000
  post_commit_error_weight: 0.5

continuity:
  encrypted_reasoning:
    strip_on_provider_switch: true
    retry_on_invalid_encrypted_error: true
    strategy: "drop_item" # drop_item | strip_field
  turn_limit:
    enabled: true
    count_mode: "grouped_turns" # grouped_turns | raw_assistant_items
    allow_cross_tier: true      # 轮数超限时是否允许跨梯队寻找无上限提供商（绝不做服务端历史截断）
    learned_limit_ttl: 6h
  image_adaptation:
    enabled: true
    prefer_same_tier_compress: true          # 同梯队全限图时优先本梯队压图，不跨梯队烧贵兜底商
    prefer_sticky_compress_over_switch: true # 已粘性会话遇限图时优先原地压图保缓存
    safety_margin_ratio: 0.95
    max_dimension: 2048
    quality_steps: [85, 75, 65, 55]
    cache_max_bytes: 67108864 # 64 MiB
    cache_ttl: 30m

error_rules:
  - name: "upstream-no-available-models"
    priority: 10
    status_codes: [400, 503]
    body_patterns: ["NO_AVAILABLE_MODELS"]
    action: "RETRY_SWITCH_PROVIDER_HARD"
    trip_immediately: true
  - name: "upstream-model-not-found"
    priority: 20
    status_codes: [400, 404]
    body_patterns: ["model_not_found", "is not supported by any configured account", "is not supported when using"]
    action: "RETRY_SWITCH_PROVIDER_HARD"
    trip_immediately: true
  - name: "upstream-service-paused"
    priority: 30
    status_codes: [502, 503]
    body_patterns: ["SERVICE_PAUSED"]
    action: "RETRY_SWITCH_PROVIDER_HARD"
    trip_immediately: true

providers:
  - id: "provider-a"
    enabled: true
    tier: 1
    weight: 100
    base_url: "https://upstream-a.example.com"
    api_key: "${PROVIDER_A_KEY}"
    auth_header: "auto" # auto | bearer | x-api-key | both | none
    protocols: ["responses", "chat_completions"]
    max_concurrency: 10
    models: ["model-primary", "model-alt"]
    model_mapping:
      "model-primary": "model-alt"
    capabilities:
      max_turns: 95
      max_image_bytes: 1048576

  - id: "provider-b"
    enabled: true
    tier: 1
    weight: 80
    base_url: "https://upstream-b.example.com"
    api_key: "${PROVIDER_B_KEY}"
    protocols: ["responses", "chat_completions"]
    max_concurrency: 10
    models: ["model-primary"]
    capabilities:
      max_turns: 0
      max_image_bytes: 0

  - id: "provider-fallback"
    enabled: true
    tier: 2
    weight: 100
    base_url: "https://fallback-upstream.example.com"
    api_key: "${PROVIDER_FALLBACK_KEY}"
    max_concurrency: 5
    models: ["model-primary", "model-alt"]
    capabilities:
      max_turns: 0
      max_image_bytes: 0

groups:
  - id: "balanced"
    default: true
    adapter: "auto"
    routing:
      strategy: "weighted_score"
      allow_cross_tier_fallback: true
    members:
      - provider: "provider-a"
        tier: 1
        weight: 100
      - provider: "provider-b"
        tier: 1
        weight: 80
      - provider: "provider-fallback"
        tier: 2
        weight: 100
```

---

## 6. 观测性、管理接口与集成要点

### 6.1 端点列表

| 端点 | 鉴权 | 用途 |
|---|---|---|
| `/v1/*`、`/groups/{group_id}/*` | Bearer / `x-api-key` | 统一数据面入口（含 `/v1/responses`、`/v1/responses/compact`、`/v1/messages`、`/v1/chat/completions`、`/v1/models` 及通用 HTTP 能力） |
| `GET /healthz` | 无（建议仅内网暴露） | 存活与就绪探针 |
| `GET /metrics` | 可选 Admin Key | Prometheus 指标（含 `continuity_staging_aborts_total`、`continuity_breaker_state`、`continuity_mutations_total`） |
| `GET /admin/v1/status` | Admin Key | 查看全部物理 `(provider, upstream_model)` 健康状态、熔断态、并发、动态学习上限及逻辑分组映射 |
| `POST /admin/v1/providers/{id}/reset` | Admin Key | 手动重置熔断器与动态学习能力上限 |
| `POST /admin/v1/reload` | Admin Key | 校验并原子热重载 `config.yaml`（同步支持 `SIGHUP`），保留物理健康与运行中并发计数 |

### 6.2 诊断响应头（供排障与监控）

- `X-Continuity-Group`：命中的逻辑分组 ID
- `X-Continuity-Provider`：最终服务的物理提供商 ID
- `X-Continuity-Request-Id`：单次请求唯一追踪 ID
- `X-Continuity-Action`：本次触发的无损自愈动作（如 `strip-encrypted`、`image-compress`）
- `X-Continuity-Exhausted`：全部候选耗尽时置为 `true`

### 6.3 与 New API / Sub2API 集成约束

1. **挂在 New API 下游**：在 New API 中为对应分组接入 1 条聚合渠道指向本网关（`/v1` 或 `/groups/{id}/v1`），透传 `prompt_cache_key`、`Session-Id`、`Thread-Id` 等会话标识。建议避免在 New API 外层对本网关已穷举失败的请求重复叠加多层重试。
2. **挂在 Sub2API 上游**：Sub2API 保持按提供商独立建组管理同商多账号池；后续为任一提供商扩号时，本网关侧零配置改动。

---

## 7. 相对当前代码库的对齐改动清单

基于对现有代码的逐行审查，将现有实现对齐至本 v2 设计需落实以下 7 项精确改动：

1. **移除服务端历史截断/折叠与摘要逻辑**：
   - 删除 `internal/sanitizer/turns.go` 及 `SummarizeEndpointConfig` / `FallbackCompaction` / `KeepRecentTurns` / `SummaryCache` 相关代码；
   - `classifier` 中将 `ActionRetryMutateTurnLimit` 收敛为 `ActionRetrySwitchTurnLimit`；
   - `orchestrator` 收到轮数超限后仅学习上限、加入 `excluded` 切无限轮商；全池均限轮时直接透传 `400 session_turn_limit_exceeded` 给客户端。
2. **重构 `scheduler.SelectCandidate` 为逐 Tier 能力判定**：
   - 轮数上限做硬过滤（支持 `turn_limit.allow_cross_tier`），全池超限时返回明确 `ReasonAllTurnLimited`；
   - 图片上限下沉到 `bestTier` 内部处理，开启 `prefer_same_tier_compress` 时留在同 Tier 压图，不再为了 50 KB 跳过整个 Tier 1 烧贵兜底商。
3. **升级粘性会话降级回切策略**：
   - 将 `sticky_allow_upgrade_tier` 扩展为 `upgrade_policy`（`never | immediate | after_idle`）+ `upgrade_idle_threshold`（默认 `5m`），基于 `SessionState.UpdatedAt` 判定空闲回切，同时保证恢复后的 `bestTier` 可获得 `Half-Open` 探活流量。
4. **修复 `orchestrator` 跨商图片上限传染与切换计数边界**：
   - 删除跨商共享的 `forceImageLimit` 与 `forceCompactTurns` 状态变量，压缩阈值严格按当前选中 `lease.EffectiveMaxImg` 独立计算；
   - 将 `if switches > routingCfg.MaxProviderSwitches` 修正为 `>=`，确保切换次数与配置严格一致。
5. **修正 `weighted_score` 冷启动 TTFT 失真**：
   - 当 `ewmaTTFTMs <= 0` 时统一使用中性值 `baseline * 0.5`，与 `lowest_latency` 保持一致，避免无样本节点权重虚高。
6. **物理熔断器按映射后上游模型建键**：
   - `scheduler` 使用 `effectiveModel := provider.MapModel(req.Model)` 作为 `modelBreaker` 与 TTFT 统计键，消除模型别名裂脑。
7. **增强确定性宕机快速熔断与 `429 Retry-After`**：
   - `error_rules` 增加 `trip_immediately: bool`，命中确定性不可用错误 1 次直入 `Open`；
   - `staging` / `classifier` 解析 `429 Retry-After` 传给 `scheduler` 作为冷却下限。

---

## 8. 故障注入验证矩阵（v2 验收标准）

| 编号 | 注入场景 | 预期行为与验收断言 |
|---|---|---|
| **T1** | Provider A 返 `200` + `response.created` 后下发 `response.failed` / EOF | Staging 拦截，不向客户端发 200；A 记流前失败；同请求无缝切 B 成功 |
| **T2** | Provider A 返 `200` + `response.in_progress` 后卡死超 `first_semantic_timeout` | 超时即中止 A 并记流前失败，同请求切 B 成功且总耗时 ≤ `total_attempt_budget` |
| **T3** | 会话在 A 完成 2 轮后 A 熔断切 B（含 `encrypted_content` / `thinking.signature`） | 事前直接剥离旧商密文/签名，B 一次 `200`，零多余 400 往返 |
| **T4** | 同商内部换号返 `400` 或暂存期 SSE `seq=9` 报 `invalid_encrypted_content` | 抬高水位线并锁定该商原地剥离重发 1 次成功，不罚熔断，后续轮次不再重放旧密文 |
| **T5** | 105 轮请求：A 限 100 轮、B 不限轮 | 事前过滤 A 路由至 B 成功；若关闭 B 仅留 A，**不截断历史**，直接透传 `400 session_turn_limit_exceeded` 给客户端 |
| **T6** | 1.1 MB 图片请求：Tier 1 仅 A 存活（限 1 MB），Tier 2 B 不限图 | `prefer_same_tier_compress=true` 时**留在 Tier 1 的 A 自动压图至 <950 KB 成功**（不跨 Tier 烧 B），第 2 轮命中压图缓存；若切到限 5 MB 的 C 时不按 1 MB 错压 |
| **T7** | 粘性会话因 Tier 1 熔断掉到 Tier 2，60s 后 Tier 1 冷却到期 | `upgrade_policy=after_idle (5m)`：5 分钟内热对话继续粘在 Tier 2 保缓存；空闲超 5 分钟后下一轮自动回切 Tier 1 并可触发 `Half-Open` 探活 |
| **T8** | A 报 `503 SERVICE_PAUSED` / `400 NO_AVAILABLE_MODELS` / `404 model_not_found`（配 `trip_immediately=true`） | **1 次即进入 `Open`**，冷却期内后续请求 0 次撞 A；`429` 带 `Retry-After: 90` 时冷却 ≥ 90s |
| **T9** | 同一上游 A 同时承接 `model-a -> upstream-x` 与原生 `upstream-x` | `model-a` 触发熔断后，原生 `upstream-x` 立即感知物理熔断并跳过 A，不重复撞墙 |
| **T10** | 正常思考期间客户端主动断开（`context.Canceled`） | 立刻取消上游请求，不增加失败计数，不误触发熔断 |
| **T11** | 上游返回真实客户端不可恢复错误（如 `context_length_exceeded`） | 不切商、不罚熔断，原样透传清晰错误体 |
| **T12** | 多对多逻辑分组复用同一物理商 + 通用 HTTP 能力（如生图/TTS/决策） | 物理并发与熔断跨组共享，会话粘性与水位线按 `(group_id, session_key)` 严格隔离，HTTP 200 业务错误命中 `error_rules` 可无损切商 |
