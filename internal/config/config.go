package config

import (
	"bytes"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration 封装 time.Duration 以支持 YAML 字符串时长（如 "25s"、"3m"）或数字秒。
type Duration time.Duration

// UnmarshalYAML 解析 YAML 时长字段。
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	if value == nil || value.Tag == "!!null" {
		return nil
	}
	var raw string
	if err := value.Decode(&raw); err == nil {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			*d = 0
			return nil
		}
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return fmt.Errorf("无效的时长格式 %q: %w", raw, err)
		}
		*d = Duration(parsed)
		return nil
	}
	var secs float64
	if err := value.Decode(&secs); err == nil {
		*d = Duration(time.Duration(secs * float64(time.Second)))
		return nil
	}
	return fmt.Errorf("无法解析时长字段 %q", value.Value)
}

// Std 返回标准库 time.Duration。
func (d Duration) Std() time.Duration {
	return time.Duration(d)
}

// Config 定义网关完整声明式配置。
type Config struct {
	Server         ServerConfig         `yaml:"server"`
	Auth           AuthConfig           `yaml:"auth"`
	State          StateConfig          `yaml:"state"`
	Routing        RoutingConfig        `yaml:"routing"`
	Staging        StagingConfig        `yaml:"staging"`
	CircuitBreaker CircuitBreakerConfig `yaml:"circuit_breaker"`
	Continuity     ContinuityConfig     `yaml:"continuity"`
	ErrorRules     []ErrorRuleConfig    `yaml:"error_rules"`
	Providers      []ProviderConfig     `yaml:"providers"`
	Groups         []GroupConfig        `yaml:"groups"`

	// 预处理后的分组索引，加速热路径分发。
	resolvedGroups map[string]*ResolvedGroup `yaml:"-"`
	defaultGroup   *ResolvedGroup            `yaml:"-"`
}

// ServerConfig 定义 HTTP 服务参数。
type ServerConfig struct {
	Listen              string   `yaml:"listen"`
	ReadHeaderTimeout   Duration `yaml:"read_header_timeout"`
	IdleTimeout         Duration `yaml:"idle_timeout"`
	ShutdownGracePeriod Duration `yaml:"shutdown_grace_period"`
	MaxRequestBodyBytes int64    `yaml:"max_request_body_bytes"`
}

// APIKeyConfig 支持纯字符串简写或带分组权限绑定的结构化 API Key 定义。
type APIKeyConfig struct {
	Key           string   `yaml:"key"`
	DefaultGroup  string   `yaml:"default_group"`
	AllowedGroups []string `yaml:"allowed_groups"`

	allowAll   bool                `yaml:"-"`
	allowedSet map[string]struct{} `yaml:"-"`
}

// UnmarshalYAML 同时兼容 YAML 字符串条目与对象条目。
func (a *APIKeyConfig) UnmarshalYAML(value *yaml.Node) error {
	if value == nil || value.Tag == "!!null" {
		return nil
	}
	if value.Kind == yaml.ScalarNode {
		var s string
		if err := value.Decode(&s); err != nil {
			return err
		}
		a.Key = strings.TrimSpace(s)
		return nil
	}
	type alias struct {
		Key           string   `yaml:"key"`
		DefaultGroup  string   `yaml:"default_group"`
		AllowedGroups []string `yaml:"allowed_groups"`
	}
	var raw alias
	if err := value.Decode(&raw); err != nil {
		return err
	}
	a.Key = strings.TrimSpace(raw.Key)
	a.DefaultGroup = strings.TrimSpace(raw.DefaultGroup)
	a.AllowedGroups = raw.AllowedGroups
	return nil
}

// AllowsGroup 检查该密钥是否有权访问目标路由分组。
func (a *APIKeyConfig) AllowsGroup(groupID string) bool {
	if a == nil || a.allowAll || len(a.allowedSet) == 0 {
		return true
	}
	_, ok := a.allowedSet[groupID]
	return ok
}

// AuthConfig 定义数据面与管理面鉴权配置。
type AuthConfig struct {
	APIKeys              []APIKeyConfig `yaml:"api_keys"`
	AllowUnauthenticated bool           `yaml:"allow_unauthenticated"`
	AdminAPIKey          string         `yaml:"admin_api_key"`
	MetricsRequireAuth   bool           `yaml:"metrics_require_auth"`
}

// StateConfig 定义会话状态存储后端配置。
type StateConfig struct {
	Backend        string   `yaml:"backend"` // memory | redis
	SessionTTL     Duration `yaml:"session_ttl"`
	MaxSessions    int      `yaml:"max_sessions"`
	RedisURL       string   `yaml:"redis_url"`
	RedisKeyPrefix string   `yaml:"redis_key_prefix"`
}

// RoutingConfig 定义路由策略、预算与粘性配置。
type RoutingConfig struct {
	Strategy               string              `yaml:"strategy"` // weighted_score | lowest_latency | ordered
	TotalAttemptBudget     Duration            `yaml:"total_attempt_budget"`
	MaxProviderSwitches    *int                `yaml:"max_provider_switches"`
	AllowCrossTierFallback *bool               `yaml:"allow_cross_tier_fallback"`
	StickySession          StickySessionConfig `yaml:"sticky_session"`
}

// RoutingOverride 允许在单个逻辑分组内覆写全局路由参数。
type RoutingOverride struct {
	Strategy               string               `yaml:"strategy"`
	TotalAttemptBudget     Duration             `yaml:"total_attempt_budget"`
	MaxProviderSwitches    *int                 `yaml:"max_provider_switches"`
	AllowCrossTierFallback *bool                `yaml:"allow_cross_tier_fallback"`
	StickySession          *StickySessionConfig `yaml:"sticky_session"`
}

// StickySessionConfig 定义会话粘性与降级回切配置。
type StickySessionConfig struct {
	Enabled                *bool    `yaml:"enabled"`
	PreferSameProvider     *bool    `yaml:"prefer_same_provider"`
	UpgradePolicy          string   `yaml:"upgrade_policy"`         // never | immediate | after_idle
	UpgradeIdleThreshold   Duration `yaml:"upgrade_idle_threshold"` // 仅 after_idle 生效，默认 5m
	StickyAllowUpgradeTier *bool    `yaml:"sticky_allow_upgrade_tier,omitempty"`
}

// StagingConfig 定义首有效输出前暂存代理配置。
type StagingConfig struct {
	Enabled              *bool                      `yaml:"enabled"`
	MaxStagingBytes      int                        `yaml:"max_staging_bytes"`
	FirstSemanticTimeout FirstSemanticTimeoutConfig `yaml:"first_semantic_timeout"`
}

// StagingOverride 允许在单个逻辑分组内覆写暂存与首包超时配置（如生图、语音、决策不同延迟曲线）。
type StagingOverride struct {
	Enabled              *bool                       `yaml:"enabled"`
	MaxStagingBytes      int                         `yaml:"max_staging_bytes"`
	FirstSemanticTimeout *FirstSemanticTimeoutConfig `yaml:"first_semantic_timeout"`
}

// FirstSemanticTimeoutConfig 定义按推理档位分档的首包超时。
type FirstSemanticTimeoutConfig struct {
	Default  Duration            `yaml:"default"`
	ByEffort map[string]Duration `yaml:"by_effort"`
}

// CircuitBreakerConfig 定义滑动窗口健康度与三态熔断参数。
type CircuitBreakerConfig struct {
	WindowSize            Duration `yaml:"window_size"`
	BucketSize            Duration `yaml:"bucket_size"`
	ConsecutiveFailures   int      `yaml:"consecutive_failures"`
	MinSamples            int      `yaml:"min_samples"`
	ErrorRateThreshold    float64  `yaml:"error_rate_threshold"`
	BaseCooldown          Duration `yaml:"base_cooldown"`
	MaxCooldown           Duration `yaml:"max_cooldown"`
	TTFTBaselineMs        float64  `yaml:"ttft_baseline_ms"`
	PostCommitErrorWeight float64  `yaml:"post_commit_error_weight"`
}

// ContinuityConfig 定义有状态长程续跑与输入适配策略。
type ContinuityConfig struct {
	EncryptedReasoning EncryptedReasoningConfig `yaml:"encrypted_reasoning"`
	TurnLimit          TurnLimitConfig          `yaml:"turn_limit"`
	ImageAdaptation    ImageAdaptationConfig    `yaml:"image_adaptation"`
}

// EncryptedReasoningConfig 定义加密推理块剥离策略。
type EncryptedReasoningConfig struct {
	StripOnProviderSwitch        *bool  `yaml:"strip_on_provider_switch"`
	RetryOnInvalidEncryptedError *bool  `yaml:"retry_on_invalid_encrypted_error"`
	Strategy                     string `yaml:"strategy"` // drop_item | strip_field
}

// TurnLimitConfig 定义单会话轮数纯路由避让配置（服务端严禁截断或折叠可见对话历史）。
type TurnLimitConfig struct {
	Enabled         *bool    `yaml:"enabled"`
	CountMode       string   `yaml:"count_mode"`       // grouped_turns | raw_assistant_items
	AllowCrossTier  *bool    `yaml:"allow_cross_tier"` // 轮数超限时是否允许跨梯队路由至无上限提供商
	LearnedLimitTTL Duration `yaml:"learned_limit_ttl"`
}

// ImageAdaptationConfig 定义超限图片自适应重编码压缩配置。
type ImageAdaptationConfig struct {
	Enabled                        *bool    `yaml:"enabled"`
	PreferSameTierCompress         *bool    `yaml:"prefer_same_tier_compress"`          // 同梯队全限图时优先本梯队压图，避免跨梯队升价
	PreferStickyCompressOverSwitch *bool    `yaml:"prefer_sticky_compress_over_switch"` // 已粘性会话遇限图时优先原地压图保缓存
	SafetyMarginRatio              float64  `yaml:"safety_margin_ratio"`
	MaxDimension                   int      `yaml:"max_dimension"`
	QualitySteps                   []int    `yaml:"quality_steps"`
	CacheMaxBytes                  int64    `yaml:"cache_max_bytes"`
	CacheTTL                       Duration `yaml:"cache_ttl"`
}

// ErrorRuleConfig 定义自定义语义错误分类规则（支持 HTTP 4xx/5xx 以及 HTTP 200 业务错误拦截）。
type ErrorRuleConfig struct {
	Name            string   `yaml:"name"`
	Priority        int      `yaml:"priority"`
	StatusCodes     []int    `yaml:"status_codes"`
	BodyPatterns    []string `yaml:"body_patterns"`
	Action          string   `yaml:"action"`
	TripImmediately bool     `yaml:"trip_immediately"`
}

// ProviderConfig 定义单个物理上游提供商节点配置（全局共享连接、并发上限、熔断与健康状态）。
type ProviderConfig struct {
	ID                   string                      `yaml:"id"`
	Enabled              *bool                       `yaml:"enabled"`
	Tier                 int                         `yaml:"tier"`
	Weight               float64                     `yaml:"weight"`
	BaseURL              string                      `yaml:"base_url"`
	APIKey               string                      `yaml:"api_key"`
	AuthHeader           string                      `yaml:"auth_header"` // auto | bearer | x-api-key | both | none
	Protocols            []string                    `yaml:"protocols"`   // 空或 "*" 表示兼容全部协议/能力；可选 responses | messages | chat_completions | generic_http
	MaxConcurrency       int                         `yaml:"max_concurrency"`
	Models               []string                    `yaml:"models"`
	ModelMapping         map[string]string           `yaml:"model_mapping"`
	PathMapping          map[string]string           `yaml:"path_mapping"`
	Headers              map[string]string           `yaml:"headers"`
	FirstSemanticTimeout *FirstSemanticTimeoutConfig `yaml:"first_semantic_timeout"`
	Capabilities         ProviderCapabilities        `yaml:"capabilities"`

	// 预处理后的集合，加速热路径匹配。
	modelSet         map[string]struct{} `yaml:"-"`
	wildcard         bool                `yaml:"-"`
	protocolSet      map[string]struct{} `yaml:"-"`
	protocolWildcard bool                `yaml:"-"`
	orderIndex       int                 `yaml:"-"`
}

// ProviderCapabilities 声明物理提供商能力约束。
type ProviderCapabilities struct {
	MaxTurns      int   `yaml:"max_turns"`
	MaxImageBytes int64 `yaml:"max_image_bytes"`
}

// GroupConfig 定义单个逻辑路由出口分组，支持多对多复用底层物理提供商。
type GroupConfig struct {
	ID         string              `yaml:"id"`
	Default    bool                `yaml:"default"`
	Adapter    string              `yaml:"adapter"`     // auto | responses | messages | chat_completions | generic_http
	ModelField string              `yaml:"model_field"` // 通用 JSON 接口用于提取路由键的字段名（默认 "model"）
	Routing    *RoutingOverride    `yaml:"routing"`
	Staging    *StagingOverride    `yaml:"staging"`
	Members    []GroupMemberConfig `yaml:"members"`
}

// GroupMemberConfig 定义逻辑分组内对某个物理提供商的引用及该组专属覆写。
type GroupMemberConfig struct {
	Provider     string            `yaml:"provider"`
	Enabled      *bool             `yaml:"enabled"`
	Tier         int               `yaml:"tier"`
	Weight       float64           `yaml:"weight"`
	Models       []string          `yaml:"models"`
	ModelMapping map[string]string `yaml:"model_mapping"`
	PathMapping  map[string]string `yaml:"path_mapping"`
	Headers      map[string]string `yaml:"headers"`
}

// ResolvedGroup 保存预处理后的逻辑分组配置与组内有效成员视图。
type ResolvedGroup struct {
	ID         string
	Default    bool
	Adapter    string
	ModelField string
	Routing    RoutingConfig
	Staging    StagingConfig
	Members    []*ResolvedMember
}

// ResolvedMember 将逻辑分组内的覆写（梯队、权重、模型集、路径映射、请求头）与底层物理提供商绑定。
type ResolvedMember struct {
	Provider          *ProviderConfig // 已应用本组覆写后的只读视图（ID/MaxConcurrency/Capabilities 与物理节点一致）
	PhysicalProvider  *ProviderConfig // 指向原始顶层物理提供商
	Tier              int
	Weight            float64
	OrderIndex        int
	Enabled           bool
}

// IsEnabled 返回该提供商是否启用。
func (p *ProviderConfig) IsEnabled() bool {
	return p.Enabled == nil || *p.Enabled
}

// SupportsModel 检查该提供商是否支持指定模型/目标键。
func (p *ProviderConfig) SupportsModel(model string) bool {
	if p.wildcard {
		return true
	}
	_, ok := p.modelSet[model]
	return ok
}

// SupportsProtocol 检查该提供商是否支持指定协议/能力（responses | messages | chat_completions | generic_http）。
// 未显式配置 protocols 时默认兼容全部能力。
func (p *ProviderConfig) SupportsProtocol(proto string) bool {
	if proto == "" || p.protocolWildcard || len(p.protocolSet) == 0 {
		return true
	}
	norm := strings.ToLower(strings.TrimSpace(proto))
	if _, ok := p.protocolSet[norm]; ok {
		return true
	}
	if norm == "generic_http" {
		if _, ok := p.protocolSet["generic"]; ok {
			return true
		}
		if _, ok := p.protocolSet["http"]; ok {
			return true
		}
	}
	return false
}

// OrderIndex 返回该提供商在配置中的声明顺序索引。
func (p *ProviderConfig) OrderIndex() int {
	return p.orderIndex
}

// MapModel 返回客户端请求模型在该提供商上映射后的真实上游模型名。
func (p *ProviderConfig) MapModel(model string) string {
	if p != nil && len(p.ModelMapping) > 0 {
		if mapped, ok := p.ModelMapping[model]; ok && strings.TrimSpace(mapped) != "" {
			return strings.TrimSpace(mapped)
		}
	}
	return model
}

// ResolvePath 按提供商的 path_mapping 解析发往上游的实际路径（支持精确匹配与前缀匹配）。
func (p *ProviderConfig) ResolvePath(incomingPath string) string {
	if p == nil || len(p.PathMapping) == 0 {
		return incomingPath
	}
	if mapped, ok := p.PathMapping[incomingPath]; ok && mapped != "" {
		return mapped
	}
	// 最长前缀匹配（例如 "/v1/audio/" -> "/api/v2/audio/"）
	bestPrefix := ""
	bestTarget := ""
	for prefix, target := range p.PathMapping {
		if strings.HasSuffix(prefix, "/") && strings.HasPrefix(incomingPath, prefix) && len(prefix) > len(bestPrefix) {
			bestPrefix = prefix
			bestTarget = target
		}
	}
	if bestPrefix != "" {
		suffix := strings.TrimPrefix(incomingPath, bestPrefix)
		if bestTarget != "" && !strings.HasSuffix(bestTarget, "/") && suffix != "" {
			return bestTarget + "/" + suffix
		}
		return bestTarget + suffix
	}
	return incomingPath
}

// ResolveGroup 按分组 ID 查找已解析的逻辑分组。
func (c *Config) ResolveGroup(groupID string) (*ResolvedGroup, bool) {
	if c == nil {
		return nil, false
	}
	if groupID == "" {
		if c.defaultGroup != nil {
			return c.defaultGroup, true
		}
		return nil, false
	}
	g, ok := c.resolvedGroups[groupID]
	return g, ok
}

// DefaultGroup 返回默认逻辑分组。
func (c *Config) DefaultGroup() *ResolvedGroup {
	if c == nil {
		return nil
	}
	return c.defaultGroup
}

// AllGroups 返回全部逻辑分组列表（按配置声明顺序）。
func (c *Config) AllGroups() []*ResolvedGroup {
	if c == nil {
		return nil
	}
	if len(c.Groups) == 0 {
		if c.defaultGroup != nil {
			return []*ResolvedGroup{c.defaultGroup}
		}
		return nil
	}
	out := make([]*ResolvedGroup, 0, len(c.Groups))
	for _, g := range c.Groups {
		if rg, ok := c.resolvedGroups[g.ID]; ok {
			out = append(out, rg)
		}
	}
	return out
}

// FirstSemanticTimeoutFor 返回给定提供商在指定推理档位下的首有效输出超时。
func (c *Config) FirstSemanticTimeoutFor(p *ProviderConfig, effort string) time.Duration {
	return firstSemanticTimeoutFrom(c.Staging.FirstSemanticTimeout, p, effort)
}

// FirstSemanticTimeoutForGroup 按分组覆写与提供商覆写计算首有效输出超时。
func (c *Config) FirstSemanticTimeoutForGroup(g *ResolvedGroup, p *ProviderConfig, effort string) time.Duration {
	base := c.Staging.FirstSemanticTimeout
	if g != nil {
		base = g.Staging.FirstSemanticTimeout
	}
	return firstSemanticTimeoutFrom(base, p, effort)
}

func firstSemanticTimeoutFrom(base FirstSemanticTimeoutConfig, p *ProviderConfig, effort string) time.Duration {
	effort = strings.ToLower(strings.TrimSpace(effort))
	if p != nil && p.FirstSemanticTimeout != nil {
		if effort != "" {
			if d, ok := p.FirstSemanticTimeout.ByEffort[effort]; ok && d.Std() > 0 {
				return d.Std()
			}
		}
		if p.FirstSemanticTimeout.Default.Std() > 0 {
			return p.FirstSemanticTimeout.Default.Std()
		}
	}
	if effort != "" {
		if d, ok := base.ByEffort[effort]; ok && d.Std() > 0 {
			return d.Std()
		}
	}
	if base.Default.Std() > 0 {
		return base.Default.Std()
	}
	return 25 * time.Second
}

// BoolVal 返回可空布尔指针值（nil 时返回 fallback）。
func BoolVal(b *bool, fallback bool) bool {
	if b == nil {
		return fallback
	}
	return *b
}

// IntVal 返回可空整型指针值（nil 时返回 fallback）。
func IntVal(n *int, fallback int) int {
	if n == nil {
		return fallback
	}
	return *n
}

func boolPtr(v bool) *bool {
	return &v
}

func intPtr(v int) *int {
	return &v
}

var envVarPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(:-([^}]*))?\}`)

// ExpandEnvVars 展开配置文本中的 ${ENV_VAR} 与 ${ENV_VAR:-default} 占位符。
func ExpandEnvVars(raw []byte) []byte {
	return envVarPattern.ReplaceAllFunc(raw, func(match []byte) []byte {
		parts := envVarPattern.FindSubmatch(match)
		if len(parts) < 2 {
			return match
		}
		name := string(parts[1])
		if val, ok := os.LookupEnv(name); ok && val != "" {
			return []byte(val)
		}
		if len(parts) >= 4 && len(parts[2]) > 0 {
			return parts[3]
		}
		if val, ok := os.LookupEnv(name); ok {
			return []byte(val)
		}
		return nil
	})
}

// LoadFile 从磁盘加载、展开环境变量并校验配置。
func LoadFile(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取配置文件失败: %w", err)
	}
	return Parse(raw)
}

// Parse 解析 YAML 字节内容，展开环境变量、填充默认值并校验。
func Parse(raw []byte) (*Config, error) {
	expanded := ExpandEnvVars(raw)
	cfg := &Config{}
	dec := yaml.NewDecoder(bytes.NewReader(expanded))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil {
		return nil, fmt.Errorf("解析 YAML 配置失败: %w", err)
	}
	applyDefaults(cfg)
	if err := validateAndResolve(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

func applyDefaults(cfg *Config) {
	if strings.TrimSpace(cfg.Server.Listen) == "" {
		cfg.Server.Listen = ":8090"
	}
	if cfg.Server.ReadHeaderTimeout <= 0 {
		cfg.Server.ReadHeaderTimeout = Duration(15 * time.Second)
	}
	if cfg.Server.IdleTimeout <= 0 {
		cfg.Server.IdleTimeout = Duration(120 * time.Second)
	}
	if cfg.Server.ShutdownGracePeriod <= 0 {
		cfg.Server.ShutdownGracePeriod = Duration(90 * time.Second)
	}
	if cfg.Server.MaxRequestBodyBytes <= 0 {
		cfg.Server.MaxRequestBodyBytes = 33554432 // 32 MiB
	}

	if strings.TrimSpace(cfg.State.Backend) == "" {
		cfg.State.Backend = "memory"
	}
	cfg.State.Backend = strings.ToLower(strings.TrimSpace(cfg.State.Backend))
	if cfg.State.SessionTTL <= 0 {
		cfg.State.SessionTTL = Duration(2 * time.Hour)
	}
	if cfg.State.MaxSessions <= 0 {
		cfg.State.MaxSessions = 50000
	}
	if strings.TrimSpace(cfg.State.RedisKeyPrefix) == "" {
		cfg.State.RedisKeyPrefix = "lcg:session:"
	}

	if strings.TrimSpace(cfg.Routing.Strategy) == "" {
		cfg.Routing.Strategy = "weighted_score"
	}
	cfg.Routing.Strategy = strings.ToLower(strings.TrimSpace(cfg.Routing.Strategy))
	if cfg.Routing.TotalAttemptBudget <= 0 {
		cfg.Routing.TotalAttemptBudget = Duration(90 * time.Second)
	}
	if cfg.Routing.MaxProviderSwitches == nil {
		cfg.Routing.MaxProviderSwitches = intPtr(4)
	}
	if cfg.Routing.AllowCrossTierFallback == nil {
		cfg.Routing.AllowCrossTierFallback = boolPtr(true)
	}
	if cfg.Routing.StickySession.Enabled == nil {
		cfg.Routing.StickySession.Enabled = boolPtr(true)
	}
	if cfg.Routing.StickySession.PreferSameProvider == nil {
		cfg.Routing.StickySession.PreferSameProvider = boolPtr(true)
	}
	cfg.Routing.StickySession.UpgradePolicy = strings.ToLower(strings.TrimSpace(cfg.Routing.StickySession.UpgradePolicy))
	if cfg.Routing.StickySession.UpgradePolicy == "" {
		if cfg.Routing.StickySession.StickyAllowUpgradeTier != nil {
			if *cfg.Routing.StickySession.StickyAllowUpgradeTier {
				cfg.Routing.StickySession.UpgradePolicy = "immediate"
			} else {
				cfg.Routing.StickySession.UpgradePolicy = "never"
			}
		} else {
			cfg.Routing.StickySession.UpgradePolicy = "after_idle"
		}
	}
	if cfg.Routing.StickySession.UpgradeIdleThreshold <= 0 {
		cfg.Routing.StickySession.UpgradeIdleThreshold = Duration(5 * time.Minute)
	}

	if cfg.Staging.Enabled == nil {
		cfg.Staging.Enabled = boolPtr(true)
	}
	if cfg.Staging.MaxStagingBytes <= 0 {
		cfg.Staging.MaxStagingBytes = 4194304 // 4 MiB
	}
	if cfg.Staging.FirstSemanticTimeout.Default <= 0 {
		cfg.Staging.FirstSemanticTimeout.Default = Duration(25 * time.Second)
	}
	defaultEffort := map[string]Duration{
		"none":    Duration(20 * time.Second),
		"minimal": Duration(20 * time.Second),
		"low":     Duration(20 * time.Second),
		"medium":  Duration(25 * time.Second),
		"high":    Duration(35 * time.Second),
		"xhigh":   Duration(50 * time.Second),
		"max":     Duration(50 * time.Second),
	}
	if cfg.Staging.FirstSemanticTimeout.ByEffort == nil {
		cfg.Staging.FirstSemanticTimeout.ByEffort = defaultEffort
	} else {
		normalized := make(map[string]Duration, len(defaultEffort))
		for k, v := range defaultEffort {
			normalized[k] = v
		}
		for k, v := range cfg.Staging.FirstSemanticTimeout.ByEffort {
			normalized[strings.ToLower(strings.TrimSpace(k))] = v
		}
		cfg.Staging.FirstSemanticTimeout.ByEffort = normalized
	}

	if cfg.CircuitBreaker.WindowSize <= 0 {
		cfg.CircuitBreaker.WindowSize = Duration(3 * time.Minute)
	}
	if cfg.CircuitBreaker.BucketSize <= 0 {
		cfg.CircuitBreaker.BucketSize = Duration(30 * time.Second)
	}
	if cfg.CircuitBreaker.ConsecutiveFailures <= 0 {
		cfg.CircuitBreaker.ConsecutiveFailures = 2
	}
	if cfg.CircuitBreaker.MinSamples <= 0 {
		cfg.CircuitBreaker.MinSamples = 5
	}
	if cfg.CircuitBreaker.ErrorRateThreshold <= 0 {
		cfg.CircuitBreaker.ErrorRateThreshold = 0.50
	}
	if cfg.CircuitBreaker.BaseCooldown <= 0 {
		cfg.CircuitBreaker.BaseCooldown = Duration(60 * time.Second)
	}
	if cfg.CircuitBreaker.MaxCooldown <= 0 {
		cfg.CircuitBreaker.MaxCooldown = Duration(300 * time.Second)
	}
	if cfg.CircuitBreaker.TTFTBaselineMs <= 0 {
		cfg.CircuitBreaker.TTFTBaselineMs = 8000
	}
	if cfg.CircuitBreaker.PostCommitErrorWeight <= 0 {
		cfg.CircuitBreaker.PostCommitErrorWeight = 0.5
	}

	if cfg.Continuity.EncryptedReasoning.StripOnProviderSwitch == nil {
		cfg.Continuity.EncryptedReasoning.StripOnProviderSwitch = boolPtr(true)
	}
	if cfg.Continuity.EncryptedReasoning.RetryOnInvalidEncryptedError == nil {
		cfg.Continuity.EncryptedReasoning.RetryOnInvalidEncryptedError = boolPtr(true)
	}
	if strings.TrimSpace(cfg.Continuity.EncryptedReasoning.Strategy) == "" {
		cfg.Continuity.EncryptedReasoning.Strategy = "drop_item"
	}
	cfg.Continuity.EncryptedReasoning.Strategy = strings.ToLower(strings.TrimSpace(cfg.Continuity.EncryptedReasoning.Strategy))

	if cfg.Continuity.TurnLimit.Enabled == nil {
		cfg.Continuity.TurnLimit.Enabled = boolPtr(true)
	}
	if strings.TrimSpace(cfg.Continuity.TurnLimit.CountMode) == "" {
		cfg.Continuity.TurnLimit.CountMode = "grouped_turns"
	}
	cfg.Continuity.TurnLimit.CountMode = strings.ToLower(strings.TrimSpace(cfg.Continuity.TurnLimit.CountMode))
	if cfg.Continuity.TurnLimit.AllowCrossTier == nil {
		cfg.Continuity.TurnLimit.AllowCrossTier = boolPtr(true)
	}
	if cfg.Continuity.TurnLimit.LearnedLimitTTL <= 0 {
		cfg.Continuity.TurnLimit.LearnedLimitTTL = Duration(6 * time.Hour)
	}

	if cfg.Continuity.ImageAdaptation.Enabled == nil {
		cfg.Continuity.ImageAdaptation.Enabled = boolPtr(true)
	}
	if cfg.Continuity.ImageAdaptation.PreferSameTierCompress == nil {
		cfg.Continuity.ImageAdaptation.PreferSameTierCompress = boolPtr(true)
	}
	if cfg.Continuity.ImageAdaptation.PreferStickyCompressOverSwitch == nil {
		cfg.Continuity.ImageAdaptation.PreferStickyCompressOverSwitch = boolPtr(true)
	}
	if cfg.Continuity.ImageAdaptation.SafetyMarginRatio <= 0 || cfg.Continuity.ImageAdaptation.SafetyMarginRatio > 1 {
		cfg.Continuity.ImageAdaptation.SafetyMarginRatio = 0.95
	}
	if cfg.Continuity.ImageAdaptation.MaxDimension <= 0 {
		cfg.Continuity.ImageAdaptation.MaxDimension = 2048
	}
	if len(cfg.Continuity.ImageAdaptation.QualitySteps) == 0 {
		cfg.Continuity.ImageAdaptation.QualitySteps = []int{85, 75, 65, 55}
	}
	if cfg.Continuity.ImageAdaptation.CacheMaxBytes <= 0 {
		cfg.Continuity.ImageAdaptation.CacheMaxBytes = 67108864 // 64 MiB
	}
	if cfg.Continuity.ImageAdaptation.CacheTTL <= 0 {
		cfg.Continuity.ImageAdaptation.CacheTTL = Duration(30 * time.Minute)
	}

	for i := range cfg.Providers {
		p := &cfg.Providers[i]
		p.orderIndex = i
		if p.Enabled == nil {
			p.Enabled = boolPtr(true)
		}
		if p.Tier <= 0 {
			p.Tier = 1
		}
		if p.Weight <= 0 {
			p.Weight = 100
		}
		if p.MaxConcurrency <= 0 {
			p.MaxConcurrency = 10
		}
		p.BaseURL = strings.TrimRight(strings.TrimSpace(p.BaseURL), "/")
		p.AuthHeader = strings.ToLower(strings.TrimSpace(p.AuthHeader))
		if p.AuthHeader == "" {
			p.AuthHeader = "auto"
		}
		p.modelSet, p.wildcard = buildStringSet(p.Models)
		p.protocolSet, p.protocolWildcard = buildLowerSet(p.Protocols)
		if len(p.Protocols) == 0 {
			p.protocolWildcard = true
		}
		if p.FirstSemanticTimeout != nil && len(p.FirstSemanticTimeout.ByEffort) > 0 {
			normalized := make(map[string]Duration, len(p.FirstSemanticTimeout.ByEffort))
			for k, v := range p.FirstSemanticTimeout.ByEffort {
				normalized[strings.ToLower(strings.TrimSpace(k))] = v
			}
			p.FirstSemanticTimeout.ByEffort = normalized
		}
	}
}

func buildStringSet(items []string) (map[string]struct{}, bool) {
	set := make(map[string]struct{}, len(items))
	wildcard := false
	for _, it := range items {
		it = strings.TrimSpace(it)
		if it == "*" {
			wildcard = true
		}
		if it != "" {
			set[it] = struct{}{}
		}
	}
	return set, wildcard
}

func buildLowerSet(items []string) (map[string]struct{}, bool) {
	set := make(map[string]struct{}, len(items))
	wildcard := false
	for _, it := range items {
		it = strings.ToLower(strings.TrimSpace(it))
		if it == "*" {
			wildcard = true
		}
		if it != "" {
			set[it] = struct{}{}
		}
	}
	return set, wildcard
}

func validateAndResolve(cfg *Config) error {
	var errs []error

	// 清理空白 API Key 并预处理允许分组集合。
	validKeys := make([]APIKeyConfig, 0, len(cfg.Auth.APIKeys))
	for _, k := range cfg.Auth.APIKeys {
		k.Key = strings.TrimSpace(k.Key)
		if k.Key == "" {
			continue
		}
		k.DefaultGroup = strings.TrimSpace(k.DefaultGroup)
		if len(k.AllowedGroups) == 0 {
			k.allowAll = true
		} else {
			k.allowedSet, k.allowAll = buildStringSet(k.AllowedGroups)
		}
		validKeys = append(validKeys, k)
	}
	cfg.Auth.APIKeys = validKeys
	if len(cfg.Auth.APIKeys) == 0 && !cfg.Auth.AllowUnauthenticated {
		errs = append(errs, errors.New("auth.api_keys 不能为空（若确认需要无鉴权模式，请显式设置 auth.allow_unauthenticated: true）"))
	}

	switch cfg.State.Backend {
	case "memory":
	case "redis":
		if strings.TrimSpace(cfg.State.RedisURL) == "" {
			errs = append(errs, errors.New("state.backend 为 redis 时必须设置 state.redis_url"))
		}
	default:
		errs = append(errs, fmt.Errorf("不支持的 state.backend: %q", cfg.State.Backend))
	}

	if err := validateRoutingConfig(cfg.Routing); err != nil {
		errs = append(errs, err)
	}

	if cfg.CircuitBreaker.BucketSize.Std() <= 0 || cfg.CircuitBreaker.WindowSize.Std() < cfg.CircuitBreaker.BucketSize.Std() {
		errs = append(errs, errors.New("circuit_breaker.window_size 必须大于等于 bucket_size"))
	}
	if cfg.CircuitBreaker.ErrorRateThreshold <= 0 || cfg.CircuitBreaker.ErrorRateThreshold > 1 {
		errs = append(errs, errors.New("circuit_breaker.error_rate_threshold 必须在 (0, 1] 范围内"))
	}
	if cfg.CircuitBreaker.MaxCooldown < cfg.CircuitBreaker.BaseCooldown {
		errs = append(errs, errors.New("circuit_breaker.max_cooldown 不能小于 base_cooldown"))
	}

	switch cfg.Continuity.EncryptedReasoning.Strategy {
	case "drop_item", "strip_field":
	default:
		errs = append(errs, fmt.Errorf("不支持的 continuity.encrypted_reasoning.strategy: %q", cfg.Continuity.EncryptedReasoning.Strategy))
	}

	switch cfg.Continuity.TurnLimit.CountMode {
	case "grouped_turns", "raw_assistant_items":
	default:
		errs = append(errs, fmt.Errorf("不支持的 continuity.turn_limit.count_mode: %q", cfg.Continuity.TurnLimit.CountMode))
	}

	validActions := map[string]struct{}{
		"RETRY_MUTATE_STRIP_ENCRYPTED": {},
		"RETRY_MUTATE_IMAGE_COMPRESS":  {},
		"RETRY_SWITCH_TURN_LIMIT":      {},
		"RETRY_SWITCH_PROVIDER_HARD":   {},
		"FAIL_CLIENT_PASSTHROUGH":      {},
	}
	for i, rule := range cfg.ErrorRules {
		if _, ok := validActions[strings.ToUpper(strings.TrimSpace(rule.Action))]; !ok {
			errs = append(errs, fmt.Errorf("error_rules[%d](%s) 包含无效动作 %q", i, rule.Name, rule.Action))
		}
		if len(rule.StatusCodes) == 0 && len(rule.BodyPatterns) == 0 {
			errs = append(errs, fmt.Errorf("error_rules[%d](%s) 至少需要设置 status_codes 或 body_patterns", i, rule.Name))
		}
		for _, pattern := range rule.BodyPatterns {
			if _, err := regexp.Compile(pattern); err != nil {
				errs = append(errs, fmt.Errorf("error_rules[%d](%s) 正则 %q 无效: %w", i, rule.Name, pattern, err))
			}
		}
	}

	if len(cfg.Providers) == 0 {
		errs = append(errs, errors.New("providers 不能为空"))
	}
	providersByID := make(map[string]*ProviderConfig, len(cfg.Providers))
	enabledCount := 0
	for i := range cfg.Providers {
		p := &cfg.Providers[i]
		p.ID = strings.TrimSpace(p.ID)
		if p.ID == "" {
			errs = append(errs, fmt.Errorf("providers[%d].id 不能为空", i))
			continue
		}
		if _, exists := providersByID[p.ID]; exists {
			errs = append(errs, fmt.Errorf("providers 中存在重复的 id: %q", p.ID))
		}
		providersByID[p.ID] = p

		if !p.IsEnabled() {
			continue
		}
		enabledCount++
		if p.BaseURL == "" {
			errs = append(errs, fmt.Errorf("provider %q 缺少 base_url", p.ID))
		} else if u, err := url.Parse(p.BaseURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Errorf("provider %q 的 base_url %q 无效", p.ID, p.BaseURL))
		}
		if len(p.modelSet) == 0 {
			// 对通用能力/非标准模型接口，若显式包含 generic_http 协议，默认放通 "*"；否则要求声明 models。
			if p.SupportsProtocol("generic_http") && !p.protocolWildcard {
				p.Models = []string{"*"}
				p.modelSet, p.wildcard = buildStringSet(p.Models)
			} else {
				errs = append(errs, fmt.Errorf("provider %q 至少需要声明一个支持模型（或 \"*\"）", p.ID))
			}
		}
		switch p.AuthHeader {
		case "auto", "bearer", "x-api-key", "both", "none":
		default:
			errs = append(errs, fmt.Errorf("provider %q 包含不支持的 auth_header: %q", p.ID, p.AuthHeader))
		}
		for _, pr := range p.Protocols {
			switch strings.ToLower(strings.TrimSpace(pr)) {
			case "*", "responses", "messages", "chat_completions", "generic_http", "generic", "http":
			default:
				errs = append(errs, fmt.Errorf("provider %q 包含不支持的协议 %q", p.ID, pr))
			}
		}
	}
	if enabledCount == 0 {
		errs = append(errs, errors.New("至少需要一个 enabled=true 的 provider"))
	}

	// 构建并校验多对多逻辑分组（未声明 groups 时合成向后兼容的隐式 default 分组）。
	cfg.resolvedGroups = make(map[string]*ResolvedGroup)
	if len(cfg.Groups) == 0 {
		members := make([]*ResolvedMember, 0, len(cfg.Providers))
		for i := range cfg.Providers {
			p := &cfg.Providers[i]
			members = append(members, &ResolvedMember{
				Provider:         p,
				PhysicalProvider: p,
				Tier:             p.Tier,
				Weight:           p.Weight,
				OrderIndex:       i,
				Enabled:          p.IsEnabled(),
			})
		}
		rg := &ResolvedGroup{
			ID:      "default",
			Default: true,
			Adapter: "auto",
			Routing: cfg.Routing,
			Staging: cfg.Staging,
			Members: members,
		}
		cfg.resolvedGroups["default"] = rg
		cfg.defaultGroup = rg
	} else {
		for i := range cfg.Groups {
			g := &cfg.Groups[i]
			g.ID = strings.TrimSpace(g.ID)
			if g.ID == "" {
				errs = append(errs, fmt.Errorf("groups[%d].id 不能为空", i))
				continue
			}
			if _, dup := cfg.resolvedGroups[g.ID]; dup {
				errs = append(errs, fmt.Errorf("groups 中存在重复的 id: %q", g.ID))
				continue
			}
			adapter := strings.ToLower(strings.TrimSpace(g.Adapter))
			if adapter == "" {
				adapter = "auto"
			}
			switch adapter {
			case "auto", "responses", "messages", "chat_completions", "generic_http":
			default:
				errs = append(errs, fmt.Errorf("group %q 包含不支持的 adapter: %q", g.ID, g.Adapter))
			}

			effRouting := mergeRoutingConfig(cfg.Routing, g.Routing)
			if err := validateRoutingConfig(effRouting); err != nil {
				errs = append(errs, fmt.Errorf("group %q: %w", g.ID, err))
			}
			effStaging := mergeStagingConfig(cfg.Staging, g.Staging)

			if len(g.Members) == 0 {
				errs = append(errs, fmt.Errorf("group %q 的 members 不能为空", g.ID))
				continue
			}

			seenMembers := make(map[string]struct{}, len(g.Members))
			members := make([]*ResolvedMember, 0, len(g.Members))
			activeMembers := 0
			for j, m := range g.Members {
				pid := strings.TrimSpace(m.Provider)
				phys, ok := providersByID[pid]
				if !ok {
					errs = append(errs, fmt.Errorf("group %q 的 members[%d] 引用了不存在的 provider %q", g.ID, j, pid))
					continue
				}
				if _, dup := seenMembers[pid]; dup {
					errs = append(errs, fmt.Errorf("group %q 中重复引用了 provider %q", g.ID, pid))
					continue
				}
				seenMembers[pid] = struct{}{}

				effEnabled := phys.IsEnabled() && BoolVal(m.Enabled, true)
				if effEnabled {
					activeMembers++
				}

				effProvider := buildMemberProviderView(phys, m, j)
				members = append(members, &ResolvedMember{
					Provider:         effProvider,
					PhysicalProvider: phys,
					Tier:             effProvider.Tier,
					Weight:           effProvider.Weight,
					OrderIndex:       j,
					Enabled:          effEnabled,
				})
			}
			if activeMembers == 0 {
				errs = append(errs, fmt.Errorf("group %q 至少需要一个启用的成员提供商", g.ID))
			}

			rg := &ResolvedGroup{
				ID:         g.ID,
				Default:    g.Default,
				Adapter:    adapter,
				ModelField: strings.TrimSpace(g.ModelField),
				Routing:    effRouting,
				Staging:    effStaging,
				Members:    members,
			}
			cfg.resolvedGroups[g.ID] = rg
			if g.Default && cfg.defaultGroup == nil {
				cfg.defaultGroup = rg
			}
		}
		if cfg.defaultGroup == nil && len(cfg.Groups) > 0 {
			cfg.defaultGroup = cfg.resolvedGroups[cfg.Groups[0].ID]
		}
	}

	// 校验 API Key 引用的分组是否存在。
	for i, k := range cfg.Auth.APIKeys {
		if k.DefaultGroup != "" {
			if _, ok := cfg.resolvedGroups[k.DefaultGroup]; !ok {
				errs = append(errs, fmt.Errorf("auth.api_keys[%d] 的 default_group %q 不存在", i, k.DefaultGroup))
			}
		}
		for _, ag := range k.AllowedGroups {
			ag = strings.TrimSpace(ag)
			if ag == "" || ag == "*" {
				continue
			}
			if _, ok := cfg.resolvedGroups[ag]; !ok {
				errs = append(errs, fmt.Errorf("auth.api_keys[%d] 的 allowed_groups 包含不存在的分组 %q", i, ag))
			}
		}
	}

	return errors.Join(errs...)
}

func validateRoutingConfig(rc RoutingConfig) error {
	switch strings.ToLower(strings.TrimSpace(rc.Strategy)) {
	case "weighted_score", "lowest_latency", "ordered":
	default:
		return fmt.Errorf("不支持的 routing.strategy: %q", rc.Strategy)
	}
	if rc.MaxProviderSwitches != nil && *rc.MaxProviderSwitches < 0 {
		return fmt.Errorf("routing.max_provider_switches 不能为负数: %d", *rc.MaxProviderSwitches)
	}
	switch strings.ToLower(strings.TrimSpace(rc.StickySession.UpgradePolicy)) {
	case "never", "immediate", "after_idle":
	default:
		return fmt.Errorf("不支持的 routing.sticky_session.upgrade_policy: %q", rc.StickySession.UpgradePolicy)
	}
	return nil
}

func mergeRoutingConfig(base RoutingConfig, ov *RoutingOverride) RoutingConfig {
	out := base
	if ov == nil {
		return out
	}
	if strings.TrimSpace(ov.Strategy) != "" {
		out.Strategy = strings.ToLower(strings.TrimSpace(ov.Strategy))
	}
	if ov.TotalAttemptBudget > 0 {
		out.TotalAttemptBudget = ov.TotalAttemptBudget
	}
	if ov.MaxProviderSwitches != nil {
		out.MaxProviderSwitches = ov.MaxProviderSwitches
	}
	if ov.AllowCrossTierFallback != nil {
		out.AllowCrossTierFallback = ov.AllowCrossTierFallback
	}
	if ov.StickySession != nil {
		if ov.StickySession.Enabled != nil {
			out.StickySession.Enabled = ov.StickySession.Enabled
		}
		if ov.StickySession.PreferSameProvider != nil {
			out.StickySession.PreferSameProvider = ov.StickySession.PreferSameProvider
		}
		if strings.TrimSpace(ov.StickySession.UpgradePolicy) != "" {
			out.StickySession.UpgradePolicy = strings.ToLower(strings.TrimSpace(ov.StickySession.UpgradePolicy))
		} else if ov.StickySession.StickyAllowUpgradeTier != nil {
			if *ov.StickySession.StickyAllowUpgradeTier {
				out.StickySession.UpgradePolicy = "immediate"
			} else {
				out.StickySession.UpgradePolicy = "never"
			}
		}
		if ov.StickySession.UpgradeIdleThreshold > 0 {
			out.StickySession.UpgradeIdleThreshold = ov.StickySession.UpgradeIdleThreshold
		}
	}
	return out
}

func mergeStagingConfig(base StagingConfig, ov *StagingOverride) StagingConfig {
	out := base
	if ov == nil {
		return out
	}
	if ov.Enabled != nil {
		out.Enabled = ov.Enabled
	}
	if ov.MaxStagingBytes > 0 {
		out.MaxStagingBytes = ov.MaxStagingBytes
	}
	if ov.FirstSemanticTimeout != nil {
		if ov.FirstSemanticTimeout.Default > 0 {
			out.FirstSemanticTimeout.Default = ov.FirstSemanticTimeout.Default
		}
		if len(ov.FirstSemanticTimeout.ByEffort) > 0 {
			merged := make(map[string]Duration, len(out.FirstSemanticTimeout.ByEffort)+len(ov.FirstSemanticTimeout.ByEffort))
			for k, v := range out.FirstSemanticTimeout.ByEffort {
				merged[k] = v
			}
			for k, v := range ov.FirstSemanticTimeout.ByEffort {
				merged[strings.ToLower(strings.TrimSpace(k))] = v
			}
			out.FirstSemanticTimeout.ByEffort = merged
		}
	}
	return out
}

func buildMemberProviderView(phys *ProviderConfig, m GroupMemberConfig, orderIdx int) *ProviderConfig {
	cp := *phys
	cp.orderIndex = orderIdx
	if m.Tier > 0 {
		cp.Tier = m.Tier
	}
	if m.Weight > 0 {
		cp.Weight = m.Weight
	}
	if len(m.Models) > 0 {
		cp.Models = append([]string(nil), m.Models...)
		cp.modelSet, cp.wildcard = buildStringSet(cp.Models)
	}
	if len(m.ModelMapping) > 0 {
		merged := make(map[string]string, len(phys.ModelMapping)+len(m.ModelMapping))
		for k, v := range phys.ModelMapping {
			merged[k] = v
		}
		for k, v := range m.ModelMapping {
			merged[k] = v
		}
		cp.ModelMapping = merged
	}
	if len(m.PathMapping) > 0 {
		merged := make(map[string]string, len(phys.PathMapping)+len(m.PathMapping))
		for k, v := range phys.PathMapping {
			merged[k] = v
		}
		for k, v := range m.PathMapping {
			merged[k] = v
		}
		cp.PathMapping = merged
	}
	if len(m.Headers) > 0 {
		merged := make(map[string]string, len(phys.Headers)+len(m.Headers))
		for k, v := range phys.Headers {
			merged[k] = v
		}
		for k, v := range m.Headers {
			merged[k] = v
		}
		cp.Headers = merged
	}
	if m.Enabled != nil {
		e := phys.IsEnabled() && *m.Enabled
		cp.Enabled = &e
	}
	return &cp
}

// Manager 持有当前生效配置快照并支持原子热重载与回调通知。
type Manager struct {
	path      string
	current   atomic.Pointer[Config]
	mu        sync.Mutex
	listeners []func(*Config)
}

// NewManager 从指定文件路径初始化配置管理器。
func NewManager(path string) (*Manager, error) {
	cfg, err := LoadFile(path)
	if err != nil {
		return nil, err
	}
	m := &Manager{path: path}
	m.current.Store(cfg)
	return m, nil
}

// NewStaticManager 使用已有内存配置构造配置管理器（便于测试）。
func NewStaticManager(cfg *Config) *Manager {
	m := &Manager{}
	m.current.Store(cfg)
	return m
}

// Get 返回当前生效的只读配置快照。
func (m *Manager) Get() *Config {
	return m.current.Load()
}

// OnReload 注册热重载成功后的回调函数。
func (m *Manager) OnReload(fn func(*Config)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.listeners = append(m.listeners, fn)
}

// Reload 从磁盘重新加载并强校验配置，校验通过后原子切换并通知监听方。
func (m *Manager) Reload() (*Config, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.path == "" {
		return nil, errors.New("当前配置管理器未绑定文件路径，无法执行热重载")
	}
	next, err := LoadFile(m.path)
	if err != nil {
		return nil, err
	}
	m.current.Store(next)
	for _, fn := range m.listeners {
		fn(next)
	}
	return next, nil
}
