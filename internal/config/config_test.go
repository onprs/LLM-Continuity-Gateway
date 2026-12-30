package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseAndEnvExpansion(t *testing.T) {
	t.Setenv("TEST_GW_KEY", "secret-gw-key")
	t.Setenv("TEST_UPSTREAM_KEY", "secret-up-key")

	yamlData := `
server:
  listen: ":18090"
auth:
  api_keys:
    - "${TEST_GW_KEY}"
  admin_api_key: "${TEST_ADMIN_KEY:-fallback-admin}"
providers:
  - id: "p1"
    base_url: "https://example.com/"
    api_key: "${TEST_UPSTREAM_KEY}"
    models: ["m1", "m2"]
    model_mapping:
      "m1": "upstream-m1"
    path_mapping:
      "/v1/audio/": "/api/v2/audio"
`
	cfg, err := Parse([]byte(yamlData))
	if err != nil {
		t.Fatalf("解析合法配置失败: %v", err)
	}
	if cfg.Server.Listen != ":18090" {
		t.Fatalf("listen 期望 :18090, 实际 %s", cfg.Server.Listen)
	}
	if len(cfg.Auth.APIKeys) != 1 || cfg.Auth.APIKeys[0].Key != "secret-gw-key" {
		t.Fatalf("环境变量未正确展开: %#v", cfg.Auth.APIKeys)
	}
	if cfg.Auth.AdminAPIKey != "fallback-admin" {
		t.Fatalf("默认值语法未正确展开: %q", cfg.Auth.AdminAPIKey)
	}
	if cfg.Providers[0].BaseURL != "https://example.com" {
		t.Fatalf("base_url 尾斜杠未规范化: %q", cfg.Providers[0].BaseURL)
	}
	if cfg.FirstSemanticTimeoutFor(&cfg.Providers[0], "xhigh") != 50*time.Second {
		t.Fatalf("xhigh 首包默认超时不符合预期")
	}
	if cfg.Routing.StickySession.UpgradePolicy != "after_idle" || cfg.Routing.StickySession.UpgradeIdleThreshold.Std() != 5*time.Minute {
		t.Fatalf("v2 粘性回切默认策略应为 after_idle(5m), 实际 %+v", cfg.Routing.StickySession)
	}
	if !BoolVal(cfg.Continuity.TurnLimit.AllowCrossTier, false) ||
		!BoolVal(cfg.Continuity.ImageAdaptation.PreferSameTierCompress, false) ||
		!BoolVal(cfg.Continuity.ImageAdaptation.PreferStickyCompressOverSwitch, false) {
		t.Fatalf("v2 连续性默认参数不符合预期: %+v", cfg.Continuity)
	}
	if cfg.Providers[0].MapModel("m1") != "upstream-m1" || cfg.Providers[0].MapModel("m2") != "m2" {
		t.Fatalf("MapModel 结果不符合预期")
	}
	if got := cfg.Providers[0].ResolvePath("/v1/audio/speech"); got != "/api/v2/audio/speech" {
		t.Fatalf("ResolvePath 前缀映射补斜杠错误: 实际 %q", got)
	}
}

func TestValidationErrors(t *testing.T) {
	badYAML := `
auth:
  api_keys: []
state:
  backend: "redis"
routing:
  strategy: "invalid_mode"
  sticky_session:
    upgrade_policy: "bad_policy"
providers: []
`
	if _, err := Parse([]byte(badYAML)); err == nil {
		t.Fatal("非法配置应返回校验错误")
	}
}

func TestZeroMaxSwitchesAndErrorRuleTripImmediately(t *testing.T) {
	yamlData := `
auth:
  api_keys: ["k1"]
routing:
  max_provider_switches: 0
  sticky_session:
    upgrade_policy: "immediate"
error_rules:
  - name: "fast-trip"
    priority: 10
    status_codes: [503]
    body_patterns: ["SERVICE_PAUSED"]
    action: "RETRY_SWITCH_PROVIDER_HARD"
    trip_immediately: true
  - name: "turn-switch"
    priority: 20
    status_codes: [400]
    body_patterns: ["CUSTOM_TURN_LIMIT"]
    action: "RETRY_SWITCH_TURN_LIMIT"
providers:
  - id: "p1"
    base_url: "https://a.example.com"
    models: ["m1"]
`
	cfg, err := Parse([]byte(yamlData))
	if err != nil {
		t.Fatalf("解析配置失败: %v", err)
	}
	if IntVal(cfg.Routing.MaxProviderSwitches, 4) != 0 {
		t.Fatalf("显式配置 max_provider_switches: 0 应被保留, 实际 %d", IntVal(cfg.Routing.MaxProviderSwitches, 4))
	}
	if !cfg.ErrorRules[0].TripImmediately {
		t.Fatal("trip_immediately 应解析为 true")
	}
}

func TestManagerReloadKeepsOldConfigOnInvalidFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	validV1 := `
auth:
  api_keys: ["k1"]
providers:
  - id: "p1"
    base_url: "https://a.example.com"
    models: ["m1"]
`
	if err := os.WriteFile(path, []byte(validV1), 0o600); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(path)
	if err != nil {
		t.Fatalf("初始化 Manager 失败: %v", err)
	}

	reloaded := false
	mgr.OnReload(func(c *Config) {
		reloaded = true
	})

	if err := os.WriteFile(path, []byte("providers: []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Reload(); err == nil {
		t.Fatal("非法配置热重载应当失败")
	}
	if reloaded {
		t.Fatal("热重载失败时不应触发 OnReload 回调")
	}
	if len(mgr.Get().Providers) != 1 || mgr.Get().Providers[0].ID != "p1" {
		t.Fatal("失败后旧配置快照被破坏")
	}

	validV2 := `
auth:
  api_keys: ["k2"]
providers:
  - id: "p1"
    base_url: "https://a.example.com"
    models: ["m1"]
  - id: "p2"
    base_url: "https://b.example.com"
    models: ["m1", "m2"]
`
	if err := os.WriteFile(path, []byte(validV2), 0o600); err != nil {
		t.Fatal(err)
	}
	next, err := mgr.Reload()
	if err != nil {
		t.Fatalf("合法配置热重载失败: %v", err)
	}
	if !reloaded || len(next.Providers) != 2 {
		t.Fatalf("热重载结果不符合预期: reloaded=%v providers=%d", reloaded, len(next.Providers))
	}
}

func TestManyToManyGroupsAndScopedAPIKeys(t *testing.T) {
	yamlData := `
auth:
  api_keys:
    - "global-key"
    - key: "tts-only-key"
      default_group: "tts"
      allowed_groups: ["tts"]
providers:
  - id: "p-shared"
    base_url: "https://shared.example.com"
    models: ["m1", "tts-1"]
    path_mapping:
      "/v1/audio/speech": "/v2/tts"
  - id: "p-backup"
    base_url: "https://backup.example.com"
    models: ["m1", "tts-1"]
groups:
  - id: "llm-main"
    default: true
    routing:
      strategy: "ordered"
      sticky_session:
        upgrade_policy: "never"
    members:
      - provider: "p-shared"
        tier: 1
        weight: 100
      - provider: "p-backup"
        tier: 2
  - id: "tts"
    adapter: "generic_http"
    members:
      - provider: "p-backup"
        tier: 1
      - provider: "p-shared"
        tier: 2
        path_mapping:
          "/v1/audio/speech": "/custom/tts"
`
	cfg, err := Parse([]byte(yamlData))
	if err != nil {
		t.Fatalf("解析多对多分组配置失败: %v", err)
	}
	if cfg.DefaultGroup() == nil || cfg.DefaultGroup().ID != "llm-main" {
		t.Fatalf("默认分组应为 llm-main, 实际 %+v", cfg.DefaultGroup())
	}
	if cfg.DefaultGroup().Routing.StickySession.UpgradePolicy != "never" {
		t.Fatalf("分组粘性覆写未生效: %+v", cfg.DefaultGroup().Routing.StickySession)
	}
	ttsGroup, ok := cfg.ResolveGroup("tts")
	if !ok || len(ttsGroup.Members) != 2 {
		t.Fatalf("tts 分组解析失败: %+v", ttsGroup)
	}
	if ttsGroup.Members[1].Provider.Tier != 2 || ttsGroup.Members[1].Provider.ResolvePath("/v1/audio/speech") != "/custom/tts" {
		t.Fatalf("组成员覆写未生效: %+v", ttsGroup.Members[1].Provider)
	}
	if cfg.Auth.APIKeys[1].AllowsGroup("llm-main") || !cfg.Auth.APIKeys[1].AllowsGroup("tts") {
		t.Fatalf("API Key 分组权限控制未生效: %+v", cfg.Auth.APIKeys[1])
	}
}

func TestConfigExampleYAMLIsAlwaysValid(t *testing.T) {
	t.Setenv("GATEWAY_API_KEY", "example-gw-key")
	t.Setenv("GATEWAY_ADMIN_KEY", "example-admin-key")
	t.Setenv("PROVIDER_A_KEY", "example-pa")
	t.Setenv("PROVIDER_B_KEY", "example-pb")
	t.Setenv("PROVIDER_FALLBACK_KEY", "example-pf")

	examplePath := filepath.Join("..", "..", "configs", "config.example.yaml")
	cfg, err := LoadFile(examplePath)
	if err != nil {
		t.Fatalf("configs/config.example.yaml 校验失败: %v", err)
	}
	if cfg.DefaultGroup() == nil || cfg.DefaultGroup().ID != "balanced" {
		t.Fatalf("示例配置默认分组应为 balanced, 实际 %+v", cfg.DefaultGroup())
	}
}
