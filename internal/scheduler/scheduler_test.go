package scheduler

import (
	"testing"
	"time"

	"llm-continuity-gateway/internal/config"
)

func testSchedulerConfig(t *testing.T, strategy string) *config.Config {
	t.Helper()
	raw := `
auth:
  allow_unauthenticated: true
routing:
  strategy: "` + strategy + `"
circuit_breaker:
  window_size: 3m
  bucket_size: 30s
  consecutive_failures: 2
  min_samples: 5
  error_rate_threshold: 0.5
  base_cooldown: 60s
  max_cooldown: 300s
providers:
  - id: "p-a"
    tier: 1
    weight: 100
    base_url: "https://a.example.com"
    models: ["m1", "m2"]
  - id: "p-b"
    tier: 1
    weight: 100
    base_url: "https://b.example.com"
    models: ["m1", "m2"]
  - id: "p-tier2"
    tier: 2
    weight: 100
    base_url: "https://c.example.com"
    models: ["m1"]
`
	cfg, err := config.Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestBreakerOpenHalfOpenExponentialBackoffAndModelIsolation(t *testing.T) {
	cfg := testSchedulerConfig(t, "ordered")
	s := New(cfg)

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s.SetNowFunc(func() time.Time { return now })

	// 连续两次失败触发 p-a / m1 熔断（不波及 p-a / m2）。
	for i := 0; i < 2; i++ {
		lease, _ := s.SelectCandidate(SelectRequest{Model: "m1"})
		if lease == nil || lease.Provider.ID != "p-a" {
			t.Fatalf("第 %d 次应选中 p-a, 实际 %+v", i+1, lease)
		}
		lease.RecordHardFailure(false)
	}

	// 冷却期内，m1 必须跳过 p-a 落到 p-b，但 m2 仍能正常命中 p-a。
	lM1, _ := s.SelectCandidate(SelectRequest{Model: "m1"})
	if lM1 == nil || lM1.Provider.ID != "p-b" {
		t.Fatalf("p-a/m1 熔断后应切到 p-b, 实际 %+v", lM1)
	}
	lM1.RecordSuccess(120)

	lM2, _ := s.SelectCandidate(SelectRequest{Model: "m2"})
	if lM2 == nil || lM2.Provider.ID != "p-a" {
		t.Fatalf("熔断应按模型隔离，p-a/m2 应保持 Closed, 实际 %+v", lM2)
	}
	lM2.RecordSuccess(100)

	// 前进 59s 仍在冷却期。
	now = now.Add(59 * time.Second)
	lStillOpen, _ := s.SelectCandidate(SelectRequest{Model: "m1"})
	if lStillOpen.Provider.ID != "p-b" {
		t.Fatalf("59s 时 p-a/m1 仍应在冷却期")
	}
	lStillOpen.RecordSuccess(100)

	// 前进至 60s 到期：仅允许 1 个 Half-Open 探针落到 p-a，并发第 2 个请求必须落到 p-b。
	now = now.Add(1 * time.Second)
	probe1, _ := s.SelectCandidate(SelectRequest{Model: "m1"})
	if probe1 == nil || probe1.Provider.ID != "p-a" || !probe1.IsProbe {
		t.Fatalf("冷却到期后首个请求应成为 p-a 探针: %+v", probe1)
	}
	concurrentReq, _ := s.SelectCandidate(SelectRequest{Model: "m1"})
	if concurrentReq == nil || concurrentReq.Provider.ID != "p-b" {
		t.Fatalf("探针在途时第 2 个并发请求不应击中 p-a, 实际 %+v", concurrentReq)
	}
	concurrentReq.RecordSuccess(100)

	// 探针客户端取消时，必须回退 Open 保留冷却到期状态，下一请求立即可以再次探测。
	probe1.ReleaseCanceled()
	probeRetry, _ := s.SelectCandidate(SelectRequest{Model: "m1"})
	if probeRetry == nil || probeRetry.Provider.ID != "p-a" || !probeRetry.IsProbe {
		t.Fatalf("取消探针后应允许立即重探 p-a: %+v", probeRetry)
	}

	// 探针失败：退避阶梯 +1 -> 冷却时间翻倍到 120s。
	probeRetry.RecordHardFailure(true)
	now = now.Add(119 * time.Second)
	lBackoff, _ := s.SelectCandidate(SelectRequest{Model: "m1"})
	if lBackoff.Provider.ID != "p-b" {
		t.Fatalf("退避 120s 期间 p-a 应保持 Open")
	}
	lBackoff.RecordSuccess(100)

	// 120s 到期后探针成功 -> 恢复 Closed 并重置退避阶梯与窗口基线。
	now = now.Add(1 * time.Second)
	probeRecover, _ := s.SelectCandidate(SelectRequest{Model: "m1"})
	if probeRecover == nil || probeRecover.Provider.ID != "p-a" || !probeRecover.IsProbe {
		t.Fatalf("120s 到期后应放行探针: %+v", probeRecover)
	}
	probeRecover.RecordSuccess(80)

	// 恢复后连续普通请求均应稳定命中 p-a 且不再是探针。
	lNormal, _ := s.SelectCandidate(SelectRequest{Model: "m1"})
	if lNormal == nil || lNormal.Provider.ID != "p-a" || lNormal.IsProbe {
		t.Fatalf("恢复后应稳定处于 Closed 状态: %+v", lNormal)
	}
	lNormal.RecordSuccess(80)
}

func TestStickySessionIdleUpgradeAndTierFallback(t *testing.T) {
	cfg := testSchedulerConfig(t, "ordered")
	s := New(cfg)
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	s.SetNowFunc(func() time.Time { return now })

	// 同梯队粘性命中 p-b（即使 ordered 下 p-a 排在前面）。
	l, _ := s.SelectCandidate(SelectRequest{
		Model:                 "m1",
		SessionLastProviderID: "p-b",
		SessionUpdatedAt:      now,
	})
	if l == nil || l.Provider.ID != "p-b" || !l.StickyHit {
		t.Fatalf("应当粘性命中 p-b, 实际 %+v", l)
	}
	l.RecordSuccess(100)

	// Tier 1 全部排除时自动跨梯队降级至 Tier 2。
	l2, _ := s.SelectCandidate(SelectRequest{
		Model:    "m1",
		Excluded: map[string]bool{"p-a": true, "p-b": true},
	})
	if l2 == nil || l2.Provider.ID != "p-tier2" {
		t.Fatalf("Tier 1 耗尽后应降级到 p-tier2, 实际 %+v", l2)
	}
	l2.RecordSuccess(100)

	// 会话已掉入 Tier 2 (p-tier2)，现 Tier 1 可用：
	// 1. 2 分钟内（< 5m 热缓存期）应保持粘在 p-tier2；
	lHot, _ := s.SelectCandidate(SelectRequest{
		Model:                 "m1",
		SessionLastProviderID: "p-tier2",
		SessionUpdatedAt:      now.Add(-2 * time.Minute),
	})
	if lHot == nil || lHot.Provider.ID != "p-tier2" || !lHot.StickyHit {
		t.Fatalf("热缓存窗口内应继续粘在 p-tier2, 实际 %+v", lHot)
	}
	lHot.RecordSuccess(100)

	// 2. 空闲 6 分钟后（>= 5m）应自动放弃兜底粘性，回切 Tier 1 (p-a)。
	lIdle, _ := s.SelectCandidate(SelectRequest{
		Model:                 "m1",
		SessionLastProviderID: "p-tier2",
		SessionUpdatedAt:      now.Add(-6 * time.Minute),
	})
	if lIdle == nil || lIdle.Provider.ID != "p-a" || lIdle.StickyHit {
		t.Fatalf("空闲超阈值后应自动回切 Tier 1 p-a, 实际 %+v", lIdle)
	}
	lIdle.RecordSuccess(100)
}

func TestSameTierImageCompressionAndTurnLimitReason(t *testing.T) {
	raw := `
auth:
  allow_unauthenticated: true
routing:
  strategy: "ordered"
providers:
  - id: "p-tier1"
    tier: 1
    base_url: "https://a.example.com"
    models: ["m1"]
    capabilities:
      max_turns: 100
      max_image_bytes: 1048576
  - id: "p-tier2"
    tier: 2
    base_url: "https://b.example.com"
    models: ["m1"]
    capabilities:
      max_turns: 100
      max_image_bytes: 0
`
	cfg, err := config.Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	s := New(cfg)

	// 1.1 MB 图片请求：prefer_same_tier_compress 默认 true，应留在 Tier 1 并标记 NeedsImageCompress，不跨 Tier 选 p-tier2。
	lImg, reason := s.SelectCandidate(SelectRequest{
		Model:         "m1",
		MaxImageBytes: 1150 * 1024,
	})
	if lImg == nil || reason != ReasonNone || lImg.Provider.ID != "p-tier1" || !lImg.NeedsImageCompress {
		t.Fatalf("应留在 Tier 1 压图消化, 实际 lease=%+v reason=%q", lImg, reason)
	}
	lImg.RecordSuccess(90)

	// 全池均受 100 轮限制时，105 轮请求应返回 nil 与 ReasonAllTurnLimited。
	lTurn, reason := s.SelectCandidate(SelectRequest{
		Model:     "m1",
		TurnCount: 105,
	})
	if lTurn != nil || reason != ReasonAllTurnLimited {
		t.Fatalf("全池限轮时应返回 ReasonAllTurnLimited, 实际 lease=%+v reason=%q", lTurn, reason)
	}
}

func TestEffectiveUpstreamModelBreakerSharingTripImmediatelyAndColdStartScore(t *testing.T) {
	raw := `
auth:
  allow_unauthenticated: true
routing:
  strategy: "weighted_score"
circuit_breaker:
  consecutive_failures: 3
  base_cooldown: 60s
  max_cooldown: 300s
  ttft_baseline_ms: 8000
providers:
  - id: "p-a"
    tier: 1
    weight: 100
    base_url: "https://a.example.com"
    models: ["alias-x", "upstream-x"]
    model_mapping:
      "alias-x": "upstream-x"
  - id: "p-b"
    tier: 1
    weight: 100
    base_url: "https://b.example.com"
    models: ["alias-x", "upstream-x"]
`
	cfg, err := config.Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	s := New(cfg)
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	s.SetNowFunc(func() time.Time { return now })

	// 1. 验证冷启动节点（ewmaTTFT=0）与已有 4000ms (= baseline*0.5) 样本节点权重完全对等（50/50 分界点在 r=0.5）。
	lWarm, _ := s.SelectCandidate(SelectRequest{Model: "upstream-x", Excluded: map[string]bool{"p-b": true}})
	lWarm.RecordSuccess(4000) // p-a ewmaTTFT = 4000ms = baseline * 0.5；p-b 仍为 0（无样本冷启动）

	s.randFloat64 = func() float64 { return 0.49 }
	lPick1, _ := s.SelectCandidate(SelectRequest{Model: "upstream-x"})
	if lPick1.Provider.ID != "p-a" {
		t.Fatalf("冷启动 p-b 不应得分虚高抢占 0.49 分位, 实际选中 %s", lPick1.Provider.ID)
	}
	lPick1.RecordNeutral()

	s.randFloat64 = func() float64 { return 0.51 }
	lPick2, _ := s.SelectCandidate(SelectRequest{Model: "upstream-x"})
	if lPick2.Provider.ID != "p-b" {
		t.Fatalf("0.51 分位应选中对等权重的 p-b, 实际选中 %s", lPick2.Provider.ID)
	}
	lPick2.RecordNeutral()

	// 2. 通过别名 alias-x 触发 1 次 TripImmediately + RetryAfter=90s：
	// 尽管 consecutive_failures=3，仍必须 1 次直入 Open 且冷却 90s，且原生 upstream-x 立刻感知共享熔断。
	s.randFloat64 = func() float64 { return 0.01 }
	lAlias, _ := s.SelectCandidate(SelectRequest{Model: "alias-x"})
	if lAlias == nil || lAlias.Provider.ID != "p-a" || lAlias.Model != "upstream-x" {
		t.Fatalf("alias-x 应映射到物理模型 upstream-x, 实际 %+v", lAlias)
	}
	lAlias.RecordHardFailureWithOptions(HardFailureOptions{
		TripImmediately: true,
		RetryAfter:      90 * time.Second,
	})

	// 请求原生 upstream-x 必须立即跳过 p-a 落到 p-b。
	lNative, _ := s.SelectCandidate(SelectRequest{Model: "upstream-x"})
	if lNative == nil || lNative.Provider.ID != "p-b" {
		t.Fatalf("原生 upstream-x 应共享物理熔断器跳过 p-a, 实际 %+v", lNative)
	}
	lNative.RecordSuccess(100)

	// 前进 70s（超过默认 base_cooldown 60s，但小于 Retry-After 90s）仍保持 Open。
	now = now.Add(70 * time.Second)
	l70, _ := s.SelectCandidate(SelectRequest{Model: "upstream-x"})
	if l70.Provider.ID != "p-b" {
		t.Fatalf("Retry-After 90s 未到期前 p-a 仍应处于 Open, 实际选中 %s", l70.Provider.ID)
	}
	l70.RecordSuccess(100)

	// 前进至 91s 到期：放行 Half-Open 探针恢复 p-a。
	now = now.Add(21 * time.Second)
	l91, _ := s.SelectCandidate(SelectRequest{Model: "upstream-x"})
	if l91 == nil || l91.Provider.ID != "p-a" || !l91.IsProbe {
		t.Fatalf("90s 到期后应放行 p-a 探针, 实际 %+v", l91)
	}
	l91.RecordSuccess(100)
}
