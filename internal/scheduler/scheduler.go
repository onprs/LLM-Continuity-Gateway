package scheduler

import (
	"math"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"llm-continuity-gateway/internal/config"
)

// BreakerState 表示三态半开熔断器状态，数值与 Prometheus 指标约定一致。
type BreakerState int

const (
	StateClosed   BreakerState = 0
	StateOpen     BreakerState = 1
	StateHalfOpen BreakerState = 2
)

func (s BreakerState) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

// NoCandidateReason 区分无可用候选商的具体原因（如全池受轮数上限约束 vs 常规不可用）。
type NoCandidateReason string

const (
	ReasonNone           NoCandidateReason = ""
	ReasonNoAvailable    NoCandidateReason = "no_available"
	ReasonAllTurnLimited NoCandidateReason = "all_turn_limited"
)

type windowBucket struct {
	slot            int64
	totalAttempts   int64
	successCount    int64
	hardFailures    int64
	stagingFailures int64
	postCommitErrs  float64
}

type slidingWindow struct {
	bucketSize time.Duration
	buckets    []windowBucket
	resetAfter int64 // 仅统计大于此 slot 的记录，避免熔断恢复瞬间被历史数据再次拉停
}

func newSlidingWindow(windowSize, bucketSize time.Duration) *slidingWindow {
	if bucketSize <= 0 {
		bucketSize = 30 * time.Second
	}
	count := int(windowSize / bucketSize)
	if count < 1 {
		count = 1
	}
	return &slidingWindow{
		bucketSize: bucketSize,
		buckets:    make([]windowBucket, count),
	}
}

func (w *slidingWindow) slotFor(now time.Time) int64 {
	return now.UnixNano() / w.bucketSize.Nanoseconds()
}

func (w *slidingWindow) bucketFor(now time.Time) *windowBucket {
	slot := w.slotFor(now)
	idx := int(slot % int64(len(w.buckets)))
	if idx < 0 {
		idx += len(w.buckets)
	}
	b := &w.buckets[idx]
	if b.slot != slot {
		*b = windowBucket{slot: slot}
	}
	return b
}

func (w *slidingWindow) reset(now time.Time) {
	slot := w.slotFor(now)
	for i := range w.buckets {
		w.buckets[i] = windowBucket{}
	}
	w.resetAfter = slot - 1
}

type windowSummary struct {
	TotalAttempts   int64
	SuccessCount    int64
	HardFailures    int64
	StagingFailures int64
	PostCommitErrs  float64
}

func (w *slidingWindow) summarize(now time.Time) windowSummary {
	curSlot := w.slotFor(now)
	minSlot := curSlot - int64(len(w.buckets)) + 1
	if w.resetAfter >= minSlot {
		minSlot = w.resetAfter + 1
	}
	var out windowSummary
	for i := range w.buckets {
		b := &w.buckets[i]
		if b.slot == 0 || b.slot < minSlot || b.slot > curSlot {
			continue
		}
		out.TotalAttempts += b.totalAttempts
		out.SuccessCount += b.successCount
		out.HardFailures += b.hardFailures
		out.StagingFailures += b.stagingFailures
		out.PostCommitErrs += b.postCommitErrs
	}
	return out
}

func (s windowSummary) failRate(postCommitWeight float64) float64 {
	if s.TotalAttempts <= 0 {
		return 0
	}
	weightedFails := float64(s.HardFailures) + s.PostCommitErrs*postCommitWeight
	rate := weightedFails / float64(s.TotalAttempts)
	if rate > 1 {
		return 1
	}
	if rate < 0 {
		return 0
	}
	return rate
}

type providerModelKey struct {
	providerID string
	model      string // 映射后的物理上游真实模型名 effectiveUpstreamModel
}

type modelBreaker struct {
	state               BreakerState
	consecutiveFailures int
	backoffLevel        int
	openUntil           time.Time
	probeInFlight       bool
	ewmaTTFTMs          float64
	window              *slidingWindow
}

type learnedLimit struct {
	value     int64
	expiresAt time.Time
}

type providerRuntime struct {
	inflight          int
	learnedMaxTurns   learnedLimit
	learnedMaxImgByte learnedLimit
}

type selectCandidate struct {
	provider         *config.ProviderConfig
	effectiveModel   string
	rt               *providerRuntime
	breaker          *modelBreaker
	isProbe          bool
	maxTurns         int
	maxImg           int64
	turnViolation    bool
	imgViolation     bool
	softExcluded     bool
	effectiveFailPct float64
}

// SelectRequest 描述一次候选商调度所需的只读输入特征与约束。
type SelectRequest struct {
	Group                     *config.ResolvedGroup // 非空时仅在该逻辑分组的成员视图内选路，底层物理状态全局共享
	Protocol                  string
	Model                     string
	TurnCount                 int
	IgnoreTurnLimit           bool
	MaxImageBytes             int64
	SessionLastProviderID     string
	SessionUpdatedAt          time.Time
	Excluded                  map[string]bool
	SoftExcluded              map[string]bool
	LockedProviderID          string
	MaxTier                   int  // > 0 时限制候选 tier <= MaxTier
	DisallowCrossTierFallback bool // true 时禁止向更大 tier 号的兜底梯队降级，但允许满足 upgrade_policy 时向更小 tier 号回切
}

// HardFailureOptions 描述硬故障记录的附加熔断控制参数。
type HardFailureOptions struct {
	IsStagingAbort  bool
	TripImmediately bool          // 确定性不可用错误（如 SERVICE_PAUSED / NO_AVAILABLE_MODELS）1 次即刻进入 Open
	RetryAfter      time.Duration // HTTP 429 Retry-After 指定的最小冷却时长
}

// Lease 代表对一个提供商并发槽位（及可选半开探针槽）的独占租约。
// 必须调用 RecordSuccess / RecordHardFailure / RecordHardFailureWithOptions / RecordPostCommitError / RecordNeutral / ReleaseCanceled 之一释放。
type Lease struct {
	scheduler          *Scheduler
	Provider           *config.ProviderConfig
	Model              string // 映射后的物理上游模型名 effectiveUpstreamModel
	RequestedModel     string // 客户端请求的原始模型名
	IsProbe            bool
	StickyHit          bool
	NeedsImageCompress bool
	EffectiveMaxTurn   int
	EffectiveMaxImg    int64

	released bool
	mu       sync.Mutex
}

// RecordSuccess 记录本次尝试成功（已 Commit 且无流中断），归还租约并更新健康与熔断器。
func (l *Lease) RecordSuccess(ttftMs float64) {
	if l == nil {
		return
	}
	l.mu.Lock()
	if l.released {
		l.mu.Unlock()
		return
	}
	l.released = true
	l.mu.Unlock()
	l.scheduler.recordSuccess(l.Provider.ID, l.Model, l.IsProbe, ttftMs)
}

// RecordHardFailure 记录常规硬失败或流前暂存中止，归还租约并计入熔断状态机。
func (l *Lease) RecordHardFailure(isStagingAbort bool) {
	l.RecordHardFailureWithOptions(HardFailureOptions{IsStagingAbort: isStagingAbort})
}

// RecordHardFailureWithOptions 按扩展参数（含快速直熔与 Retry-After）记录硬失败并归还租约。
func (l *Lease) RecordHardFailureWithOptions(opts HardFailureOptions) {
	if l == nil {
		return
	}
	l.mu.Lock()
	if l.released {
		l.mu.Unlock()
		return
	}
	l.released = true
	l.mu.Unlock()
	l.scheduler.recordHardFailure(l.Provider.ID, l.Model, l.IsProbe, opts)
}

// RecordPostCommitError 记录 Commit 后流中断，按配置权重微调健康度而不直接累加连续硬失败。
func (l *Lease) RecordPostCommitError(ttftMs float64) {
	if l == nil {
		return
	}
	l.mu.Lock()
	if l.released {
		l.mu.Unlock()
		return
	}
	l.released = true
	l.mu.Unlock()
	l.scheduler.recordPostCommitError(l.Provider.ID, l.Model, l.IsProbe, ttftMs)
}

// RecordNeutral 仅归还租约，不增减熔断失败计数（用于客户端真实错误、密文/图片/轮数路由或原地自愈重试）。
func (l *Lease) RecordNeutral() {
	if l == nil {
		return
	}
	l.mu.Lock()
	if l.released {
		l.mu.Unlock()
		return
	}
	l.released = true
	l.mu.Unlock()
	l.scheduler.releaseNeutral(l.Provider.ID, l.Model, l.IsProbe)
}

// ReleaseCanceled 在下游客户端主动取消时归还租约，绝不惩罚提供商健康度与熔断状态。
func (l *Lease) ReleaseCanceled() {
	l.RecordNeutral()
}

// ModelStatus 描述单个物理 (provider, upstream_model) 的观测状态快照。
type ModelStatus struct {
	ProviderID          string     `json:"provider_id"`
	Model               string     `json:"model"`
	Tier                int        `json:"tier"`
	Weight              float64    `json:"weight"`
	Enabled             bool       `json:"enabled"`
	BreakerState        string     `json:"breaker_state"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
	BackoffLevel        int        `json:"backoff_level"`
	OpenUntil           *time.Time `json:"open_until,omitempty"`
	TotalAttempts       int64      `json:"total_attempts"`
	SuccessRate         float64    `json:"success_rate"`
	StagingFailureRate  float64    `json:"staging_failure_rate"`
	HardFailures        int64      `json:"hard_failures"`
	StagingFailures     int64      `json:"staging_failures"`
	EWMATTFTMs          float64    `json:"ewma_ttft_ms"`
	Inflight            int        `json:"inflight"`
	MaxConcurrency      int        `json:"max_concurrency"`
	EffectiveMaxTurns   int        `json:"effective_max_turns"`
	EffectiveMaxImgByte int64      `json:"effective_max_image_bytes"`
	LearnedMaxTurns     int        `json:"learned_max_turns,omitempty"`
	LearnedMaxImgByte   int64      `json:"learned_max_image_bytes,omitempty"`
}

// Scheduler 是协议无关的滑动窗口健康度、三态熔断器与逐梯队能力粘性加权路由调度内核。
type Scheduler struct {
	mu              sync.Mutex
	cfg             *config.Config
	providersByID   map[string]*config.ProviderConfig
	runtimes        map[string]*providerRuntime
	breakers        map[providerModelKey]*modelBreaker
	nowFunc         func() time.Time
	randFloat64     func() float64
	onBreakerChange func(providerID, model string, state BreakerState)
}

// New 创建调度器实例。
func New(cfg *config.Config) *Scheduler {
	s := &Scheduler{
		providersByID: make(map[string]*config.ProviderConfig),
		runtimes:      make(map[string]*providerRuntime),
		breakers:      make(map[providerModelKey]*modelBreaker),
		nowFunc:       time.Now,
		randFloat64:   rand.Float64,
	}
	s.UpdateConfig(cfg)
	return s
}

// SetNowFunc 设置时钟函数（主要用于确定性单元测试）。
func (s *Scheduler) SetNowFunc(fn func() time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if fn != nil {
		s.nowFunc = fn
	}
}

// Now 返回调度器当前参考时间。
func (s *Scheduler) Now() time.Time {
	s.mu.Lock()
	fn := s.nowFunc
	s.mu.Unlock()
	return fn()
}

// SetBreakerChangeHook 设置熔断状态变更监听回调（供 Prometheus 指标实时同步）。
func (s *Scheduler) SetBreakerChangeHook(fn func(providerID, model string, state BreakerState)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onBreakerChange = fn
}

// UpdateConfig 在配置热重载时更新提供商列表与熔断参数，同时保留既有健康状态与运行中并发计数。
func (s *Scheduler) UpdateConfig(cfg *config.Config) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cfg = cfg
	s.providersByID = make(map[string]*config.ProviderConfig, len(cfg.Providers))
	for i := range cfg.Providers {
		p := &cfg.Providers[i]
		s.providersByID[p.ID] = p
		if _, ok := s.runtimes[p.ID]; !ok {
			s.runtimes[p.ID] = &providerRuntime{}
		}
	}
	winSize := cfg.CircuitBreaker.WindowSize.Std()
	bucketSize := cfg.CircuitBreaker.BucketSize.Std()
	if bucketSize <= 0 {
		bucketSize = 30 * time.Second
	}
	expectedCount := max(1, int(winSize/bucketSize))
	for _, b := range s.breakers {
		if b.window == nil || b.window.bucketSize != bucketSize || len(b.window.buckets) != expectedCount {
			b.window = newSlidingWindow(winSize, bucketSize)
		}
	}
}

func (s *Scheduler) getOrCreateBreakerLocked(providerID, effectiveModel string) *modelBreaker {
	key := providerModelKey{providerID: providerID, model: effectiveModel}
	if b, ok := s.breakers[key]; ok {
		return b
	}
	b := &modelBreaker{
		state:  StateClosed,
		window: newSlidingWindow(s.cfg.CircuitBreaker.WindowSize.Std(), s.cfg.CircuitBreaker.BucketSize.Std()),
	}
	s.breakers[key] = b
	if s.onBreakerChange != nil {
		s.onBreakerChange(providerID, effectiveModel, StateClosed)
	}
	return b
}

func (s *Scheduler) getRuntimeLocked(providerID string) *providerRuntime {
	rt, ok := s.runtimes[providerID]
	if !ok {
		rt = &providerRuntime{}
		s.runtimes[providerID] = rt
	}
	return rt
}

func (s *Scheduler) effectiveCapabilitiesLocked(p *config.ProviderConfig, rt *providerRuntime, now time.Time) (maxTurns int, maxImg int64) {
	maxTurns = p.Capabilities.MaxTurns
	if rt.learnedMaxTurns.value > 0 && rt.learnedMaxTurns.expiresAt.After(now) {
		learned := int(rt.learnedMaxTurns.value)
		if maxTurns == 0 || learned < maxTurns {
			maxTurns = learned
		}
	}
	maxImg = p.Capabilities.MaxImageBytes
	if rt.learnedMaxImgByte.value > 0 && rt.learnedMaxImgByte.expiresAt.After(now) {
		learned := rt.learnedMaxImgByte.value
		if maxImg == 0 || learned < maxImg {
			maxImg = learned
		}
	}
	return maxTurns, maxImg
}

// RecordLearnedTurnLimit 为指定提供商写入运行时动态学习到的轮数上限。
func (s *Scheduler) RecordLearnedTurnLimit(providerID string, limit int) {
	if providerID == "" || limit <= 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rt := s.getRuntimeLocked(providerID)
	ttl := s.cfg.Continuity.TurnLimit.LearnedLimitTTL.Std()
	if ttl <= 0 {
		ttl = 6 * time.Hour
	}
	now := s.nowFunc()
	if rt.learnedMaxTurns.value == 0 || !rt.learnedMaxTurns.expiresAt.After(now) || int64(limit) < rt.learnedMaxTurns.value {
		rt.learnedMaxTurns = learnedLimit{
			value:     int64(limit),
			expiresAt: now.Add(ttl),
		}
	} else {
		rt.learnedMaxTurns.expiresAt = now.Add(ttl)
	}
}

// RecordLearnedImageLimit 为指定提供商写入运行时动态学习到的单图字节上限。
func (s *Scheduler) RecordLearnedImageLimit(providerID string, limitBytes int64) {
	if providerID == "" || limitBytes <= 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rt := s.getRuntimeLocked(providerID)
	ttl := s.cfg.Continuity.TurnLimit.LearnedLimitTTL.Std()
	if ttl <= 0 {
		ttl = 6 * time.Hour
	}
	now := s.nowFunc()
	if rt.learnedMaxImgByte.value == 0 || !rt.learnedMaxImgByte.expiresAt.After(now) || limitBytes < rt.learnedMaxImgByte.value {
		rt.learnedMaxImgByte = learnedLimit{
			value:     limitBytes,
			expiresAt: now.Add(ttl),
		}
	} else {
		rt.learnedMaxImgByte.expiresAt = now.Add(ttl)
	}
}

// ResetProvider 手动重置指定提供商下全部模型的熔断器与动态学习到的能力上限。
func (s *Scheduler) ResetProvider(providerID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.providersByID[providerID]; !exists {
		return false
	}
	now := s.nowFunc()
	if rt, ok := s.runtimes[providerID]; ok {
		rt.learnedMaxTurns = learnedLimit{}
		rt.learnedMaxImgByte = learnedLimit{}
	}
	for key, b := range s.breakers {
		if key.providerID != providerID {
			continue
		}
		prev := b.state
		b.state = StateClosed
		b.consecutiveFailures = 0
		b.backoffLevel = 0
		b.openUntil = time.Time{}
		b.probeInFlight = false
		b.window.reset(now)
		if prev != StateClosed && s.onBreakerChange != nil {
			s.onBreakerChange(key.providerID, key.model, StateClosed)
		}
	}
	return true
}

// SelectCandidate 严格执行 5 步选路：硬可用性过滤 -> 轮数能力硬过滤 -> 会话粘性与空闲回切 -> 同梯队图片能力消化 -> 同梯队策略评分。
func (s *Scheduler) SelectCandidate(req SelectRequest) (*Lease, NoCandidateReason) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFunc()

	routingCfg := s.cfg.Routing
	var memberProviders []*config.ProviderConfig
	if req.Group != nil {
		routingCfg = req.Group.Routing
		memberProviders = make([]*config.ProviderConfig, 0, len(req.Group.Members))
		for _, m := range req.Group.Members {
			if m != nil && m.Enabled && m.Provider != nil {
				memberProviders = append(memberProviders, m.Provider)
			}
		}
	} else {
		memberProviders = make([]*config.ProviderConfig, 0, len(s.cfg.Providers))
		for i := range s.cfg.Providers {
			memberProviders = append(memberProviders, &s.cfg.Providers[i])
		}
	}

	turnLimitEnabled := !req.IgnoreTurnLimit && config.BoolVal(s.cfg.Continuity.TurnLimit.Enabled, true) && req.TurnCount > 0
	turnAllowCrossTier := config.BoolVal(s.cfg.Continuity.TurnLimit.AllowCrossTier, true)
	imgCfg := s.cfg.Continuity.ImageAdaptation
	imgAdaptEnabled := config.BoolVal(imgCfg.Enabled, true)
	preferSameTierCompress := config.BoolVal(imgCfg.PreferSameTierCompress, true)
	preferStickyCompress := config.BoolVal(imgCfg.PreferStickyCompressOverSwitch, true)

	// 若明确锁定原地重试提供商（例如密文剥离或同商压图原地重发 1 次），直接尝试获取该商物理租约。
	if req.LockedProviderID != "" {
		var p *config.ProviderConfig
		for _, cand := range memberProviders {
			if cand.ID == req.LockedProviderID {
				p = cand
				break
			}
		}
		if p == nil || !p.IsEnabled() || !p.SupportsProtocol(req.Protocol) || !p.SupportsModel(req.Model) {
			return nil, ReasonNoAvailable
		}
		rt := s.getRuntimeLocked(p.ID)
		if rt.inflight >= p.MaxConcurrency {
			return nil, ReasonNoAvailable
		}
		effectiveModel := p.MapModel(req.Model)
		b := s.getOrCreateBreakerLocked(p.ID, effectiveModel)
		can, isProbe := s.canAcquireBreakerLocked(b, now)
		if !can {
			return nil, ReasonNoAvailable
		}
		maxTurns, maxImg := s.effectiveCapabilitiesLocked(p, rt, now)
		if turnLimitEnabled && maxTurns > 0 && req.TurnCount >= maxTurns {
			return nil, ReasonAllTurnLimited
		}
		needsCompress := imgAdaptEnabled && maxImg > 0 && req.MaxImageBytes > maxImg
		return s.grantLeaseLocked(p, rt, b, effectiveModel, req.Model, isProbe, false, needsCompress, maxTurns, maxImg), ReasonNone
	}

	// 计算 DisallowCrossTierFallback 下的最高允许梯队上限：
	// 禁止向更大 tier 号降级，但若会话已粘在某个梯队且仍满足粘性保持条件则不强行切断，且始终允许向更小 tier 号回切。
	effectiveMaxTier := req.MaxTier
	var ceilingTier int
	if req.DisallowCrossTierFallback {
		anyProtoModelMatch := false
		anyTurnEligible := false
		minProtoModelTier := 0
		minTurnEligibleTier := 0
		for _, p := range memberProviders {
			if !p.IsEnabled() || !p.SupportsProtocol(req.Protocol) || !p.SupportsModel(req.Model) {
				continue
			}
			anyProtoModelMatch = true
			if minProtoModelTier == 0 || p.Tier < minProtoModelTier {
				minProtoModelTier = p.Tier
			}
			rt := s.getRuntimeLocked(p.ID)
			maxTurns, _ := s.effectiveCapabilitiesLocked(p, rt, now)
			turnV := turnLimitEnabled && maxTurns > 0 && req.TurnCount >= maxTurns
			if !turnV {
				anyTurnEligible = true
				if minTurnEligibleTier == 0 || p.Tier < minTurnEligibleTier {
					minTurnEligibleTier = p.Tier
				}
			}
		}
		if turnLimitEnabled && turnAllowCrossTier {
			if anyTurnEligible {
				ceilingTier = minTurnEligibleTier
			} else if anyProtoModelMatch {
				ceilingTier = 0
			}
		} else if anyProtoModelMatch {
			ceilingTier = minProtoModelTier
		}
	}

	// 步骤 1：硬可用性过滤（物理与成员启用、非 excluded、MaxTier、支持协议与模型、并发未满、物理熔断器允许通过）。
	available := make([]selectCandidate, 0, len(memberProviders))
	for _, p := range memberProviders {
		if !p.IsEnabled() {
			continue
		}
		if req.Excluded != nil && req.Excluded[p.ID] {
			continue
		}
		if effectiveMaxTier > 0 && p.Tier > effectiveMaxTier {
			continue
		}
		if !p.SupportsProtocol(req.Protocol) {
			continue
		}
		if !p.SupportsModel(req.Model) {
			continue
		}
		rt := s.getRuntimeLocked(p.ID)
		if rt.inflight >= p.MaxConcurrency {
			continue
		}
		effectiveModel := p.MapModel(req.Model)
		b := s.getOrCreateBreakerLocked(p.ID, effectiveModel)
		can, isProbe := s.canAcquireBreakerLocked(b, now)
		if !can {
			continue
		}
		maxTurns, maxImg := s.effectiveCapabilitiesLocked(p, rt, now)
		sum := b.window.summarize(now)
		turnV := turnLimitEnabled && maxTurns > 0 && req.TurnCount >= maxTurns
		imgV := req.MaxImageBytes > 0 && maxImg > 0 && req.MaxImageBytes > maxImg
		available = append(available, selectCandidate{
			provider:         p,
			effectiveModel:   effectiveModel,
			rt:               rt,
			breaker:          b,
			isProbe:          isProbe,
			maxTurns:         maxTurns,
			maxImg:           maxImg,
			turnViolation:    turnV,
			imgViolation:     imgV,
			softExcluded:     req.SoftExcluded != nil && req.SoftExcluded[p.ID],
			effectiveFailPct: sum.failRate(s.cfg.CircuitBreaker.PostCommitErrorWeight),
		})
	}
	if len(available) == 0 {
		return nil, ReasonNoAvailable
	}

	// 步骤 2：轮数能力硬过滤（服务端不做可见历史截断；全池受限时返回 ReasonAllTurnLimited）。
	var turnOKPool []selectCandidate
	if !turnLimitEnabled {
		turnOKPool = available
	} else if turnAllowCrossTier {
		turnOKPool = make([]selectCandidate, 0, len(available))
		for _, c := range available {
			if !c.turnViolation {
				turnOKPool = append(turnOKPool, c)
			}
		}
		if len(turnOKPool) == 0 {
			return nil, ReasonAllTurnLimited
		}
	} else {
		minAvailTier := available[0].provider.Tier
		for _, c := range available[1:] {
			if c.provider.Tier < minAvailTier {
				minAvailTier = c.provider.Tier
			}
		}
		if ceilingTier > 0 && minAvailTier > ceilingTier {
			return nil, ReasonNoAvailable
		}
		turnOKPool = make([]selectCandidate, 0, len(available))
		sawTurnViolationInMinTier := false
		for _, c := range available {
			if c.provider.Tier != minAvailTier {
				continue
			}
			if c.turnViolation {
				sawTurnViolationInMinTier = true
				continue
			}
			turnOKPool = append(turnOKPool, c)
		}
		if len(turnOKPool) == 0 {
			if sawTurnViolationInMinTier {
				return nil, ReasonAllTurnLimited
			}
			return nil, ReasonNoAvailable
		}
	}

	bestTier := turnOKPool[0].provider.Tier
	for _, c := range turnOKPool[1:] {
		if c.provider.Tier < bestTier {
			bestTier = c.provider.Tier
		}
	}

	// 步骤 3：会话粘性与降级空闲回切判定（Sticky Session & Upgrade Policy）。
	stickyCfg := routingCfg.StickySession
	if config.BoolVal(stickyCfg.Enabled, true) &&
		config.BoolVal(stickyCfg.PreferSameProvider, true) &&
		req.SessionLastProviderID != "" {
		for _, c := range turnOKPool {
			if c.provider.ID != req.SessionLastProviderID {
				continue
			}
			if c.softExcluded || c.breaker.state != StateClosed || c.isProbe {
				break
			}
			if c.effectiveFailPct >= s.cfg.CircuitBreaker.ErrorRateThreshold {
				break
			}

			allowSticky := true
			if c.provider.Tier > bestTier {
				policy := stickyCfg.UpgradePolicy
				if policy == "" {
					policy = "after_idle"
				}
				switch policy {
				case "immediate":
					allowSticky = false
				case "never":
					allowSticky = true
				default: // after_idle
					idleThreshold := stickyCfg.UpgradeIdleThreshold.Std()
					if idleThreshold <= 0 {
						idleThreshold = 5 * time.Minute
					}
					if req.SessionUpdatedAt.IsZero() || !now.Before(req.SessionUpdatedAt.Add(idleThreshold)) {
						allowSticky = false
					}
				}
			}
			if !allowSticky {
				break
			}

			if !c.imgViolation {
				return s.grantLeaseLocked(c.provider, c.rt, c.breaker, c.effectiveModel, req.Model, false, true, false, c.maxTurns, c.maxImg), ReasonNone
			}
			if imgAdaptEnabled {
				hasSameTierUnlimitedPeer := false
				for _, peer := range turnOKPool {
					if peer.provider.ID != c.provider.ID &&
						peer.provider.Tier == c.provider.Tier &&
						!peer.softExcluded &&
						!peer.imgViolation {
						hasSameTierUnlimitedPeer = true
						break
					}
				}
				if !hasSameTierUnlimitedPeer || preferStickyCompress {
					return s.grantLeaseLocked(c.provider, c.rt, c.breaker, c.effectiveModel, req.Model, false, true, true, c.maxTurns, c.maxImg), ReasonNone
				}
			}
			break
		}
	}

	// 若未命中粘性会话且禁止跨梯队降级，严格将候选限制在配置基准梯队 ceilingTier 以内。
	if req.DisallowCrossTierFallback && ceilingTier > 0 {
		filtered := make([]selectCandidate, 0, len(turnOKPool))
		for _, c := range turnOKPool {
			if c.provider.Tier <= ceilingTier {
				filtered = append(filtered, c)
			}
		}
		if len(filtered) == 0 {
			return nil, ReasonNoAvailable
		}
		turnOKPool = filtered
	}

	// 步骤 4：锁定最优梯队 + 图片能力同 Tier 内优先消化（避免为少量图片字节跨梯队烧昂贵兜底商）。
	tiers := uniqueSortedTiers(turnOKPool)
	var tierCandidates []selectCandidate
	needsCompress := false

	for _, tier := range tiers {
		rawTierPool := make([]selectCandidate, 0, len(turnOKPool))
		cleanImgOK := make([]selectCandidate, 0, len(turnOKPool))
		anyImgOK := make([]selectCandidate, 0, len(turnOKPool))
		nonSoft := make([]selectCandidate, 0, len(turnOKPool))

		for _, c := range turnOKPool {
			if c.provider.Tier != tier {
				continue
			}
			rawTierPool = append(rawTierPool, c)
			if !c.softExcluded {
				nonSoft = append(nonSoft, c)
			}
			if !c.imgViolation {
				anyImgOK = append(anyImgOK, c)
				if !c.softExcluded {
					cleanImgOK = append(cleanImgOK, c)
				}
			}
		}

		if len(cleanImgOK) > 0 {
			tierCandidates = cleanImgOK
			needsCompress = false
			break
		}
		if len(anyImgOK) > 0 {
			tierCandidates = anyImgOK
			needsCompress = false
			break
		}

		if imgAdaptEnabled && preferSameTierCompress {
			if len(nonSoft) > 0 {
				tierCandidates = nonSoft
			} else {
				tierCandidates = rawTierPool
			}
			needsCompress = true
			break
		}
	}

	if len(tierCandidates) == 0 {
		minTier := tiers[0]
		rawMinTier := make([]selectCandidate, 0, len(turnOKPool))
		nonSoftMinTier := make([]selectCandidate, 0, len(turnOKPool))
		for _, c := range turnOKPool {
			if c.provider.Tier != minTier {
				continue
			}
			rawMinTier = append(rawMinTier, c)
			if !c.softExcluded {
				nonSoftMinTier = append(nonSoftMinTier, c)
			}
		}
		if len(nonSoftMinTier) > 0 {
			tierCandidates = nonSoftMinTier
		} else {
			tierCandidates = rawMinTier
		}
		needsCompress = imgAdaptEnabled
	}

	// 步骤 5：同梯队策略选商。
	var chosen selectCandidate
	switch routingCfg.Strategy {
	case "ordered":
		sort.Slice(tierCandidates, func(i, j int) bool {
			return tierCandidates[i].provider.OrderIndex() < tierCandidates[j].provider.OrderIndex()
		})
		chosen = tierCandidates[0]

	case "lowest_latency":
		baseline := s.cfg.CircuitBreaker.TTFTBaselineMs
		if baseline <= 0 {
			baseline = 8000
		}
		bestIdx := 0
		bestLatency := math.MaxFloat64
		for i, c := range tierCandidates {
			lat := c.breaker.ewmaTTFTMs
			if lat <= 0 {
				lat = baseline * 0.5
			}
			adj := lat / math.Max(0.05, 1.0-c.effectiveFailPct)
			if adj < bestLatency {
				bestLatency = adj
				bestIdx = i
			}
		}
		chosen = tierCandidates[bestIdx]

	default: // weighted_score
		baseline := s.cfg.CircuitBreaker.TTFTBaselineMs
		if baseline <= 0 {
			baseline = 8000
		}
		scores := make([]float64, len(tierCandidates))
		totalScore := 0.0
		for i, c := range tierCandidates {
			effectiveTTFT := c.breaker.ewmaTTFTMs
			if effectiveTTFT <= 0 {
				// 无历史样本时使用与 lowest_latency 一致的中性探索值，防止冷启动或刚恢复节点得分虚高。
				effectiveTTFT = baseline * 0.5
			}
			reliability := math.Max(0.05, 1.0-c.effectiveFailPct)
			latencyFactor := 1.0 / (1.0 + effectiveTTFT/baseline)
			concurrencyFactor := 1.0 / (1.0 + float64(c.rt.inflight)/float64(c.provider.MaxConcurrency))
			score := c.provider.Weight * reliability * reliability * latencyFactor * concurrencyFactor
			if score <= 0 {
				score = 0.0001
			}
			scores[i] = score
			totalScore += score
		}
		r := s.randFloat64() * totalScore
		chosen = tierCandidates[len(tierCandidates)-1]
		acc := 0.0
		for i, sc := range scores {
			acc += sc
			if r <= acc {
				chosen = tierCandidates[i]
				break
			}
		}
	}

	return s.grantLeaseLocked(
		chosen.provider,
		chosen.rt,
		chosen.breaker,
		chosen.effectiveModel,
		req.Model,
		chosen.isProbe,
		false,
		needsCompress,
		chosen.maxTurns,
		chosen.maxImg,
	), ReasonNone
}

func uniqueSortedTiers(pool []selectCandidate) []int {
	seen := make(map[int]struct{}, 4)
	out := make([]int, 0, 4)
	for _, c := range pool {
		if _, ok := seen[c.provider.Tier]; !ok {
			seen[c.provider.Tier] = struct{}{}
			out = append(out, c.provider.Tier)
		}
	}
	sort.Ints(out)
	return out
}

func (s *Scheduler) canAcquireBreakerLocked(b *modelBreaker, now time.Time) (allow bool, isProbe bool) {
	switch b.state {
	case StateClosed:
		return true, false
	case StateOpen:
		if !now.Before(b.openUntil) && !b.probeInFlight {
			return true, true
		}
		return false, false
	case StateHalfOpen:
		if !b.probeInFlight {
			return true, true
		}
		return false, false
	default:
		return false, false
	}
}

func (s *Scheduler) grantLeaseLocked(
	p *config.ProviderConfig,
	rt *providerRuntime,
	b *modelBreaker,
	effectiveModel string,
	requestedModel string,
	isProbe bool,
	stickyHit bool,
	needsCompress bool,
	maxTurns int,
	maxImg int64,
) *Lease {
	rt.inflight++
	if isProbe {
		prev := b.state
		b.state = StateHalfOpen
		b.probeInFlight = true
		if prev != StateHalfOpen && s.onBreakerChange != nil {
			s.onBreakerChange(p.ID, effectiveModel, StateHalfOpen)
		}
	}
	return &Lease{
		scheduler:          s,
		Provider:           p,
		Model:              effectiveModel,
		RequestedModel:     requestedModel,
		IsProbe:            isProbe,
		StickyHit:          stickyHit,
		NeedsImageCompress: needsCompress,
		EffectiveMaxTurn:   maxTurns,
		EffectiveMaxImg:    maxImg,
	}
}

func (s *Scheduler) recordSuccess(providerID, effectiveModel string, isProbe bool, ttftMs float64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFunc()
	rt := s.getRuntimeLocked(providerID)
	if rt.inflight > 0 {
		rt.inflight--
	}
	b := s.getOrCreateBreakerLocked(providerID, effectiveModel)

	if isProbe {
		b.probeInFlight = false
	}
	if ttftMs > 0 {
		if b.ewmaTTFTMs <= 0 {
			b.ewmaTTFTMs = ttftMs
		} else {
			const alpha = 0.25
			b.ewmaTTFTMs = alpha*ttftMs + (1-alpha)*b.ewmaTTFTMs
		}
	}

	b.consecutiveFailures = 0
	if b.state == StateHalfOpen || isProbe {
		prev := b.state
		b.state = StateClosed
		b.backoffLevel = 0
		b.openUntil = time.Time{}
		b.window.reset(now)
		if prev != StateClosed && s.onBreakerChange != nil {
			s.onBreakerChange(providerID, effectiveModel, StateClosed)
		}
	}

	bucket := b.window.bucketFor(now)
	bucket.totalAttempts++
	bucket.successCount++
}

func (s *Scheduler) recordHardFailure(providerID, effectiveModel string, isProbe bool, opts HardFailureOptions) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFunc()
	rt := s.getRuntimeLocked(providerID)
	if rt.inflight > 0 {
		rt.inflight--
	}
	b := s.getOrCreateBreakerLocked(providerID, effectiveModel)

	bucket := b.window.bucketFor(now)
	bucket.totalAttempts++
	bucket.hardFailures++
	if opts.IsStagingAbort {
		bucket.stagingFailures++
	}
	b.consecutiveFailures++

	if isProbe || b.state == StateHalfOpen {
		b.probeInFlight = false
		b.backoffLevel++
		s.tripOpenLocked(providerID, effectiveModel, b, now, opts.RetryAfter)
		return
	}

	cbCfg := s.cfg.CircuitBreaker
	sum := b.window.summarize(now)
	shouldTrip := opts.TripImmediately ||
		opts.RetryAfter > 0 ||
		b.consecutiveFailures >= cbCfg.ConsecutiveFailures ||
		(sum.TotalAttempts >= int64(cbCfg.MinSamples) && sum.failRate(cbCfg.PostCommitErrorWeight) >= cbCfg.ErrorRateThreshold)
	if shouldTrip {
		s.tripOpenLocked(providerID, effectiveModel, b, now, opts.RetryAfter)
	}
}

func (s *Scheduler) recordPostCommitError(providerID, effectiveModel string, isProbe bool, ttftMs float64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFunc()
	rt := s.getRuntimeLocked(providerID)
	if rt.inflight > 0 {
		rt.inflight--
	}
	b := s.getOrCreateBreakerLocked(providerID, effectiveModel)
	if isProbe {
		b.probeInFlight = false
	}
	if ttftMs > 0 {
		if b.ewmaTTFTMs <= 0 {
			b.ewmaTTFTMs = ttftMs
		} else {
			const alpha = 0.25
			b.ewmaTTFTMs = alpha*ttftMs + (1-alpha)*b.ewmaTTFTMs
		}
	}

	bucket := b.window.bucketFor(now)
	bucket.totalAttempts++
	bucket.postCommitErrs += 1.0

	if b.state == StateHalfOpen || isProbe {
		b.backoffLevel++
		s.tripOpenLocked(providerID, effectiveModel, b, now, 0)
		return
	}

	cbCfg := s.cfg.CircuitBreaker
	sum := b.window.summarize(now)
	if sum.TotalAttempts >= int64(cbCfg.MinSamples) && sum.failRate(cbCfg.PostCommitErrorWeight) >= cbCfg.ErrorRateThreshold {
		s.tripOpenLocked(providerID, effectiveModel, b, now, 0)
	}
}

func (s *Scheduler) releaseNeutral(providerID, effectiveModel string, isProbe bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	rt := s.getRuntimeLocked(providerID)
	if rt.inflight > 0 {
		rt.inflight--
	}
	if isProbe {
		b := s.getOrCreateBreakerLocked(providerID, effectiveModel)
		b.probeInFlight = false
		if b.state == StateHalfOpen {
			b.state = StateOpen
			if s.onBreakerChange != nil {
				s.onBreakerChange(providerID, effectiveModel, StateOpen)
			}
		}
	}
}

func (s *Scheduler) tripOpenLocked(providerID, effectiveModel string, b *modelBreaker, now time.Time, retryAfter time.Duration) {
	base := s.cfg.CircuitBreaker.BaseCooldown.Std()
	maxCD := s.cfg.CircuitBreaker.MaxCooldown.Std()
	if base <= 0 {
		base = 60 * time.Second
	}
	if maxCD < base {
		maxCD = base
	}

	cooldown := base
	for i := 0; i < b.backoffLevel; i++ {
		if cooldown >= maxCD/2 {
			cooldown = maxCD
			break
		}
		cooldown *= 2
	}
	if cooldown > maxCD {
		cooldown = maxCD
	}
	if retryAfter > 0 {
		capped := retryAfter
		if capped > maxCD {
			capped = maxCD
		}
		if capped > cooldown {
			cooldown = capped
		}
	}

	targetOpenUntil := now.Add(cooldown)
	prev := b.state
	b.state = StateOpen
	if prev != StateOpen || targetOpenUntil.After(b.openUntil) {
		b.openUntil = targetOpenUntil
	}
	b.probeInFlight = false
	if prev != StateOpen && s.onBreakerChange != nil {
		s.onBreakerChange(providerID, effectiveModel, StateOpen)
	}
}

// Status 返回当前所有已配置与运行中物理 (provider, upstream_model) 的实时状态列表。
func (s *Scheduler) Status() []ModelStatus {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFunc()
	seen := make(map[providerModelKey]struct{})
	result := make([]ModelStatus, 0, len(s.breakers)+len(s.cfg.Providers))

	appendItem := func(p *config.ProviderConfig, effectiveModel string, b *modelBreaker) {
		key := providerModelKey{providerID: p.ID, model: effectiveModel}
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}

		rt := s.getRuntimeLocked(p.ID)
		maxTurns, maxImg := s.effectiveCapabilitiesLocked(p, rt, now)
		st := ModelStatus{
			ProviderID:          p.ID,
			Model:               effectiveModel,
			Tier:                p.Tier,
			Weight:              p.Weight,
			Enabled:             p.IsEnabled(),
			BreakerState:        StateClosed.String(),
			Inflight:            rt.inflight,
			MaxConcurrency:      p.MaxConcurrency,
			EffectiveMaxTurns:   maxTurns,
			EffectiveMaxImgByte: maxImg,
		}
		if rt.learnedMaxTurns.value > 0 && rt.learnedMaxTurns.expiresAt.After(now) {
			st.LearnedMaxTurns = int(rt.learnedMaxTurns.value)
		}
		if rt.learnedMaxImgByte.value > 0 && rt.learnedMaxImgByte.expiresAt.After(now) {
			st.LearnedMaxImgByte = rt.learnedMaxImgByte.value
		}
		if b != nil {
			sum := b.window.summarize(now)
			st.BreakerState = b.state.String()
			st.ConsecutiveFailures = b.consecutiveFailures
			st.BackoffLevel = b.backoffLevel
			if b.state == StateOpen && !b.openUntil.IsZero() {
				ou := b.openUntil
				st.OpenUntil = &ou
			}
			st.TotalAttempts = sum.TotalAttempts
			st.HardFailures = sum.HardFailures
			st.StagingFailures = sum.StagingFailures
			if sum.TotalAttempts > 0 {
				st.SuccessRate = float64(sum.SuccessCount) / float64(sum.TotalAttempts)
				st.StagingFailureRate = float64(sum.StagingFailures) / float64(sum.TotalAttempts)
			}
			st.EWMATTFTMs = math.Round(b.ewmaTTFTMs*100) / 100
		}
		result = append(result, st)
	}

	for key, b := range s.breakers {
		if p, ok := s.providersByID[key.providerID]; ok {
			appendItem(p, key.model, b)
		}
	}
	for i := range s.cfg.Providers {
		p := &s.cfg.Providers[i]
		for _, m := range p.Models {
			if m == "*" {
				continue
			}
			effModel := p.MapModel(m)
			if effModel == "" || effModel == "*" {
				continue
			}
			appendItem(p, effModel, s.breakers[providerModelKey{providerID: p.ID, model: effModel}])
		}
	}

	sort.Slice(result, func(i, j int) bool {
		if result[i].Tier != result[j].Tier {
			return result[i].Tier < result[j].Tier
		}
		if result[i].ProviderID != result[j].ProviderID {
			return result[i].ProviderID < result[j].ProviderID
		}
		return result[i].Model < result[j].Model
	})
	return result
}
