package store

import (
	"container/list"
	"context"
	"encoding/json"
	"sync"
	"time"
)

// SessionState 维护单个会话在对应逻辑分组内的路由粘性与密文剥离水位线。
type SessionState struct {
	SessionKey      string              `json:"session_key"`
	LastProviderID  string              `json:"last_provider_id"`
	LastModel       string              `json:"last_model"`
	StrippedDigests map[string]struct{} `json:"-"`
	UpdatedAt       time.Time           `json:"updated_at"`
}

// sessionStateWire 用于 Redis 等外部后端的稳定 JSON 序列化。
type sessionStateWire struct {
	SessionKey      string    `json:"session_key"`
	LastProviderID  string    `json:"last_provider_id"`
	LastModel       string    `json:"last_model"`
	StrippedDigests []string  `json:"stripped_digests,omitempty"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// MarshalJSON 将 SessionState 序列化为紧凑 JSON。
func (s *SessionState) MarshalJSON() ([]byte, error) {
	wire := sessionStateWire{
		SessionKey:     s.SessionKey,
		LastProviderID: s.LastProviderID,
		LastModel:      s.LastModel,
		UpdatedAt:      s.UpdatedAt,
	}
	if len(s.StrippedDigests) > 0 {
		wire.StrippedDigests = make([]string, 0, len(s.StrippedDigests))
		for k := range s.StrippedDigests {
			wire.StrippedDigests = append(wire.StrippedDigests, k)
		}
	}
	return json.Marshal(wire)
}

// UnmarshalJSON 从 JSON 恢复 SessionState。
func (s *SessionState) UnmarshalJSON(data []byte) error {
	var wire sessionStateWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	s.SessionKey = wire.SessionKey
	s.LastProviderID = wire.LastProviderID
	s.LastModel = wire.LastModel
	s.UpdatedAt = wire.UpdatedAt
	if len(wire.StrippedDigests) > 0 {
		s.StrippedDigests = make(map[string]struct{}, len(wire.StrippedDigests))
		for _, d := range wire.StrippedDigests {
			s.StrippedDigests[d] = struct{}{}
		}
	}
	return nil
}

// Clone 返回 SessionState 的深拷贝，防止并发读写竞态。
func (s *SessionState) Clone() *SessionState {
	if s == nil {
		return nil
	}
	cp := &SessionState{
		SessionKey:     s.SessionKey,
		LastProviderID: s.LastProviderID,
		LastModel:      s.LastModel,
		UpdatedAt:      s.UpdatedAt,
	}
	if len(s.StrippedDigests) > 0 {
		cp.StrippedDigests = make(map[string]struct{}, len(s.StrippedDigests))
		for k := range s.StrippedDigests {
			cp.StrippedDigests[k] = struct{}{}
		}
	}
	return cp
}

// AddStrippedDigests 合并新增已剥离密文摘要，并对单会话水位线数量做有界保护。
func (s *SessionState) AddStrippedDigests(digests []string) {
	if len(digests) == 0 {
		return
	}
	if s.StrippedDigests == nil {
		s.StrippedDigests = make(map[string]struct{}, len(digests))
	}
	const maxDigestsPerSession = 2048
	for _, d := range digests {
		if d == "" {
			continue
		}
		if _, exists := s.StrippedDigests[d]; exists {
			continue
		}
		if len(s.StrippedDigests) >= maxDigestsPerSession {
			for k := range s.StrippedDigests {
				delete(s.StrippedDigests, k)
				break
			}
		}
		s.StrippedDigests[d] = struct{}{}
	}
}

// Stats 描述状态存储的运行时观测指标。
type Stats struct {
	Backend     string `json:"backend"`
	ActiveItems int    `json:"active_items"`
	MaxItems    int    `json:"max_items,omitempty"`
}

// Store 抽象会话状态持久化接口（Memory LRU / Redis）。
type Store interface {
	Get(ctx context.Context, sessionKey string) (*SessionState, bool, error)
	Upsert(ctx context.Context, sessionKey string, mutate func(state *SessionState)) error
	Delete(ctx context.Context, sessionKey string) error
	Stats() Stats
	Close() error
}

// MemoryStore 是线程安全、带 TTL 与容量上限的进程内 LRU 状态存储。
type MemoryStore struct {
	mu      sync.Mutex
	ttl     time.Duration
	maxSize int
	ll      *list.List
	items   map[string]*list.Element
	nowFunc func() time.Time
}

type lruEntry struct {
	key       string
	state     *SessionState
	expiresAt time.Time
}

// NewMemoryStore 创建内存 LRU 会话存储。
func NewMemoryStore(maxSize int, ttl time.Duration) *MemoryStore {
	if maxSize <= 0 {
		maxSize = 50000
	}
	if ttl <= 0 {
		ttl = 2 * time.Hour
	}
	return &MemoryStore{
		ttl:     ttl,
		maxSize: maxSize,
		ll:      list.New(),
		items:   make(map[string]*list.Element),
		nowFunc: time.Now,
	}
}

// SetNowFunc 设置时钟函数（主要用于确定性测试粘性回切与 TTL）。
func (m *MemoryStore) SetNowFunc(fn func() time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if fn != nil {
		m.nowFunc = fn
	}
}

func (m *MemoryStore) Get(_ context.Context, sessionKey string) (*SessionState, bool, error) {
	if sessionKey == "" {
		return nil, false, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	elem, ok := m.items[sessionKey]
	if !ok {
		return nil, false, nil
	}
	ent := elem.Value.(*lruEntry)
	if !ent.expiresAt.After(m.nowFunc()) {
		m.removeElem(elem)
		return nil, false, nil
	}
	m.ll.MoveToFront(elem)
	return ent.state.Clone(), true, nil
}

func (m *MemoryStore) Upsert(_ context.Context, sessionKey string, mutate func(state *SessionState)) error {
	if sessionKey == "" {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.nowFunc()
	var ent *lruEntry
	if elem, ok := m.items[sessionKey]; ok {
		ent = elem.Value.(*lruEntry)
		if !ent.expiresAt.After(now) {
			ent.state = &SessionState{SessionKey: sessionKey}
		}
		m.ll.MoveToFront(elem)
	} else {
		ent = &lruEntry{
			key:   sessionKey,
			state: &SessionState{SessionKey: sessionKey},
		}
		elem := m.ll.PushFront(ent)
		m.items[sessionKey] = elem
	}

	if mutate != nil {
		mutate(ent.state)
	}
	ent.state.SessionKey = sessionKey
	ent.state.UpdatedAt = now
	ent.expiresAt = now.Add(m.ttl)

	m.evictLocked(now)
	return nil
}

func (m *MemoryStore) Delete(_ context.Context, sessionKey string) error {
	if sessionKey == "" {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if elem, ok := m.items[sessionKey]; ok {
		m.removeElem(elem)
	}
	return nil
}

func (m *MemoryStore) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.evictLocked(m.nowFunc())
	return Stats{
		Backend:     "memory",
		ActiveItems: len(m.items),
		MaxItems:    m.maxSize,
	}
}

func (m *MemoryStore) Close() error {
	return nil
}

func (m *MemoryStore) removeElem(elem *list.Element) {
	m.ll.Remove(elem)
	ent := elem.Value.(*lruEntry)
	delete(m.items, ent.key)
}

func (m *MemoryStore) evictLocked(now time.Time) {
	for m.ll.Len() > m.maxSize {
		back := m.ll.Back()
		if back == nil {
			break
		}
		m.removeElem(back)
	}
	for i := 0; i < 16; i++ {
		back := m.ll.Back()
		if back == nil {
			break
		}
		ent := back.Value.(*lruEntry)
		if ent.expiresAt.After(now) {
			break
		}
		m.removeElem(back)
	}
}
