package store

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// RedisStore 是零外部依赖的轻量 RESP2 Redis 状态存储实现，支持 redis:// 与 rediss://。
type RedisStore struct {
	addr      string
	username  string
	password  string
	db        int
	useTLS    bool
	keyPrefix string
	ttl       time.Duration
	timeout   time.Duration

	poolMu sync.Mutex
	pool   []*redisConn
	closed bool
}

type redisConn struct {
	conn net.Conn
	r    *bufio.Reader
}

// NewRedisStore 解析 Redis URL 并创建带连接池的 RedisStore。
func NewRedisStore(redisURL, keyPrefix string, ttl time.Duration) (*RedisStore, error) {
	u, err := url.Parse(strings.TrimSpace(redisURL))
	if err != nil {
		return nil, fmt.Errorf("无效的 redis_url: %w", err)
	}
	useTLS := false
	switch strings.ToLower(u.Scheme) {
	case "redis":
	case "rediss":
		useTLS = true
	default:
		return nil, fmt.Errorf("不支持的 redis 协议: %q", u.Scheme)
	}
	host := u.Host
	if host == "" {
		return nil, errors.New("redis_url 缺少主机地址")
	}
	if _, _, err := net.SplitHostPort(host); err != nil {
		host = net.JoinHostPort(host, "6379")
	}

	var username, password string
	if u.User != nil {
		username = u.User.Username()
		password, _ = u.User.Password()
	}

	db := 0
	if trimmed := strings.TrimPrefix(u.Path, "/"); trimmed != "" {
		n, err := strconv.Atoi(trimmed)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("无效的 redis DB 索引: %q", trimmed)
		}
		db = n
	}

	if keyPrefix == "" {
		keyPrefix = "lcg:session:"
	}
	if ttl <= 0 {
		ttl = 2 * time.Hour
	}

	return &RedisStore{
		addr:      host,
		username:  username,
		password:  password,
		db:        db,
		useTLS:    useTLS,
		keyPrefix: keyPrefix,
		ttl:       ttl,
		timeout:   3 * time.Second,
	}, nil
}

func (r *RedisStore) Get(ctx context.Context, sessionKey string) (*SessionState, bool, error) {
	if sessionKey == "" {
		return nil, false, nil
	}
	raw, found, err := r.doBulkString(ctx, "GET", r.keyPrefix+sessionKey)
	if err != nil || !found {
		return nil, false, err
	}
	var st SessionState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, false, fmt.Errorf("反序列化 Redis 会话状态失败: %w", err)
	}
	return &st, true, nil
}

func (r *RedisStore) Upsert(ctx context.Context, sessionKey string, mutate func(state *SessionState)) error {
	if sessionKey == "" {
		return nil
	}
	st, ok, err := r.Get(ctx, sessionKey)
	if err != nil {
		return err
	}
	if !ok || st == nil {
		st = &SessionState{SessionKey: sessionKey}
	}
	if mutate != nil {
		mutate(st)
	}
	st.SessionKey = sessionKey
	st.UpdatedAt = time.Now()

	payload, err := json.Marshal(st)
	if err != nil {
		return err
	}
	ttlSecs := int64(r.ttl.Seconds())
	if ttlSecs < 1 {
		ttlSecs = 1
	}
	_, err = r.doSimple(ctx, "SET", r.keyPrefix+sessionKey, string(payload), "EX", strconv.FormatInt(ttlSecs, 10))
	return err
}

func (r *RedisStore) Delete(ctx context.Context, sessionKey string) error {
	if sessionKey == "" {
		return nil
	}
	_, err := r.doSimple(ctx, "DEL", r.keyPrefix+sessionKey)
	return err
}

func (r *RedisStore) Stats() Stats {
	return Stats{
		Backend: "redis",
	}
}

func (r *RedisStore) Close() error {
	r.poolMu.Lock()
	defer r.poolMu.Unlock()
	r.closed = true
	for _, c := range r.pool {
		_ = c.conn.Close()
	}
	r.pool = nil
	return nil
}

func (r *RedisStore) acquire(ctx context.Context) (*redisConn, bool, error) {
	r.poolMu.Lock()
	if r.closed {
		r.poolMu.Unlock()
		return nil, false, errors.New("redis store 已关闭")
	}
	if n := len(r.pool); n > 0 {
		c := r.pool[n-1]
		r.pool = r.pool[:n-1]
		r.poolMu.Unlock()
		return c, true, nil
	}
	r.poolMu.Unlock()

	c, err := r.dial(ctx)
	return c, false, err
}

func (r *RedisStore) release(c *redisConn, broken bool) {
	if c == nil {
		return
	}
	if broken {
		_ = c.conn.Close()
		return
	}
	r.poolMu.Lock()
	defer r.poolMu.Unlock()
	if r.closed || len(r.pool) >= 16 {
		_ = c.conn.Close()
		return
	}
	r.pool = append(r.pool, c)
}

func (r *RedisStore) dial(ctx context.Context) (*redisConn, error) {
	dialer := &net.Dialer{Timeout: r.timeout}
	var (
		conn net.Conn
		err  error
	)
	if r.useTLS {
		host, _, _ := net.SplitHostPort(r.addr)
		tlsDialer := &tls.Dialer{
			NetDialer: dialer,
			Config:    &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12},
		}
		conn, err = tlsDialer.DialContext(ctx, "tcp", r.addr)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", r.addr)
	}
	if err != nil {
		return nil, err
	}
	rc := &redisConn{conn: conn, r: bufio.NewReader(conn)}

	if r.password != "" {
		var args []string
		if r.username != "" {
			args = []string{"AUTH", r.username, r.password}
		} else {
			args = []string{"AUTH", r.password}
		}
		if _, _, err := r.execOnConn(ctx, rc, args...); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("redis 认证失败: %w", err)
		}
	}
	if r.db != 0 {
		if _, _, err := r.execOnConn(ctx, rc, "SELECT", strconv.Itoa(r.db)); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("redis SELECT %d 失败: %w", r.db, err)
		}
	}
	return rc, nil
}

func (r *RedisStore) doBulkString(ctx context.Context, args ...string) ([]byte, bool, error) {
	c, fromPool, err := r.acquire(ctx)
	if err != nil {
		return nil, false, err
	}
	val, found, err := r.execOnConn(ctx, c, args...)
	if err != nil {
		r.release(c, true)
		// 空闲连接池中的旧连接可能已被对端回收，自动新建连接重试 1 次。
		if fromPool && ctx.Err() == nil {
			fresh, dialErr := r.dial(ctx)
			if dialErr != nil {
				return nil, false, dialErr
			}
			val, found, err = r.execOnConn(ctx, fresh, args...)
			if err != nil {
				r.release(fresh, true)
				return nil, false, err
			}
			r.release(fresh, false)
			return val, found, nil
		}
		return nil, false, err
	}
	r.release(c, false)
	return val, found, nil
}

func (r *RedisStore) doSimple(ctx context.Context, args ...string) ([]byte, error) {
	val, _, err := r.doBulkString(ctx, args...)
	return val, err
}

func (r *RedisStore) execOnConn(ctx context.Context, rc *redisConn, args ...string) ([]byte, bool, error) {
	deadline := time.Now().Add(r.timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = rc.conn.SetDeadline(deadline)
	defer func() { _ = rc.conn.SetDeadline(time.Time{}) }()

	var sb strings.Builder
	sb.WriteString("*")
	sb.WriteString(strconv.Itoa(len(args)))
	sb.WriteString("\r\n")
	for _, a := range args {
		sb.WriteString("$")
		sb.WriteString(strconv.Itoa(len(a)))
		sb.WriteString("\r\n")
		sb.WriteString(a)
		sb.WriteString("\r\n")
	}
	if _, err := io.WriteString(rc.conn, sb.String()); err != nil {
		return nil, false, err
	}
	return readRESP(rc.r)
}

func readRESP(r *bufio.Reader) ([]byte, bool, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, false, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if len(line) == 0 {
		return nil, false, errors.New("空 RESP 响应")
	}
	switch line[0] {
	case '+':
		return []byte(line[1:]), true, nil
	case ':':
		return []byte(line[1:]), true, nil
	case '-':
		return nil, false, fmt.Errorf("redis 错误: %s", line[1:])
	case '$':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, false, err
		}
		if n < 0 {
			return nil, false, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, false, err
		}
		return buf[:n], true, nil
	default:
		return nil, false, fmt.Errorf("不支持的 RESP 响应前缀: %q", line[0])
	}
}
