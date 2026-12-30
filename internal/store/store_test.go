package store

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMemoryStoreLRUAndTTL(t *testing.T) {
	ms := NewMemoryStore(2, 10*time.Second)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ms.nowFunc = func() time.Time { return now }

	ctx := context.Background()
	_ = ms.Upsert(ctx, "s1", func(st *SessionState) {
		st.LastProviderID = "p1"
		st.AddStrippedDigests([]string{"d1"})
	})
	_ = ms.Upsert(ctx, "s2", func(st *SessionState) {
		st.LastProviderID = "p2"
	})
	// 访问 s1 刷新 LRU 热度，再插入 s3 应淘汰最久未用的 s2。
	st1, ok, _ := ms.Get(ctx, "s1")
	if !ok || st1.LastProviderID != "p1" {
		t.Fatalf("读取 s1 失败: %+v", st1)
	}
	// 修改返回副本不应污染内部状态。
	st1.LastProviderID = "mutated"

	_ = ms.Upsert(ctx, "s3", func(st *SessionState) {
		st.LastProviderID = "p3"
	})
	if _, ok, _ := ms.Get(ctx, "s2"); ok {
		t.Fatal("超出 maxSize 后 s2 应被 LRU 淘汰")
	}
	st1Again, ok, _ := ms.Get(ctx, "s1")
	if !ok || st1Again.LastProviderID != "p1" {
		t.Fatalf("s1 应仍存活且未被外部修改污染: %+v", st1Again)
	}

	// TTL 过期检查。
	now = now.Add(11 * time.Second)
	if _, ok, _ := ms.Get(ctx, "s1"); ok {
		t.Fatal("超过 TTL 后 s1 应当过期")
	}
}

func TestRedisStoreWithMockRESPServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var mu sync.Mutex
	kv := make(map[string]string)

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					args, err := readRESPCommand(r)
					if err != nil {
						return
					}
					if len(args) == 0 {
						continue
					}
					cmd := strings.ToUpper(args[0])
					switch cmd {
					case "AUTH", "SELECT":
						_, _ = io.WriteString(c, "+OK\r\n")
					case "SET":
						mu.Lock()
						kv[args[1]] = args[2]
						mu.Unlock()
						_, _ = io.WriteString(c, "+OK\r\n")
					case "GET":
						mu.Lock()
						v, ok := kv[args[1]]
						mu.Unlock()
						if !ok {
							_, _ = io.WriteString(c, "$-1\r\n")
						} else {
							_, _ = fmt.Fprintf(c, "$%d\r\n%s\r\n", len(v), v)
						}
					case "DEL":
						mu.Lock()
						delete(kv, args[1])
						mu.Unlock()
						_, _ = io.WriteString(c, ":1\r\n")
					default:
						_, _ = io.WriteString(c, "-ERR unknown command\r\n")
					}
				}
			}(conn)
		}
	}()

	rs, err := NewRedisStore("redis://:secret@"+ln.Addr().String()+"/2", "test:", 5*time.Minute)
	if err != nil {
		t.Fatalf("创建 RedisStore 失败: %v", err)
	}
	defer rs.Close()

	ctx := context.Background()
	err = rs.Upsert(ctx, "sess-1", func(st *SessionState) {
		st.LastProviderID = "provider-a"
		st.LastModel = "model-1"
		st.AddStrippedDigests([]string{"dig-1", "dig-2"})
	})
	if err != nil {
		t.Fatalf("Redis Upsert 失败: %v", err)
	}

	got, ok, err := rs.Get(ctx, "sess-1")
	if err != nil || !ok {
		t.Fatalf("Redis Get 失败: ok=%v err=%v", ok, err)
	}
	if got.LastProviderID != "provider-a" || len(got.StrippedDigests) != 2 {
		t.Fatalf("Redis 恢复的状态不完整: %+v", got)
	}

	if err := rs.Delete(ctx, "sess-1"); err != nil {
		t.Fatalf("Redis Delete 失败: %v", err)
	}
	if _, ok, err := rs.Get(ctx, "sess-1"); err != nil || ok {
		t.Fatalf("删除后不应再读取到数据: ok=%v err=%v", ok, err)
	}
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("invalid array: %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		lenLine = strings.TrimSpace(lenLine)
		sz, err := strconv.Atoi(strings.TrimPrefix(lenLine, "$"))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}
