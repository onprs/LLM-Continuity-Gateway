package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"llm-continuity-gateway/internal/config"
	"llm-continuity-gateway/internal/ingress"
	"llm-continuity-gateway/internal/observability"
	"llm-continuity-gateway/internal/orchestrator"
	"llm-continuity-gateway/internal/sanitizer"
	"llm-continuity-gateway/internal/scheduler"
	"llm-continuity-gateway/internal/staging"
	"llm-continuity-gateway/internal/store"
)

var version = "dev"

func main() {
	defaultConfigPath := os.Getenv("GATEWAY_CONFIG")
	if defaultConfigPath == "" {
		defaultConfigPath = "config.yaml"
	}

	configPath := flag.String("config", defaultConfigPath, "配置文件路径（也可通过环境变量 GATEWAY_CONFIG 指定）")
	checkOnly := flag.Bool("check", false, "仅校验配置文件合法性并退出")
	showVersion := flag.Bool("version", false, "输出版本号并退出")
	flag.Parse()

	if *showVersion {
		fmt.Println("llm-continuity-gateway", version)
		return
	}

	logger := observability.NewJSONLogger(os.Stdout)

	cfgMgr, err := config.NewManager(*configPath)
	if err != nil {
		logger.Error("加载配置文件失败", slog.String("path", *configPath), slog.String("error", err.Error()))
		os.Exit(1)
	}

	if *checkOnly {
		cfg := cfgMgr.Get()
		fmt.Printf("配置校验通过: listen=%s, providers=%d, groups=%d, state=%s\n", cfg.Server.Listen, len(cfg.Providers), len(cfg.AllGroups()), cfg.State.Backend)
		return
	}

	cfg := cfgMgr.Get()

	var sessionStore store.Store
	switch cfg.State.Backend {
	case "redis":
		rs, err := store.NewRedisStore(cfg.State.RedisURL, cfg.State.RedisKeyPrefix, cfg.State.SessionTTL.Std())
		if err != nil {
			logger.Error("初始化 Redis 状态存储失败", slog.String("error", err.Error()))
			os.Exit(1)
		}
		sessionStore = rs
	default:
		sessionStore = store.NewMemoryStore(cfg.State.MaxSessions, cfg.State.SessionTTL.Std())
	}
	defer func() { _ = sessionStore.Close() }()

	metrics := observability.NewMetrics()
	sched := scheduler.New(cfg)
	proxy := staging.NewProxy(nil)
	san := sanitizer.New(cfg)
	orch := orchestrator.New(cfgMgr, sched, san, proxy, sessionStore, metrics, logger)

	// 注册热重载回调，确保 SIGHUP 与 /admin/v1/reload 同步刷新所有组件。
	cfgMgr.OnReload(func(next *config.Config) {
		orch.UpdateConfig(next)
	})

	handler := ingress.NewServer(cfgMgr, orch, sched, sessionStore, metrics, logger)

	httpServer := &http.Server{
		Addr:              cfg.Server.Listen,
		Handler:           handler,
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout.Std(),
		IdleTimeout:       cfg.Server.IdleTimeout.Std(),
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("LLM-Continuity-Gateway 已启动",
			slog.String("version", version),
			slog.String("listen", cfg.Server.Listen),
			slog.String("state_backend", cfg.State.Backend),
			slog.Int("providers", len(cfg.Providers)),
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	stopCh := make(chan os.Signal, 1)
	signal.Notify(stopCh, os.Interrupt, syscall.SIGTERM)
	reloadCh := makeReloadSignalChannel()

	for {
		select {
		case err := <-errCh:
			logger.Error("HTTP 服务异常退出", slog.String("error", err.Error()))
			os.Exit(1)

		case <-reloadCh:
			next, err := cfgMgr.Reload()
			if err != nil {
				logger.Error("收到 SIGHUP 但热重载配置失败，继续沿用旧配置", slog.String("error", err.Error()))
				continue
			}
			logger.Info("收到 SIGHUP 并完成配置热重载", slog.Int("providers", len(next.Providers)))

		case sig := <-stopCh:
			logger.Info("收到停机信号，开始优雅关闭", slog.String("signal", sig.String()))
			grace := cfgMgr.Get().Server.ShutdownGracePeriod.Std()
			if grace <= 0 {
				grace = 30 * time.Second
			}
			ctx, cancel := context.WithTimeout(context.Background(), grace)
			if err := httpServer.Shutdown(ctx); err != nil {
				logger.Error("优雅停机超时或失败", slog.String("error", err.Error()))
				cancel()
				os.Exit(1)
			}
			cancel()
			logger.Info("网关已安全退出")
			return
		}
	}
}
