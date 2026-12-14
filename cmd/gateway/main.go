// Command gateway 是 MCP Gateway 的入口：加载配置、连接下游、启动聚合网关，
// 并在收到 SIGINT / SIGTERM 时优雅关闭（先排空 HTTP 请求，再回收所有下游子进程）。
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
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/DimplesY/mcp-gateway/internal/config"
	"github.com/DimplesY/mcp-gateway/internal/gateway"
	"github.com/DimplesY/mcp-gateway/internal/upstream"
)

// version 由构建时通过 -ldflags "-X main.version=xxx" 注入。
var version = "dev"

// managerRef 让强制退出路径也能访问连接池，做一次尽力而为的回收。
var managerRef atomic.Pointer[upstream.Manager]

func main() {
	configPath := flag.String("config", "config.yaml", "path to the gateway YAML config file")
	printVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *printVersion {
		fmt.Println(version)
		return
	}

	// 信号处理必须最早注册：连接下游可能耗时数秒，这段时间收到信号也要走清理路径，
	// 否则已拉起的 stdio 子进程会变成孤儿进程。
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	// 第二次信号强制退出：关闭流程最坏可能持续数十秒，运维需要一个逃生阀。
	// 计数器从启动时就注册，避免“第一次信号之后才注册”的窗口吞掉第二次信号。
	signalCount := make(chan os.Signal, 4)
	signal.Notify(signalCount, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signalCount)
	go func() {
		seen := 0
		for range signalCount {
			seen++
			if seen < 2 {
				continue
			}
			fmt.Fprintln(os.Stderr, "mcp-gateway: second signal received, forcing exit")
			// 强退前尽力回收下游（子进程 / 进程组），否则会留下孤儿进程。
			if m := managerRef.Load(); m != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = m.Close(ctx)
				cancel()
			}
			os.Exit(130)
		}
	}()

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "mcp-gateway: %v\n", err)
		os.Exit(1)
	}
	// 编译期注入的版本号优先于配置文件中的默认值。
	if version != "dev" {
		cfg.Server.Version = version
	}

	logger := newLogger(cfg.Log)
	// 让 mcp-go 传输层内部日志也走网关的结构化日志。
	slog.SetDefault(logger)
	for _, warning := range cfg.Warnings {
		logger.Warn("config warning", "detail", warning)
	}

	// appCtx 的生命周期覆盖整个运行期：stdio 下游用 exec.CommandContext 启动，
	// 该 ctx 被取消会终止子进程，因此只在所有下游关闭之后才 cancel。
	appCtx, cancelApp := context.WithCancel(context.Background())
	defer cancelApp()

	mgr := upstream.NewManager(cfg, logger)
	managerRef.Store(mgr)

	// 启动阶段若收到信号，中断握手但不影响已启动的子进程（它们用 appCtx）。
	// 用 AfterFunc 而不是常驻 goroutine，握手结束后即可回收。
	bootstrapCtx, cancelBootstrap := context.WithCancel(appCtx)
	stopBootstrap := context.AfterFunc(sigCtx, cancelBootstrap)

	connected, failed := mgr.ConnectAll(appCtx, bootstrapCtx)
	stopBootstrap()
	cancelBootstrap()
	logger.Info("upstream bootstrap finished",
		"connected", connected, "failed", failed, "configured", len(cfg.EnabledUpstreams()))

	gw, err := gateway.New(cfg, mgr, logger)
	if err != nil {
		logger.Error("create gateway failed", "err", err)
		closeUpstreams(cfg, mgr, logger)
		os.Exit(1)
	}

	// 下游主动通知 tools/list_changed、或后台重连成功时，刷新聚合注册表。
	// 回调由 mgr.Run 的后台协程执行，不会阻塞下游传输的读循环。
	mgr.SetOnToolsChanged(func() { gw.Refresh(appCtx, true) })
	gw.Refresh(appCtx, true)

	bgCtx, cancelBg := context.WithCancel(appCtx)
	bgDone := make(chan struct{})
	go func() {
		defer close(bgDone)
		mgr.Run(bgCtx)
	}()

	var exitCode int
	if sigCtx.Err() != nil {
		logger.Info("shutdown signal received during startup, skipping serve")
	} else {
		serveErr := make(chan error, 1)
		go func() {
			logger.Info("mcp gateway listening",
				"addr", cfg.Server.Listen,
				"streamable_http", cfg.Server.StreamablePath,
				"sse", sseEndpoint(cfg),
				"message", messageEndpoint(cfg))
			err := gw.ListenAndServe()
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				serveErr <- err
				return
			}
			serveErr <- nil
		}()

		select {
		case err := <-serveErr:
			if err != nil {
				logger.Error("http server failed", "err", err)
				exitCode = 1
			}
		case <-sigCtx.Done():
			logger.Info("shutdown signal received, draining")
		}
	}

	// 1) 先优雅关闭对外 HTTP 端点，让在途的 tools/call 跑完；
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.Timeouts.Shutdown.Std())
	defer cancelShutdown()
	if err := gw.Shutdown(shutdownCtx); err != nil {
		logger.Error("gateway shutdown", "err", err)
		exitCode = 1
	}

	// 2) 先停掉后台协程（重连 / list_changed 消费），避免与关闭竞态；
	cancelBg()
	select {
	case <-bgDone:
	case <-time.After(cfg.Timeouts.Connect.Std() + time.Second):
		logger.Warn("background loops did not stop in time, closing upstreams anyway")
	}

	// 3) 再并发关闭所有下游 Client（含进程组清扫），确保 stdio 子进程被彻底回收。
	if err := closeUpstreams(cfg, mgr, logger); err != nil {
		exitCode = 1
	}

	// 4) 兜底：即使某个下游 Close 失败，取消 appCtx 也会让 stdio 进程组被终止。
	cancelApp()
	logger.Info("mcp gateway stopped")

	if exitCode != 0 {
		os.Exit(exitCode)
	}
}

func closeUpstreams(cfg *config.Config, mgr *upstream.Manager, logger *slog.Logger) error {
	closeCtx, cancel := context.WithTimeout(context.Background(), cfg.Timeouts.UpstreamClose.Std())
	defer cancel()

	if err := mgr.Close(closeCtx); err != nil {
		logger.Error("close upstreams", "err", err)
		return err
	}
	return nil
}

func newLogger(cfg config.LogConfig) *slog.Logger {
	level := slog.LevelInfo
	switch strings.ToLower(cfg.Level) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}

	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if strings.EqualFold(cfg.Format, "text") {
		handler = slog.NewTextHandler(os.Stderr, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stderr, opts)
	}
	return slog.New(handler)
}

func sseEndpoint(cfg *config.Config) string {
	if !cfg.Server.SSEEnabled() {
		return "disabled"
	}
	return cfg.Server.SSEPath
}

func messageEndpoint(cfg *config.Config) string {
	if !cfg.Server.SSEEnabled() {
		return "disabled"
	}
	return cfg.Server.MessagePath
}
