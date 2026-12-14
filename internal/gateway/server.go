// Package gateway 对外暴露聚合后的 MCP Server：
// 注册带命名空间前缀的工具列表，并在 tools/call 时剥离前缀、走中间件校验后转发给对应下游。
package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"

	"github.com/DimplesY/mcp-gateway/internal/config"
	"github.com/DimplesY/mcp-gateway/internal/middleware"
	"github.com/DimplesY/mcp-gateway/internal/upstream"
)

// Upstream 是网关对下游连接池的最小依赖抽象，*upstream.Manager 天然实现它。
// 抽成接口是为了让网关层可以脱离真实 MCP 连接做单元测试。
type Upstream interface {
	// ListTools 并发聚合所有下游的工具列表。
	ListTools(ctx context.Context) *upstream.Snapshot
	// CallTool 把调用转发给指定下游（工具名为下游原始名称）。
	CallTool(ctx context.Context, serverName, toolName string, req mcp.CallToolRequest) (*mcp.CallToolResult, error)
	// Status 返回下游连接状态。
	Status() []upstream.Status
	// Connected 报告指定下游当前是否持有连接。
	Connected(name string) bool
}

// Server 是网关对外的 MCP Server。
type Server struct {
	cfg      *config.Config
	logger   *slog.Logger
	upstream Upstream

	mcp        *server.MCPServer
	streamable *server.StreamableHTTPServer
	sse        *server.SSEServer
	http       *http.Server
	// callSem 限制同时在途的 tools/call 数量（nil 表示不限制）。
	callSem chan struct{}
	// upstreamSem 是每个下游独立的并发槽位，避免慢下游占满全局槽位。
	upstreamSem map[string]chan struct{}
	// queueTimeout 是等待并发槽位的排队超时（0 表示不额外限时）。
	queueTimeout time.Duration

	// refreshGate 串行化聚合刷新；基于 channel 实现，等待可被 ctx 取消，
	// 避免并发 tools/list 堆积 goroutine。
	refreshGate chan struct{}

	mu          sync.RWMutex
	routes      map[string]upstream.Tool
	tools       []mcp.Tool
	fingerprint string
	lastRefresh time.Time
}

// New 构造网关 Server：创建 MCP Server、挂载中间件链与刷新钩子，并准备好 HTTP 端点。
func New(cfg *config.Config, up Upstream, logger *slog.Logger) (*Server, error) {
	if logger == nil {
		logger = slog.Default()
	}

	rules := make([]middleware.Rule, 0, len(cfg.Security.BlockedPatterns))
	for _, r := range cfg.Security.BlockedPatterns {
		rule, err := middleware.NewRule(r.Name, r.Pattern, r.Description)
		if err != nil {
			return nil, fmt.Errorf("security.blocked_patterns: %w", err)
		}
		rules = append(rules, rule)
	}
	guard, err := middleware.NewGuardrail(rules, logger, cfg.Security.JoinValuesEnabled())
	if err != nil {
		return nil, err
	}

	s := &Server{
		cfg:         cfg,
		logger:      logger,
		upstream:    up,
		routes:      make(map[string]upstream.Tool),
		refreshGate: make(chan struct{}, 1),
	}

	hooks := &server.Hooks{}
	// tools/list 之前实时聚合下游工具列表（受 TTL 与最小刷新间隔约束）。
	hooks.AddBeforeListTools(func(ctx context.Context, _ any, _ *mcp.ListToolsRequest) {
		s.Refresh(ctx, false)
	})
	// tools/call 命中未注册的工具名时强制刷新一次，但只对「命名空间合法且下游已连接」
	// 的名字生效，避免未鉴权客户端用随机工具名放大下游请求。
	hooks.AddBeforeCallTool(func(ctx context.Context, _ any, req *mcp.CallToolRequest) {
		if req == nil || s.hasRoute(req.Params.Name) {
			return
		}
		serverName, _, ok := upstream.SplitNamespacedName(req.Params.Name)
		if !ok || !s.upstream.Connected(serverName) {
			return
		}
		s.Refresh(ctx, true)
	})
	// 工具不存在、参数解析失败等未进入处理链的请求同样留审计；
	// 只记录工具相关方法，避免未鉴权客户端用任意方法刷日志。
	hooks.AddOnError(func(ctx context.Context, _ any, method mcp.MCPMethod, _ any, err error) {
		switch method {
		case mcp.MethodToolsCall, mcp.MethodToolsList:
			middleware.AuditRejected(logger, ctx, method, err)
		default:
			logger.Debug("request rejected", "method", string(method), "err", err)
		}
	})

	s.mcp = server.NewMCPServer(
		cfg.Server.Name,
		cfg.Server.Version,
		server.WithToolCapabilities(true),
		server.WithInstructions(s.instructions()),
		server.WithRecovery(),
		server.WithHooks(hooks),
		server.WithToolResultSizeLimit(cfg.Server.ToolResultLimit()),
	)

	// 中间件链：审计（最外层）→ 护栏 → 路由转发。
	// 审计放在最外层，被护栏拦截的调用同样会留下审计记录。
	var chain []server.ToolHandlerMiddleware
	if cfg.Security.AuditEnabled() {
		chain = append(chain, middleware.Audit(logger))
	}
	if guard.Len() > 0 {
		chain = append(chain, guard.Middleware())
	}
	if len(chain) > 0 {
		s.mcp.Use(middleware.Chain(chain...))
	}

	corsOpts := corsOptions(cfg.Server.CORSAllowedOrigins)

	streamOpts := []server.StreamableHTTPOption{
		server.WithStreamableHTTPLogger(logger),
		server.WithSessionIdleTTL(cfg.Server.IdleTTL()),
	}
	if len(corsOpts) > 0 {
		streamOpts = append(streamOpts, server.WithStreamableHTTPCORS(corsOpts...))
	}
	if cfg.Server.Stateless {
		streamOpts = append(streamOpts, server.WithStateLess(true))
	}
	if len(cfg.Server.AllowedHosts) > 0 {
		streamOpts = append(streamOpts, server.WithAllowedHosts(cfg.Server.AllowedHosts...))
	}
	if cfg.Server.DisableLocalhostProtection {
		streamOpts = append(streamOpts, server.WithDisableLocalhostProtection(true))
	}
	s.streamable = server.NewStreamableHTTPServer(s.mcp, streamOpts...)

	if cfg.Server.SSEEnabled() {
		baseURL := cfg.Server.PublicBaseURL
		if baseURL == "" {
			baseURL = defaultBaseURL(cfg.Server.Listen)
		}
		sseOpts := []server.SSEOption{
			server.WithSSEEndpoint(cfg.Server.SSEPath),
			server.WithMessageEndpoint(cfg.Server.MessagePath),
			server.WithBaseURL(baseURL),
			server.WithKeepAlive(true),
			server.WithSSEContextFunc(clientInfoContextFunc),
		}
		if len(corsOpts) > 0 {
			sseOpts = append(sseOpts, server.WithSSECORS(corsOpts...))
		}
		if len(cfg.Server.AllowedHosts) > 0 {
			sseOpts = append(sseOpts, server.WithSSEAllowedHosts(cfg.Server.AllowedHosts...))
		}
		if cfg.Server.DisableLocalhostProtection {
			sseOpts = append(sseOpts, server.WithSSEDisableLocalhostProtection(true))
		}
		s.sse = server.NewSSEServer(s.mcp, sseOpts...)
	}

	if cfg.Server.MaxConcurrentCalls > 0 {
		s.callSem = make(chan struct{}, cfg.Server.MaxConcurrentCalls)
	}
	for _, u := range cfg.EnabledUpstreams() {
		if u.MaxConcurrentCalls > 0 {
			if s.upstreamSem == nil {
				s.upstreamSem = make(map[string]chan struct{})
			}
			s.upstreamSem[u.Name] = make(chan struct{}, u.MaxConcurrentCalls)
		}
	}
	s.queueTimeout = cfg.Timeouts.CallQueueTimeout()

	s.http = &http.Server{
		Addr:              cfg.Server.Listen,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		// 不设置 WriteTimeout：SSE / Streamable HTTP 的 GET 流是长连接。
	}

	return s, nil
}

func corsOptions(origins []string) []server.CORSOption {
	if len(origins) == 0 {
		return nil
	}
	return []server.CORSOption{server.WithCORSAllowedOrigins(origins...)}
}

func clientInfoContextFunc(ctx context.Context, r *http.Request) context.Context {
	return middleware.WithClientInfo(ctx, middleware.ClientInfo{
		RemoteAddr: r.RemoteAddr,
		UserAgent:  r.UserAgent(),
	})
}

func (s *Server) instructions() string {
	return fmt.Sprintf(
		"MCP Gateway aggregates multiple downstream MCP servers. "+
			"Tool names are namespaced as <server>%s<tool>; call them exactly as listed.",
		config.NamespaceSeparator)
}

// Handler 返回网关的 HTTP 路由：Streamable HTTP、SSE、健康检查。
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle(s.cfg.Server.StreamablePath, withClientInfo(s.streamable))
	if s.sse != nil {
		var sseHandler http.Handler = s.sse
		// 未显式配置 CORS 时，mcp-go 的 SSE 端点默认回 Access-Control-Allow-Origin: *，
		// 这会让任意网页跨源读取本机网关的 SSE 流，这里显式移除。
		if len(s.cfg.Server.CORSAllowedOrigins) == 0 {
			sseHandler = stripCORS(sseHandler)
		}
		mux.Handle(s.cfg.Server.SSEPath, sseHandler)
		mux.Handle(s.cfg.Server.MessagePath, sseHandler)
	}
	mux.HandleFunc(config.HealthPath, s.handleHealth)
	return mux
}

// withClientInfo 把调用方信息注入请求上下文，供审计中间件使用。
func withClientInfo(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(clientInfoContextFunc(r.Context(), r)))
	})
}

// stripCORS 移除响应中的 Access-Control-Allow-Origin 头。
type stripCORSWriter struct{ http.ResponseWriter }

func (w *stripCORSWriter) WriteHeader(code int) {
	w.Header().Del("Access-Control-Allow-Origin")
	w.ResponseWriter.WriteHeader(code)
}

func (w *stripCORSWriter) Write(b []byte) (int, error) {
	w.Header().Del("Access-Control-Allow-Origin")
	return w.ResponseWriter.Write(b)
}

func (w *stripCORSWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap 让 http.ResponseController 能够拿到原始 ResponseWriter。
func (w *stripCORSWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func stripCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(&stripCORSWriter{ResponseWriter: w}, r)
	})
}

// MCPServer 暴露底层 MCP Server，便于测试与嵌入式使用。
func (s *Server) MCPServer() *server.MCPServer { return s.mcp }

// Tools 返回当前聚合的工具列表深拷贝快照。
func (s *Server) Tools() []mcp.Tool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]mcp.Tool, len(s.tools))
	for i, t := range s.tools {
		out[i] = cloneTool(t)
	}
	return out
}

// cloneTool 深拷贝工具定义，避免外部修改污染注册表。
func cloneTool(t mcp.Tool) mcp.Tool {
	encoded, err := json.Marshal(t)
	if err != nil {
		return t
	}
	var cloned mcp.Tool
	if err := json.Unmarshal(encoded, &cloned); err != nil {
		return t
	}
	return cloned
}

// Refresh 重新聚合下游工具列表并原子替换注册表。
//
// force 为 true 时跳过 tools_cache_ttl；但无论是否 force，都受
// tools_min_refresh_interval 约束，并发请求会被合并成一次聚合。
// 工具集合未发生变化时不会重新注册，因此不会向客户端发送多余的 list_changed 通知。
func (s *Server) Refresh(ctx context.Context, force bool) {
	requestedAt := time.Now()

	select {
	case s.refreshGate <- struct{}{}:
		defer func() { <-s.refreshGate }()
	case <-ctx.Done():
		return
	}

	s.mu.RLock()
	last := s.lastRefresh
	s.mu.RUnlock()

	// 等待期间已经有其它请求完成过聚合：直接复用，避免重复打下游。
	if !last.IsZero() && last.After(requestedAt) {
		return
	}
	if minInterval := s.cfg.Server.MinRefreshInterval(); minInterval > 0 &&
		!last.IsZero() && time.Since(last) < minInterval {
		return
	}
	if ttl := s.cfg.Server.ToolsCacheTTL.Std(); !force && ttl > 0 &&
		!last.IsZero() && time.Since(last) < ttl {
		return
	}

	s.refresh(ctx)
}

func (s *Server) refresh(ctx context.Context) {
	snap := s.upstream.ListTools(ctx)
	if len(snap.Errors) > 0 {
		names := make([]string, 0, len(snap.Errors))
		for name := range snap.Errors {
			names = append(names, name)
		}
		sort.Strings(names)
		// 单个下游的失败原因已由 upstream 层记录，这里只汇总，避免重复刷屏。
		s.logger.Warn("aggregation completed with degraded upstreams", "upstreams", names)
	}

	s.mu.RLock()
	previous := len(s.tools)
	s.mu.RUnlock()

	// 所有下游都不可用时保留上一份注册表，避免瞬时故障导致工具列表抖动成空。
	if len(snap.Tools) == 0 && len(snap.Errors) > 0 && previous > 0 {
		s.mu.Lock()
		s.lastRefresh = time.Now()
		s.mu.Unlock()
		s.logger.Warn("all upstreams unavailable, keeping previous tool registry", "tools", previous)
		return
	}

	routes := make(map[string]upstream.Tool, len(snap.Tools))
	tools := make([]mcp.Tool, 0, len(snap.Tools))
	serverTools := make([]server.ServerTool, 0, len(snap.Tools))
	handler := s.routeHandler()
	for _, t := range snap.Tools {
		name := t.Tool.Name
		routes[name] = t
		tools = append(tools, t.Tool)
		serverTools = append(serverTools, server.ServerTool{Tool: t.Tool, Handler: handler})
	}
	fp := fingerprint(tools)

	s.mu.RLock()
	changed := fp != s.fingerprint
	s.mu.RUnlock()

	if !changed {
		s.mu.Lock()
		s.lastRefresh = time.Now()
		s.mu.Unlock()
		s.logger.Debug("tool registry unchanged", "tools", len(tools))
		return
	}

	// 先注册再替换内存路由表：注册失败时保留上一份可用的注册表。
	if err := s.registerTools(serverTools); err != nil {
		s.logger.Error("register aggregated tools failed, keeping previous registry",
			"err", err, "tools", len(tools))
		return
	}

	s.mu.Lock()
	s.routes = routes
	s.tools = tools
	s.fingerprint = fp
	s.lastRefresh = time.Now()
	s.mu.Unlock()

	s.logger.Info("tool registry updated",
		"tools", len(tools), "degraded_upstreams", len(snap.Errors))
}

// registerTools 包裹 MCPServer.SetTools：mcp-go 遇到非法的工具定义（例如冲突的
// x-mcp-header 注解）时会 panic，网关不能因此崩溃，改为记录错误并保留旧注册表。
func (s *Server) registerTools(tools []server.ServerTool) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("set tools: %v", r)
		}
	}()
	s.mcp.SetTools(tools...)
	return nil
}

// routeHandler 返回所有聚合工具共用的处理函数：
// 按第一个 "__" 切分出下游名与原始工具名，再转发给对应下游。
func (s *Server) routeHandler() server.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		serverName, toolName, ok := upstream.SplitNamespacedName(req.Params.Name)
		if !ok {
			return nil, fmt.Errorf("tool %q is not namespaced as <server>%s<tool>",
				req.Params.Name, config.NamespaceSeparator)
		}
		if req.Params.Task != nil {
			// 网关不实现任务生命周期管理，显式拒绝而不是静默降级成普通调用。
			return mcp.NewToolResultError("task-augmented tool calls are not supported by MCP Gateway"), nil
		}
		metrics := middleware.CallMetricsFromContext(ctx)
		queueStart := time.Now()
		if metrics != nil {
			metrics.Upstream = serverName
		}
		acquireErr := s.acquireSlots(ctx, serverName)
		if metrics != nil {
			// 排队失败也要留下「排了多久、发给谁」，否则审计里看不到。
			metrics.Queue = time.Since(queueStart)
		}
		if acquireErr != nil {
			return mcp.NewToolResultErrorf("tool call not started: %v", acquireErr), nil
		}
		defer s.releaseSlots(serverName)

		result, err := s.upstream.CallTool(ctx, serverName, toolName, req)
		if err != nil {
			// 以 isError 工具结果返回，让 Agent 能看到失败原因并自我纠正；
			// 审计日志由最外层的审计中间件统一记录，这里不重复打印。
			return mcp.NewToolResultErrorf("upstream %q call failed: %v", serverName, err), nil
		}
		return result, nil
	}
}

// acquireSlots 依次获取下游级与全局并发槽位；排队超时或上下文取消时返回错误，
// 并释放已经拿到的槽位，避免泄漏。
//
// 顺序很重要：先取下游槽位再取全局槽位。若反过来，排队的调用会占着全局槽位等
// 慢下游，从而饿死其它下游的调用。
func (s *Server) acquireSlots(ctx context.Context, upstreamName string) error {
	sems := make([]chan struct{}, 0, 2)
	if sem, ok := s.upstreamSem[upstreamName]; ok {
		sems = append(sems, sem)
	}
	if s.callSem != nil {
		sems = append(sems, s.callSem)
	}
	if len(sems) == 0 {
		return nil
	}

	waitCtx := ctx
	if s.queueTimeout > 0 {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, s.queueTimeout)
		defer cancel()
	}

	acquired := 0
	for _, sem := range sems {
		select {
		case sem <- struct{}{}:
			acquired++
		case <-waitCtx.Done():
			for i := 0; i < acquired; i++ {
				<-sems[i]
			}
			if errors.Is(waitCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
				return fmt.Errorf("timed out after %s waiting for a free call slot", s.queueTimeout)
			}
			return waitCtx.Err()
		}
	}
	return nil
}

// releaseSlots 按与 acquireSlots 相反的顺序归还槽位。
func (s *Server) releaseSlots(upstreamName string) {
	if s.callSem != nil {
		<-s.callSem
	}
	if sem, ok := s.upstreamSem[upstreamName]; ok {
		<-sem
	}
}

func (s *Server) hasRoute(name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.routes[name]
	return ok
}

// ListenAndServe 启动 HTTP 服务；优雅关闭后返回 http.ErrServerClosed。
func (s *Server) ListenAndServe() error {
	return s.http.ListenAndServe()
}

// Shutdown 优雅关闭：先停止接收新连接并给在途请求留出排空时间，
// 随后主动结束长驻的 GET / SSE 会话，超时后强制断开剩余连接。
func (s *Server) Shutdown(ctx context.Context) error {
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- s.http.Shutdown(ctx) }()

	// 先给在途请求 drain_grace 的排空时间；超时后主动结束长驻的 GET / SSE 流，
	// 让 http.Shutdown 能够收敛。drain_grace 为 0 表示一直等到 shutdown 预算耗尽。
	var graceC <-chan time.Time
	if grace := s.cfg.Timeouts.DrainGraceDuration(); grace > 0 {
		timer := time.NewTimer(grace)
		defer timer.Stop()
		graceC = timer.C
	}

	var err error
	select {
	case err = <-shutdownDone:
	case <-graceC:
		s.closeSessions(ctx)
		select {
		case err = <-shutdownDone:
		case <-ctx.Done():
			err = ctx.Err()
		}
	case <-ctx.Done():
		s.closeSessions(ctx)
		err = ctx.Err()
	}

	if err != nil {
		s.logger.Warn("graceful shutdown incomplete, forcing close", "err", err)
		if cerr := s.http.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
	}
	if merr := s.mcp.Close(); merr != nil {
		err = errors.Join(err, merr)
	}
	return err
}

func (s *Server) closeSessions(ctx context.Context) {
	if s.sse != nil {
		s.sse.CloseSessions()
	}
	s.streamable.CloseSessions(ctx)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	statuses := s.upstream.Status()
	healthy := 0
	for _, st := range statuses {
		if st.Healthy {
			healthy++
		}
	}

	state, code := "ok", http.StatusOK
	switch {
	case len(statuses) == 0 || healthy == 0:
		state, code = "down", http.StatusServiceUnavailable
	case healthy < len(statuses):
		state = "degraded"
	}

	s.mu.RLock()
	toolCount := len(s.tools)
	s.mu.RUnlock()

	payload := map[string]any{
		"status":            state,
		"name":              s.cfg.Server.Name,
		"version":           s.cfg.Server.Version,
		"tools":             toolCount,
		"upstreams_total":   len(statuses),
		"upstreams_healthy": healthy,
	}
	// 下游名称与版本属于内部信息，默认不暴露。
	if s.cfg.Server.HealthDetail {
		payload["upstreams"] = statuses
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}

// fingerprint 计算工具集合的内容指纹，用于判断是否需要重新注册。
func fingerprint(tools []mcp.Tool) string {
	encoded, err := json.Marshal(tools)
	if err != nil {
		// 工具定义无法序列化时退化为按名称指纹，保证不会误判为“未变化”。
		sum := sha256.New()
		for _, t := range tools {
			_, _ = sum.Write([]byte(t.Name))
		}
		return hex.EncodeToString(sum.Sum(nil))
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

// defaultBaseURL 根据监听地址推导本机可访问的 base URL，用于 SSE message 端点回传。
func defaultBaseURL(listen string) string {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return "http://127.0.0.1"
	}
	switch host {
	case "", "0.0.0.0", "::", "[::]":
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port)
}
