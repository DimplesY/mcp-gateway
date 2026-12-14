// Package upstream 负责下游 MCP Server 的连接池：统一封装 stdio / http / sse 三种传输，
// 完成 initialize 握手，以 errgroup 并发聚合 tools/list，并提供健康跟踪、后台重连与
// “局部失败降级”的资源回收。
package upstream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"regexp"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/client/transport"
	"github.com/mark3labs/mcp-go/mcp"
	"golang.org/x/sync/errgroup"

	"github.com/DimplesY/mcp-gateway/internal/config"
)

// 路由错误，供上层区分“配置里没有这个下游”和“下游未连接”。
var (
	ErrUnknownServer = errors.New("unknown upstream server")
	ErrNotConnected  = errors.New("upstream server is not connected")
)

// ErrTaskUnsupported 表示网关不支持 task 增强型调用。
var ErrTaskUnsupported = errors.New("task-augmented tool calls are not supported by the gateway")

// unhealthyThreshold 是连续多少次传输层故障才把下游标记为不健康。
// 单次业务错误、单次慢调用不应该触发 503 或重连。
const unhealthyThreshold = 3

// NamespacedName 生成对外暴露的聚合工具名：<server>__<tool>。
func NamespacedName(server, tool string) string {
	return server + config.NamespaceSeparator + tool
}

// SplitNamespacedName 按第一个 "__" 切分聚合工具名，还原下游原始工具名。
// 由于配置校验禁止下游名称包含 "__"，按第一个分隔符切分即可保证还原正确，
// 即使下游工具名自身包含 "__"（例如 postgres__query__v2）也不会被破坏。
func SplitNamespacedName(name string) (server, tool string, ok bool) {
	idx := strings.Index(name, config.NamespaceSeparator)
	if idx <= 0 {
		return "", "", false
	}
	server = name[:idx]
	tool = name[idx+len(config.NamespaceSeparator):]
	if tool == "" {
		return "", "", false
	}
	return server, tool, true
}

// Tool 描述一个聚合后的工具。
type Tool struct {
	// Server 是下游名称。
	Server string
	// OriginalName 是下游暴露的原始工具名（不含命名空间前缀）。
	OriginalName string
	// Tool 是对外暴露的工具定义，Name 已加上 <server>__ 前缀。
	Tool mcp.Tool
}

// Snapshot 是一次 tools/list 聚合的结果。
type Snapshot struct {
	// Tools 是所有成功下游的工具合集，按名称稳定排序。
	Tools []Tool
	// Errors 记录失败、超时或未连接的下游，键为下游名称。
	Errors map[string]error
	// Disconnected 列出当前没有建立连接的下游。
	Disconnected []string
	// FetchedAt 是聚合完成时间。
	FetchedAt time.Time
}

// Status 描述单个下游的连接状态，用于健康检查与可观测性。
type Status struct {
	Name            string `json:"name"`
	Type            string `json:"type"`
	Connected       bool   `json:"connected"`
	Healthy         bool   `json:"healthy"`
	Misconfigured   bool   `json:"misconfigured,omitempty"`
	ServerName      string `json:"server_name,omitempty"`
	ServerVersion   string `json:"server_version,omitempty"`
	ProtocolVersion string `json:"protocol_version,omitempty"`
	LastError       string `json:"last_error,omitempty"`
	LastErrorAt     string `json:"last_error_at,omitempty"`
}

// Conn 表示一个下游连接。
type Conn struct {
	name        string
	cfg         config.UpstreamConfig
	callTimeout time.Duration

	mu                sync.Mutex
	client            *client.Client
	serverInfo        mcp.Implementation
	protocolVersion   string
	pid               int // stdio 子进程所在进程组 ID，0 表示不适用
	stderr            *logWriter
	transportFailures int
	unhealthy         bool
	// statusFailures / misconfigured 记录 HTTP 4xx 这类「配置/凭据错误」：
	// 它们不该触发重连，但必须让 /healthz 可见，否则永久 401 的下游会一直显示健康。
	statusFailures int
	misconfigured  bool
	lastErr        error
	lastErrAt      time.Time
	failures       int // 连续重连失败次数（用于退避）
	nextRetry      time.Time
}

// connRef 是某个下游连接的只读快照：拿到它之后即可在锁外安全使用，
// 避免关闭 / 重连阶段修改 Conn.client 与并发调用之间产生数据竞争。
type connRef struct {
	name        string
	client      *client.Client
	callTimeout time.Duration
	pid         int
}

// Manager 是下游连接池。
type Manager struct {
	logger            *slog.Logger
	clientInfo        mcp.Implementation
	connectTimeout    time.Duration
	listTimeout       time.Duration
	reconnectInterval time.Duration
	stderrLevel       slog.Level

	mu    sync.RWMutex
	conns map[string]*Conn
	order []string

	// toolsChanged 是下游 list_changed 通知的合并信号（容量 1，天然去重）。
	toolsChanged   chan struct{}
	onToolsChanged atomic.Pointer[func()]
	closed         atomic.Bool

	// writeMu 让“连接写回”与关闭流程互斥：connect 在读锁下复查 closed 并写回，
	// Close 在写锁下置位 closed，因此 closed=true 之后不可能再有新连接写入，
	// 一轮清扫即可覆盖全部连接。
	writeMu sync.RWMutex

	// newTransportFn 是创建传输层的接缝，测试可覆盖以注入异常传输。
	newTransportFn func(*Conn) (transport.Interface, *cmdCapture, error)
}

// NewManager 根据配置构造连接池（此时尚未建立任何连接）。
func NewManager(cfg *config.Config, logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	m := &Manager{
		logger: logger,
		clientInfo: mcp.Implementation{
			Name:    cfg.Server.Name,
			Version: cfg.Server.Version,
		},
		connectTimeout:    cfg.Timeouts.Connect.Std(),
		listTimeout:       cfg.Timeouts.List.Std(),
		reconnectInterval: cfg.Timeouts.ReconnectInterval(),
		stderrLevel:       parseLevel(cfg.Log.UpstreamStderrLevel, slog.LevelWarn),
		conns:             make(map[string]*Conn),
		toolsChanged:      make(chan struct{}, 1),
	}
	m.newTransportFn = m.newTransport

	for _, u := range cfg.EnabledUpstreams() {
		callTimeout := cfg.Timeouts.Call.Std()
		if u.CallTimeout > 0 {
			callTimeout = u.CallTimeout.Std()
		}
		m.conns[u.Name] = &Conn{name: u.Name, cfg: u, callTimeout: callTimeout}
		m.order = append(m.order, u.Name)
	}
	return m
}

// SetOnToolsChanged 注册“下游工具列表可能已变化”的回调。
// 回调由 Run 启动的后台协程调用，**不会**在下游传输的读循环里同步执行。
func (m *Manager) SetOnToolsChanged(fn func()) {
	if fn == nil {
		return
	}
	m.onToolsChanged.Store(&fn)
}

// notifyToolsChanged 只投递信号，绝不阻塞调用方：
// mcp-go 在传输读循环里内联分发通知，若在此同步聚合工具列表，
// 会把该下游的响应读循环卡死（自锁到超时）。
func (m *Manager) notifyToolsChanged() {
	select {
	case m.toolsChanged <- struct{}{}:
	default: // 已有待处理信号，丢弃即可（天然合并）
	}
}

// Run 启动后台协程（消费 list_changed 信号 + 周期重连），直到 ctx 取消后返回。
// 关闭前应先取消 ctx 并等待 Run 返回，避免与 Close 竞态。
func (m *Manager) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		m.consumeToolsChanged(ctx)
	}()
	go func() {
		defer wg.Done()
		m.maintain(ctx)
	}()
	<-ctx.Done()
	wg.Wait()
}

// safeRun 执行 fn 并兜住 panic：后台协程不在 mcp-go 的 WithRecovery 覆盖范围内，
// 未捕获的 panic 会直接终止整个进程。
func (m *Manager) safeRun(where string, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			m.logger.Error("panic recovered in background loop",
				"where", where, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	fn()
}

func (m *Manager) consumeToolsChanged(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.toolsChanged:
			// 关闭时可能与信号同时就绪，先确认上下文仍然有效。
			if ctx.Err() != nil {
				return
			}
			if fn := m.onToolsChanged.Load(); fn != nil {
				m.safeRun("tools-changed callback", func() { (*fn)() })
			}
		}
	}
}

// ConnectAll 并发连接所有下游并完成 initialize 握手。
// 单个下游失败只记录 Warn 日志并计入 failed，绝不影响其它下游与网关启动。
//
// startCtx 的生命周期必须覆盖整个网关运行期——stdio 传输内部使用
// exec.CommandContext(startCtx, ...)，ctx 取消会直接终止子进程；
// handshakeCtx 只用于握手，可以带超时。
func (m *Manager) ConnectAll(startCtx, handshakeCtx context.Context) (connected int, failed []string) {
	var mu sync.Mutex

	g, gctx := errgroup.WithContext(handshakeCtx)
	for _, conn := range m.allConns() {
		g.Go(func() error {
			if err := m.connect(startCtx, gctx, conn); err != nil {
				m.logger.Warn("upstream connect failed, its tools will be unavailable",
					"server", conn.name, "type", conn.cfg.Type, "err", err)
				mu.Lock()
				failed = append(failed, conn.name)
				mu.Unlock()
				return nil // 局部失败降级：不向 errgroup 返回错误
			}
			conn.mu.Lock()
			info, protocol := conn.serverInfo, conn.protocolVersion
			conn.mu.Unlock()
			m.logger.Info("upstream connected",
				"server", conn.name,
				"type", conn.cfg.Type,
				"downstream", info.Name,
				"downstream_version", info.Version,
				"protocol", protocol)
			mu.Lock()
			connected++
			mu.Unlock()
			return nil
		})
	}
	_ = g.Wait()

	sort.Strings(failed)
	return connected, failed
}

func (m *Manager) connect(startCtx, handshakeCtx context.Context, conn *Conn) (err error) {
	// 先清空旧状态：避免失败路径上残留已关闭的 client 与已回收的 pgid。
	conn.mu.Lock()
	oldStderr := conn.stderr
	conn.client = nil
	conn.pid = 0
	conn.stderr = nil
	conn.mu.Unlock()
	// 日志写入可能阻塞，必须在锁外执行，否则会连带卡住 ref()/Status()/健康检查。
	if oldStderr != nil {
		oldStderr.Flush()
	}

	var (
		cli     *client.Client
		capture *cmdCapture
	)

	// 统一收尾：任何失败路径（包括 panic）都要关闭连接并清扫进程组，
	// 否则 stdio 子进程与孙进程会泄漏。
	defer func() {
		if r := recover(); r != nil {
			m.logger.Error("panic during connect",
				"server", conn.name, "panic", r, "stack", string(debug.Stack()))
			err = fmt.Errorf("panic during connect: %v", r)
		}
		if err == nil || cli == nil {
			return
		}
		if cerr := cli.Close(); cerr != nil {
			m.logger.Debug("close upstream after failed connect", "server", conn.name, "err", cerr)
		}
		if capture != nil {
			if pid := capture.pid(); pid > 0 {
				if perr := sweepProcessGroup(pid); perr != nil {
					m.logger.Debug("sweep process group after failed connect", "server", conn.name, "err", perr)
				}
			}
		}
	}()

	tr, cap, trErr := m.newTransportFn(conn)
	if trErr != nil {
		return trErr
	}
	capture = cap

	// 刻意不注册 elicitation / sampling 处理器：mcp-go 只要看到处理器非 nil
	// 就会在 initialize 时声明这两项能力，下游会先尝试再失败，比不声明更糟。
	cli = client.NewClient(tr)

	// Start 可能阻塞（尤其 SSE 传输要同步建立 HTTP 连接），
	// 因此异步执行并施加外部超时，保证网关一定能进入监听状态。
	startErr := make(chan error, 1)
	go func() {
		// panic 必须在这个 goroutine 内就地拦下：外层 connect 的 defer 恢复不到这里。
		defer func() {
			if r := recover(); r != nil {
				m.logger.Error("panic during transport start",
					"server", conn.name, "panic", r, "stack", string(debug.Stack()))
				startErr <- fmt.Errorf("panic during start: %v", r)
			}
		}()
		startErr <- cli.Start(startCtx)
	}()

	select {
	case sErr := <-startErr:
		if sErr != nil {
			return fmt.Errorf("start transport: %w", sErr)
		}
	case <-time.After(m.connectTimeout):
		return fmt.Errorf("start transport: timeout after %s", m.connectTimeout)
	case <-handshakeCtx.Done():
		return fmt.Errorf("start transport: %w", handshakeCtx.Err())
	}

	initCtx, cancel := context.WithTimeout(handshakeCtx, m.connectTimeout)
	defer cancel()

	result, initErr := cli.Initialize(initCtx, mcp.InitializeRequest{
		Params: mcp.InitializeParams{
			ProtocolVersion: mcp.LATEST_PROTOCOL_VERSION,
			Capabilities:    mcp.ClientCapabilities{},
			ClientInfo:      m.clientInfo,
		},
	})
	if initErr != nil {
		return fmt.Errorf("initialize: %w", initErr)
	}

	// 下游主动通知工具列表变化时，只投递信号，由后台协程异步刷新。
	cli.OnNotification(func(n mcp.JSONRPCNotification) {
		if n.Method == string(mcp.MethodNotificationToolsListChanged) {
			m.logger.Debug("upstream reported tools/list_changed", "server", conn.name)
			m.notifyToolsChanged()
		}
	})

	// 读锁只覆盖「复查 closed + 写回」这一小段，避免 Close 被长时间阻塞；
	// 收尾（cli.Close + 进程组清扫）由 defer 在解锁之后执行。
	m.writeMu.RLock()
	closed := m.closed.Load()
	if !closed {
		conn.mu.Lock()
		conn.client = cli
		conn.serverInfo = result.ServerInfo
		conn.protocolVersion = result.ProtocolVersion
		conn.pid = capture.pid()
		conn.transportFailures = 0
		conn.unhealthy = false
		conn.statusFailures = 0
		conn.misconfigured = false
		conn.lastErr = nil
		conn.lastErrAt = time.Time{}
		conn.failures = 0
		conn.nextRetry = time.Time{}
		conn.mu.Unlock()
	}
	m.writeMu.RUnlock()

	if closed {
		return errors.New("manager is closed")
	}
	return nil
}

// newTransport 为下游创建传输层；返回的 capture 用于读取 stdio 子进程的进程组 ID。
func (m *Manager) newTransport(conn *Conn) (transport.Interface, *cmdCapture, error) {
	switch conn.cfg.Type {
	case config.UpstreamStdio:
		capture := &cmdCapture{}
		env := buildChildEnv(conn.cfg)
		stderr := &logWriter{
			logger: m.logger,
			server: conn.name,
			level:  m.stderrLevel,
		}
		conn.mu.Lock()
		conn.stderr = stderr
		conn.mu.Unlock()

		opts := []transport.StdioOption{
			transport.WithCommandLogger(m.logger),
			transport.WithCommandStderrWriter(stderr),
			transport.WithCommandFunc(func(ctx context.Context, command string, _ []string, args []string) (*exec.Cmd, error) {
				cmd := exec.CommandContext(ctx, command, args...)
				cmd.Env = env
				configureProcessGroup(cmd)
				setParentDeathSignal(cmd)
				if processGroupSupported {
					// 根上下文取消时，按进程组回收，避免孙进程残留。
					cmd.Cancel = func() error { return killProcessGroup(cmd.Process.Pid) }
					cmd.WaitDelay = 5 * time.Second
				}
				capture.set(cmd)
				return cmd, nil
			}),
		}
		return transport.NewStdioWithOptions(conn.cfg.Command, nil, conn.cfg.Args, opts...), capture, nil

	case config.UpstreamHTTP:
		opts := []transport.StreamableHTTPCOption{transport.WithHTTPLogger(m.logger)}
		if len(conn.cfg.Headers) > 0 {
			opts = append(opts, transport.WithHTTPHeaders(conn.cfg.Headers))
		}
		tr, err := transport.NewStreamableHTTP(conn.cfg.URL, opts...)
		if err != nil {
			return nil, nil, fmt.Errorf("create streamable http transport: %w", err)
		}
		return tr, &cmdCapture{}, nil

	case config.UpstreamSSE:
		opts := []transport.ClientOption{transport.WithSSELogger(m.logger)}
		if len(conn.cfg.Headers) > 0 {
			opts = append(opts, transport.WithHeaders(conn.cfg.Headers))
		}
		tr, err := transport.NewSSE(conn.cfg.URL, opts...)
		if err != nil {
			return nil, nil, fmt.Errorf("create sse transport: %w", err)
		}
		return tr, &cmdCapture{}, nil

	default:
		return nil, nil, fmt.Errorf("unsupported upstream type %q", conn.cfg.Type)
	}
}

// cmdCapture 记录 stdio 传输实际拉起的 exec.Cmd，用于取进程组 ID。
type cmdCapture struct {
	mu  sync.Mutex
	cmd *exec.Cmd
}

func (c *cmdCapture) set(cmd *exec.Cmd) {
	c.mu.Lock()
	c.cmd = cmd
	c.mu.Unlock()
}

func (c *cmdCapture) pid() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cmd == nil || c.cmd.Process == nil {
		return 0
	}
	return c.cmd.Process.Pid
}

// buildChildEnv 构造 stdio 子进程环境：默认继承网关环境并覆盖 Env；
// inherit_env=false 时只保留 Env 以及 PATH / HOME（否则 npx 之类会直接失败）。
func buildChildEnv(cfg config.UpstreamConfig) []string {
	overrides := make([]string, 0, len(cfg.Env))
	for k, v := range cfg.Env {
		overrides = append(overrides, k+"="+v)
	}
	sort.Strings(overrides) // 稳定顺序，便于复现

	if cfg.InheritEnvEnabled() {
		return append(os.Environ(), overrides...)
	}

	base := make([]string, 0, 2+len(overrides))
	for _, key := range []string{"PATH", "HOME"} {
		if v, ok := os.LookupEnv(key); ok {
			base = append(base, key+"="+v)
		}
	}
	return append(base, overrides...)
}

// ListTools 使用 errgroup 并发拉取所有下游的工具列表，并为工具名加上
// <server>__ 命名空间前缀。单个下游失败或超过 listTimeout 只记录 Warn 并跳过，
// 永远不会让整个聚合失败；未连接的下游会记入 Errors / Disconnected。
func (m *Manager) ListTools(ctx context.Context) *Snapshot {
	snap := &Snapshot{Errors: make(map[string]error)}

	var mu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)

	for _, conn := range m.allConns() {
		ref, err := m.ref(conn.name)
		if err != nil {
			// 汇总告警由网关层统一输出，这里只留细节。
			m.logger.Debug("upstream unavailable, skipping", "server", conn.name, "err", err)
			mu.Lock()
			snap.Errors[conn.name] = err
			snap.Disconnected = append(snap.Disconnected, conn.name)
			mu.Unlock()
			continue
		}

		g.Go(func() error {
			listCtx, cancel := context.WithTimeout(gctx, m.listTimeout)
			defer cancel()

			result, err := ref.client.ListTools(listCtx, mcp.ListToolsRequest{})
			if err != nil {
				m.logger.Warn("tools/list failed, skipping upstream",
					"server", ref.name, "timeout", m.listTimeout, "err", err)
				m.noteStatusError(ref.name, err)
				m.recordFailure(ref.name, err, isListFailure(err))
				mu.Lock()
				snap.Errors[ref.name] = err
				mu.Unlock()
				return nil // 降级：跳过该下游，继续聚合其它下游
			}

			tools := make([]Tool, 0, len(result.Tools))
			seen := make(map[string]struct{}, len(result.Tools))
			for _, t := range result.Tools {
				original := t.Name
				if original == "" {
					m.logger.Warn("upstream returned a tool with empty name, skipping",
						"server", ref.name)
					continue
				}
				namespaced := NamespacedName(ref.name, original)
				if _, dup := seen[namespaced]; dup {
					m.logger.Warn("upstream returned duplicate tool name, keeping the first one",
						"server", ref.name, "tool", original)
					continue
				}
				seen[namespaced] = struct{}{}

				t.Name = namespaced // 仅改写名称，其余定义（schema/注解）原样透传
				tools = append(tools, Tool{Server: ref.name, OriginalName: original, Tool: t})
			}

			m.recordSuccess(ref.name)
			mu.Lock()
			snap.Tools = append(snap.Tools, tools...)
			mu.Unlock()
			m.logger.Debug("tools/list ok", "server", ref.name, "tools", len(tools))
			return nil
		})
	}
	_ = g.Wait()

	sort.Slice(snap.Tools, func(i, j int) bool {
		return snap.Tools[i].Tool.Name < snap.Tools[j].Tool.Name
	})
	sort.Strings(snap.Disconnected)
	snap.FetchedAt = time.Now()
	return snap
}

// CallTool 把一次 tools/call 转发给指定下游，工具名使用下游的原始名称，
// 并保留上游客户端传入的 Arguments（原始 JSON，大整数不丢精度）。
func (m *Manager) CallTool(ctx context.Context, serverName, toolName string, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	ref, err := m.ref(serverName)
	if err != nil {
		return nil, err
	}
	if req.Params.Task != nil {
		// 网关不实现任务生命周期管理，显式拒绝而不是把 task 参数静默降级成普通调用。
		return nil, ErrTaskUnsupported
	}

	callCtx, cancel := context.WithTimeout(ctx, ref.callTimeout)
	defer cancel()

	out := mcp.CallToolRequest{}
	out.Params.Name = toolName
	// GetRawArguments 在请求来自 JSON-RPC 时返回 json.RawMessage，转发时按原样序列化。
	out.Params.Arguments = req.GetRawArguments()
	out.Params.Meta = req.Params.Meta
	out.Params.MultiRoundTripParams = req.Params.MultiRoundTripParams

	result, err := ref.client.CallTool(callCtx, out)
	if err != nil {
		// 单次超时/取消与下游返回的 JSON-RPC 应用错误都不代表连接坏了，
		// 只有真正的传输层故障才计入健康统计。
		timedOut := callCtx.Err() != nil
		m.noteStatusError(serverName, err)
		m.recordFailure(serverName, err, !timedOut && isTransportFailure(err))
		if errors.Is(callCtx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("upstream %q tool %q timed out after %s: %w",
				serverName, toolName, ref.callTimeout, err)
		}
		return nil, fmt.Errorf("upstream %q tool %q: %w", serverName, toolName, err)
	}
	m.recordSuccess(serverName)
	return result, nil
}

// httpStatusClass 识别错误是否属于某个 HTTP 状态码类别（4 或 5）。
//
// 优先按类型判断（mcp-go 对 401 有专门的错误类型），再退回文本匹配：
// 真实文本形态有 "request failed with status 401: ..."、"unexpected status 404"、
// "unexpected status code: 403" 等多种。
func httpStatusClass(err error) (int, bool) {
	if err == nil {
		return 0, false
	}

	var authErr *transport.AuthorizationRequiredError
	var oauthErr *transport.OAuthAuthorizationRequiredError
	if errors.As(err, &authErr) || errors.As(err, &oauthErr) ||
		errors.Is(err, transport.ErrAuthorizationRequired) ||
		errors.Is(err, transport.ErrOAuthAuthorizationRequired) {
		return 4, true
	}
	if errors.Is(err, transport.ErrLegacySSEServer) {
		return 4, true
	}

	if m := statusCodeRe.FindStringSubmatch(err.Error()); m != nil {
		if code, convErr := strconv.Atoi(m[1]); convErr == nil {
			return code / 100, true
		}
	}
	return 0, false
}

// statusCodeRe 覆盖 "status 401" / "status code: 403" / "unexpected status 404"。
// 刻意不使用 "\b([45])xx\b" 这类兜底：它会把普通错误文本里的 "5xx" 误判成状态码。
var statusCodeRe = regexp.MustCompile(`(?i)\bstatus(?:\s+code)?\s*:?\s*(\d{3})\b`)

// isTransportFailure 判断错误是否代表连接本身出了问题。
// JSON-RPC 应用错误（mcp 哨兵错误）、单次超时与取消、HTTP 4xx（凭据/配置问题）
// 都不算——对 4xx 重连只会陷入无意义的循环。
func isTransportFailure(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	if class, ok := httpStatusClass(err); ok && class == 4 {
		return false
	}
	var te *transport.Error
	if errors.As(err, &te) {
		return true
	}
	return errors.Is(err, transport.ErrTransportClosed) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, net.ErrClosed)
}

// isListFailure 在传输故障之外，把 tools/list 超时也算作故障信号：
// 工具列表应当很快返回，5s 拉不到通常意味着连接已经不可用。
func isListFailure(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if class, ok := httpStatusClass(err); ok && class == 4 {
		return false // 凭据/配置问题，重连没有意义
	}
	if isTransportFailure(err) {
		return true
	}
	return errors.Is(err, context.DeadlineExceeded)
}

// noteStatusError 处理 HTTP 4xx：这类错误通常是凭据或 URL 配错，重连没有意义，
// 但必须让 /healthz 可见（连续达到阈值后标记为 misconfigured）。
// 为避免噪音，逐次只打 Debug，状态翻转时打一条 Warn。
func (m *Manager) noteStatusError(name string, err error) {
	class, ok := httpStatusClass(err)
	if !ok || class != 4 {
		return
	}

	conn := m.lookup(name)
	if conn == nil {
		return
	}

	conn.mu.Lock()
	conn.statusFailures++
	conn.lastErr = err
	conn.lastErrAt = time.Now()
	flipped := false
	if conn.statusFailures >= unhealthyThreshold && !conn.misconfigured {
		conn.misconfigured = true
		flipped = true
	}
	failures := conn.statusFailures
	conn.mu.Unlock()

	if flipped {
		m.logger.Warn("upstream keeps returning client errors, marking it misconfigured (check credentials/URL)",
			"server", name, "consecutive", failures, "err", err)
		return
	}
	m.logger.Debug("upstream returned a client error", "server", name, "consecutive", failures, "err", err)
}

func (m *Manager) recordFailure(name string, err error, counts bool) {
	conn := m.lookup(name)
	if conn == nil {
		return
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()

	conn.lastErr = err
	conn.lastErrAt = time.Now()
	if !counts {
		return
	}
	conn.transportFailures++
	if conn.transportFailures >= unhealthyThreshold {
		conn.unhealthy = true
	}
}

func (m *Manager) recordSuccess(name string) {
	conn := m.lookup(name)
	if conn == nil {
		return
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()

	conn.transportFailures = 0
	conn.unhealthy = false
	conn.statusFailures = 0
	conn.misconfigured = false
	conn.lastErr = nil
	conn.lastErrAt = time.Time{}
}

func (m *Manager) maintain(ctx context.Context) {
	if m.reconnectInterval <= 0 {
		return
	}
	ticker := time.NewTicker(m.reconnectInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.safeRun("reconnect tick", func() { m.reconnectFailed(ctx) })
		}
	}
}

func (m *Manager) reconnectFailed(ctx context.Context) {
	if m.closed.Load() {
		return
	}
	for _, conn := range m.allConns() {
		if ctx.Err() != nil || m.closed.Load() {
			return
		}

		conn.mu.Lock()
		needs := conn.client == nil || conn.unhealthy
		next := conn.nextRetry
		conn.mu.Unlock()

		// 每次循环重新取时间：重连本身可能耗时较久（N18）。
		if !needs || (!next.IsZero() && time.Now().Before(next)) {
			continue
		}

		// 先回收旧连接，并立刻清空引用，避免 ref() 返回已关闭的 client、
		// 或后续对陈旧 pgid 二次清扫（N5）。
		if ref, err := m.ref(conn.name); err == nil {
			_ = ref.client.Close()
			if ref.pid > 0 {
				sweepProcessGroup(ref.pid)
			}
		}
		conn.mu.Lock()
		conn.client = nil
		conn.pid = 0
		conn.mu.Unlock()

		// connect 内部已把 panic 转成 error 并完成收尾，这里直接使用返回值。
		connectErr := m.connect(ctx, ctx, conn)
		if connectErr != nil {
			conn.mu.Lock()
			conn.failures++
			delay := backoff(m.reconnectInterval, conn.failures)
			conn.nextRetry = time.Now().Add(delay)
			failures := conn.failures
			conn.mu.Unlock()
			m.logger.Warn("reconnect upstream failed",
				"server", conn.name, "attempt", failures, "retry_in", delay, "err", connectErr)
			continue
		}

		m.logger.Info("upstream reconnected", "server", conn.name)
		m.notifyToolsChanged()
	}
}

// backoff 返回指数退避时长：base * 2^(attempt-1)，上限 5 分钟。
func backoff(base time.Duration, attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if attempt > 8 {
		attempt = 8
	}
	delay := base * time.Duration(1<<(attempt-1))
	if max := 5 * time.Minute; delay > max {
		delay = max
	}
	return delay
}

// Close 并发关闭所有已连接的下游 Client，并在总预算 ctx 内完成。
//
// 对 stdio 下游：transport.Close() 会依次关闭 stdin、等待退出、SIGTERM、SIGKILL；
// 随后网关再对整个进程组做一次清扫，确保 npx / node 之类的孙进程也被回收。
// 所有下游都会被尝试关闭，不会因为单个失败而提前返回；关闭结束后会再扫一遍，
// 兜住关闭期间可能刚建立的连接。
func (m *Manager) Close(ctx context.Context) error {
	// 写锁下置位 closed：任何 connect 在读锁下复查时都会看到它，
	// 因此 closed=true 之后不可能再有新连接写入，一轮清扫即可覆盖全部连接。
	m.writeMu.Lock()
	m.closed.Store(true)
	m.writeMu.Unlock()

	return errors.Join(m.closeAll(ctx)...)
}

func (m *Manager) closeAll(ctx context.Context) []error {
	var (
		mu   sync.Mutex
		errs []error
	)
	g, gctx := errgroup.WithContext(ctx)

	for _, conn := range m.allConns() {
		g.Go(func() error {
			ref, err := m.ref(conn.name)
			if err != nil {
				return nil // 未连接，无需关闭
			}

			// 先在子进程仍然存活时对整个进程组发 SIGTERM：
			// 此时 pgid 一定属于我们，可避免误伤被系统复用的进程组。
			if ref.pid > 0 && processGroupSupported && processAlive(ref.pid) {
				if sigErr := terminateProcessGroup(ref.pid); sigErr != nil {
					m.logger.Debug("terminate process group", "server", conn.name, "err", sigErr)
				}
			}

			done := make(chan error, 1)
			go func() {
				defer func() {
					if r := recover(); r != nil {
						m.logger.Error("panic while closing upstream",
							"server", conn.name, "panic", r, "stack", string(debug.Stack()))
						done <- fmt.Errorf("panic while closing: %v", r)
					}
				}()
				done <- ref.client.Close()
			}()

			var closeErr error
			select {
			case closeErr = <-done:
			case <-gctx.Done():
				closeErr = gctx.Err()
			}
			// Close 之后组内可能只剩孙进程：仅在组仍存活时补一刀。
			if pgErr := sweepProcessGroup(ref.pid); pgErr != nil {
				closeErr = errors.Join(closeErr, pgErr)
			}

			conn.mu.Lock()
			conn.client = nil
			conn.pid = 0
			conn.serverInfo = mcp.Implementation{}
			conn.protocolVersion = ""
			stderr := conn.stderr
			conn.mu.Unlock()
			if stderr != nil {
				stderr.Flush()
			}

			m.logger.Info("upstream closed", "server", conn.name, "type", conn.cfg.Type)

			if closeErr != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("close upstream %q: %w", conn.name, closeErr))
				mu.Unlock()
			}
			return nil
		})
	}
	_ = g.Wait()
	return errs
}

// sweepProcessGroup 对进程组先发 SIGTERM，等待片刻后仍未退出则 SIGKILL。
func sweepProcessGroup(pid int) error {
	if pid <= 0 || !processGroupSupported {
		return nil
	}
	// 进程组 ID 在组内仍有成员时不会被系统复用；
	// 先确认组仍然存活，避免向已被复用的 pgid 发信号。
	if !processGroupAlive(pid) {
		return nil
	}
	if err := terminateProcessGroup(pid); err != nil {
		return err
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if !processGroupAlive(pid) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return killProcessGroup(pid)
}

// Connected 报告指定下游当前是否持有连接。
func (m *Manager) Connected(name string) bool {
	_, err := m.ref(name)
	return err == nil
}

// Status 返回所有下游的连接状态（按配置顺序）。
func (m *Manager) Status() []Status {
	conns := m.allConns()

	out := make([]Status, 0, len(conns))
	for _, conn := range conns {
		conn.mu.Lock()
		st := Status{
			Name:          conn.name,
			Type:          conn.cfg.Type,
			Connected:     conn.client != nil,
			Healthy:       conn.client != nil && !conn.unhealthy && !conn.misconfigured,
			Misconfigured: conn.misconfigured,
		}
		if st.Connected {
			st.ServerName = conn.serverInfo.Name
			st.ServerVersion = conn.serverInfo.Version
			st.ProtocolVersion = conn.protocolVersion
		}
		if conn.lastErr != nil {
			st.LastError = conn.lastErr.Error()
			if !conn.lastErrAt.IsZero() {
				st.LastErrorAt = conn.lastErrAt.Format(time.RFC3339)
			}
		}
		conn.mu.Unlock()
		out = append(out, st)
	}
	return out
}

func (m *Manager) allConns() []*Conn {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]*Conn, 0, len(m.order))
	for _, name := range m.order {
		if conn := m.conns[name]; conn != nil {
			out = append(out, conn)
		}
	}
	return out
}

func (m *Manager) lookup(name string) *Conn {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.conns[name]
}

func (m *Manager) ref(name string) (connRef, error) {
	conn := m.lookup(name)
	if conn == nil {
		return connRef{}, fmt.Errorf("%w: %q", ErrUnknownServer, name)
	}

	conn.mu.Lock()
	defer conn.mu.Unlock()
	if conn.client == nil {
		return connRef{}, fmt.Errorf("%w: %q", ErrNotConnected, name)
	}
	return connRef{name: conn.name, client: conn.client, callTimeout: conn.callTimeout, pid: conn.pid}, nil
}

func parseLevel(level string, fallback slog.Level) slog.Level {
	switch strings.ToLower(level) {
	case "debug":
		return slog.LevelDebug
	case "info":
		return slog.LevelInfo
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return fallback
	}
}

// logWriter 把下游子进程的 stderr 按行转成结构化日志，避免直接污染网关输出。
type logWriter struct {
	logger *slog.Logger
	server string
	level  slog.Level

	mu         sync.Mutex
	buf        []byte
	discarding bool // 超长行截断后，丢弃后续内容直到下一个换行
}

// maxStderrLineBytes 是单行日志的上限；超长时截断并明确标注，而不是整段丢弃。
const maxStderrLineBytes = 64 * 1024

func (w *logWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.buf = append(w.buf, p...)
	for {
		idx := bytes.IndexByte(w.buf, '\n')
		if idx < 0 {
			break
		}
		if w.discarding {
			w.discarding = false
			w.buf = w.buf[idx+1:]
			continue
		}
		w.flushLine(string(w.buf[:idx]), false)
		w.buf = w.buf[idx+1:]
	}
	if !w.discarding && len(w.buf) > maxStderrLineBytes {
		w.flushLine(string(w.buf[:maxStderrLineBytes]), true)
		w.buf = w.buf[:0]
		w.discarding = true
	}
	return len(p), nil
}

// Flush 输出缓冲区里尚未换行的尾部内容，应在关闭前调用。
func (w *logWriter) Flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.discarding && len(w.buf) > 0 {
		w.flushLine(string(w.buf), false)
	}
	w.buf = w.buf[:0]
}

func (w *logWriter) flushLine(line string, truncated bool) {
	line = strings.TrimSpace(line)
	if line == "" {
		return
	}
	if truncated {
		line += " …(truncated)"
	}
	w.logger.Log(context.Background(), w.level, "upstream stderr", "server", w.server, "line", line)
}
