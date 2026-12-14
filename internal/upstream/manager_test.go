package upstream

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/client/transport"
	"github.com/mark3labs/mcp-go/mcp"

	"github.com/DimplesY/mcp-gateway/internal/config"
)

func TestNamespacedName(t *testing.T) {
	if got := NamespacedName("postgres", "query"); got != "postgres__query" {
		t.Fatalf("NamespacedName = %q, want %q", got, "postgres__query")
	}
}

func TestSplitNamespacedName(t *testing.T) {
	cases := []struct {
		name       string
		wantServer string
		wantTool   string
		wantOK     bool
	}{
		{name: "postgres__query", wantServer: "postgres", wantTool: "query", wantOK: true},
		// 下游工具名自身含 "__" 时，只按第一个分隔符切分，原始名称完整保留。
		{name: "postgres__query__v2", wantServer: "postgres", wantTool: "query__v2", wantOK: true},
		{name: "no-separator", wantOK: false},
		{name: "__leading", wantOK: false},
		{name: "trailing__", wantOK: false},
		{name: "", wantOK: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, tool, ok := SplitNamespacedName(tc.name)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}
			if server != tc.wantServer || tool != tc.wantTool {
				t.Fatalf("got (%q, %q), want (%q, %q)", server, tool, tc.wantServer, tc.wantTool)
			}
		})
	}
}

func TestSplitRoundTrip(t *testing.T) {
	server, tool, ok := SplitNamespacedName(NamespacedName("github", "create_issue"))
	if !ok || server != "github" || tool != "create_issue" {
		t.Fatalf("round trip = (%q, %q, %v)", server, tool, ok)
	}
}

func testManagerConfig() *config.Config {
	return &config.Config{
		Server: config.ServerConfig{Name: "mcp-gateway", Version: "test"},
		Timeouts: config.TimeoutConfig{
			Connect: config.Duration(time.Second),
			List:    config.Duration(time.Second),
			Call:    config.Duration(time.Second),
		},
		Upstreams: []config.UpstreamConfig{
			{Name: "a", Type: config.UpstreamStdio, Command: "true"},
		},
	}
}

func TestListToolsReportsDisconnectedUpstreams(t *testing.T) {
	m := NewManager(testManagerConfig(), slog.New(slog.DiscardHandler))

	snap := m.ListTools(context.Background())
	if len(snap.Tools) != 0 {
		t.Fatalf("tools = %d, want 0", len(snap.Tools))
	}
	if len(snap.Disconnected) != 1 || snap.Disconnected[0] != "a" {
		t.Fatalf("Disconnected = %v, want [a]", snap.Disconnected)
	}
	if !errors.Is(snap.Errors["a"], ErrNotConnected) {
		t.Fatalf("Errors[a] = %v, want ErrNotConnected", snap.Errors["a"])
	}
	if snap.FetchedAt.IsZero() {
		t.Fatal("FetchedAt must be set")
	}
}

func TestCloseWithoutConnectionsIsNoop(t *testing.T) {
	m := NewManager(testManagerConfig(), slog.New(slog.DiscardHandler))
	if err := m.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if m.Connected("a") {
		t.Fatal("upstream must not report connected")
	}
}

func TestConnectedReportsUnknownServer(t *testing.T) {
	m := NewManager(testManagerConfig(), slog.New(slog.DiscardHandler))
	if m.Connected("nope") {
		t.Fatal("unknown upstream must not report connected")
	}
}

func TestBuildChildEnv(t *testing.T) {
	t.Setenv("GATEWAY_PARENT_VAR", "parent")

	inherit := buildChildEnv(config.UpstreamConfig{Env: map[string]string{"A": "1"}})
	if !containsEnv(inherit, "GATEWAY_PARENT_VAR=parent") {
		t.Fatal("child must inherit the gateway environment by default")
	}
	if !containsEnv(inherit, "A=1") {
		t.Fatal("child must receive configured env")
	}

	disabled := false
	isolated := buildChildEnv(config.UpstreamConfig{
		Env:        map[string]string{"A": "1"},
		InheritEnv: &disabled,
	})
	if containsEnv(isolated, "GATEWAY_PARENT_VAR=parent") {
		t.Fatal("inherit_env=false must not leak the gateway environment")
	}
	if !containsEnv(isolated, "A=1") {
		t.Fatal("isolated env must keep configured variables")
	}
	// PATH / HOME 必须保留，否则 npx 之类的子进程无法启动。
	for _, key := range []string{"PATH=", "HOME="} {
		found := false
		for _, kv := range isolated {
			if strings.HasPrefix(kv, key) {
				found = true
			}
		}
		if !found {
			t.Fatalf("isolated env = %v, want it to keep %s", isolated, key)
		}
	}
}

func TestBackoffIsBounded(t *testing.T) {
	base := time.Second
	if got := backoff(base, 1); got != base {
		t.Fatalf("backoff(1) = %s, want %s", got, base)
	}
	if got := backoff(base, 3); got != 4*base {
		t.Fatalf("backoff(3) = %s, want %s", got, 4*base)
	}
	if got := backoff(base, 100); got != 128*base {
		t.Fatalf("backoff(100) = %s, want %s (attempt is capped)", got, 128*base)
	}
	if got := backoff(10*time.Second, 100); got != 5*time.Minute {
		t.Fatalf("backoff with a large base = %s, want the 5m cap", got)
	}
}

func TestSweepProcessGroupIgnoresInvalidPID(t *testing.T) {
	if err := sweepProcessGroup(0); err != nil {
		t.Fatalf("sweepProcessGroup(0) = %v, want nil", err)
	}
}

func containsEnv(env []string, want string) bool {
	for _, kv := range env {
		if kv == want {
			return true
		}
	}
	return false
}

func TestFailureClassification(t *testing.T) {
	appErr := mcp.ErrInvalidParams
	if isTransportFailure(appErr) {
		t.Fatal("JSON-RPC application errors must not count as transport failures")
	}
	if isTransportFailure(context.DeadlineExceeded) || isTransportFailure(context.Canceled) {
		t.Fatal("timeouts and cancellations must not count as transport failures")
	}
	if !isTransportFailure(transport.NewError(io.EOF)) {
		t.Fatal("transport errors must count as transport failures")
	}
	if !isTransportFailure(transport.ErrTransportClosed) {
		t.Fatal("closed transport must count as a transport failure")
	}
	// tools/list 超时视为异常信号
	if !isListFailure(context.DeadlineExceeded) {
		t.Fatal("a tools/list timeout must count as a list failure")
	}
	if isListFailure(context.Canceled) {
		t.Fatal("cancellation must not count as a list failure")
	}
	if isListFailure(appErr) {
		t.Fatal("application errors must not count as list failures")
	}
}

func TestHealthRequiresConsecutiveTransportFailures(t *testing.T) {
	m := NewManager(testManagerConfig(), slog.New(slog.DiscardHandler))
	conn := m.lookup("a")
	if conn == nil {
		t.Fatal("upstream a must exist")
	}

	// 应用错误只记录，不翻转健康状态。
	m.recordFailure("a", mcp.ErrInvalidParams, false)
	m.recordFailure("a", mcp.ErrInvalidParams, false)
	if conn.unhealthy {
		t.Fatal("application errors must not mark the upstream unhealthy")
	}

	// 连续三次传输故障才标记为不健康。
	for i := 0; i < unhealthyThreshold; i++ {
		m.recordFailure("a", transport.ErrTransportClosed, true)
	}
	if !conn.unhealthy {
		t.Fatalf("upstream must be unhealthy after %d transport failures", unhealthyThreshold)
	}

	// 一次成功即恢复。
	m.recordSuccess("a")
	if conn.unhealthy || conn.transportFailures != 0 {
		t.Fatal("a successful call must clear the unhealthy state")
	}
}

func TestNotifyToolsChangedIsNonBlocking(t *testing.T) {
	m := NewManager(testManagerConfig(), slog.New(slog.DiscardHandler))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			m.notifyToolsChanged()
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("notifyToolsChanged must never block")
	}
	if len(m.toolsChanged) != 1 {
		t.Fatalf("pending signals = %d, want 1 (signals must coalesce)", len(m.toolsChanged))
	}
}

func TestHTTPStatusClassification(t *testing.T) {
	// 4xx：凭据/配置问题，绝不能触发重连。
	clientErrors := []error{
		transport.NewError(errors.New("request failed with status 401: unauthorized")),
		transport.NewError(errors.New("request failed with status 429: slow down")),
		transport.NewError(errors.New("unexpected status 404")),
		transport.NewError(errors.New("unexpected status code: 403")),
		&transport.AuthorizationRequiredError{},
		&transport.OAuthAuthorizationRequiredError{},
		transport.ErrLegacySSEServer,
	}
	for _, err := range clientErrors {
		if class, ok := httpStatusClass(err); !ok || class != 4 {
			t.Fatalf("httpStatusClass(%v) = (%d, %v), want (4, true)", err, class, ok)
		}
		if isTransportFailure(err) {
			t.Fatalf("4xx must not count as a transport failure: %v", err)
		}
		if isListFailure(err) {
			t.Fatalf("4xx must not count as a list failure: %v", err)
		}
	}

	// 5xx：服务端异常，应当计为故障。
	serverErr := transport.NewError(errors.New("request failed with status 503: unavailable"))
	if class, ok := httpStatusClass(serverErr); !ok || class != 5 {
		t.Fatalf("httpStatusClass(503) = (%d, %v), want (5, true)", class, ok)
	}
	if !isTransportFailure(serverErr) || !isListFailure(serverErr) {
		t.Fatal("5xx must count as a failure")
	}

	// 普通文本里的 "5xx" 不应被误判为状态码。
	plain := errors.New("downstream returned 5xx twice")
	if _, ok := httpStatusClass(plain); ok {
		t.Fatal("plain text mentioning 5xx must not be classified as an HTTP status")
	}
}

func TestSweepProcessGroupSkipsDeadGroup(t *testing.T) {
	// 不存在的进程组不应触发任何信号，也不应报错。
	if err := sweepProcessGroup(1 << 30); err != nil {
		t.Fatalf("sweepProcessGroup on a dead group = %v, want nil", err)
	}
}

func TestBackgroundPanicIsRecovered(t *testing.T) {
	m := NewManager(testManagerConfig(), slog.New(slog.DiscardHandler))

	var calls int32
	m.SetOnToolsChanged(func() {
		atomic.AddInt32(&calls, 1)
		panic("boom")
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.Run(ctx)
	}()

	m.notifyToolsChanged()
	time.Sleep(80 * time.Millisecond)
	m.notifyToolsChanged()
	time.Sleep(80 * time.Millisecond)

	cancel()
	<-done

	if got := atomic.LoadInt32(&calls); got < 2 {
		t.Fatalf("callback calls = %d, want >= 2 (the loop must survive a panic)", got)
	}
}

func TestMisconfiguredUpstreamIsTracked(t *testing.T) {
	m := NewManager(testManagerConfig(), slog.New(slog.DiscardHandler))

	authErr := &transport.AuthorizationRequiredError{}
	for i := 0; i < unhealthyThreshold; i++ {
		m.noteStatusError("a", authErr)
	}

	var status Status
	for _, st := range m.Status() {
		if st.Name == "a" {
			status = st
		}
	}
	if !status.Misconfigured {
		t.Fatalf("status = %+v, want Misconfigured=true after %d client errors", status, unhealthyThreshold)
	}
	if status.Healthy {
		t.Fatal("a misconfigured upstream must not report healthy")
	}

	m.recordSuccess("a")
	for _, st := range m.Status() {
		if st.Name == "a" && st.Misconfigured {
			t.Fatal("a successful call must clear the misconfigured flag")
		}
	}
}

func TestClientErrorsDoNotCountAsTransportFailures(t *testing.T) {
	m := NewManager(testManagerConfig(), slog.New(slog.DiscardHandler))
	conn := m.lookup("a")

	for i := 0; i < 5; i++ {
		m.noteStatusError("a", &transport.AuthorizationRequiredError{})
		m.recordFailure("a", &transport.AuthorizationRequiredError{}, isTransportFailure(&transport.AuthorizationRequiredError{}))
	}
	if conn.unhealthy {
		t.Fatal("client errors must never flip the transport-health flag")
	}
	if !conn.misconfigured {
		t.Fatal("client errors must be tracked as misconfiguration")
	}
}

// panicStartTransport 的 Start 会 panic，用于验证 connect 的 panic 收尾。
type panicStartTransport struct{}

func (panicStartTransport) Start(context.Context) error { panic("boom") }

func (panicStartTransport) SendRequest(context.Context, transport.JSONRPCRequest) (*transport.JSONRPCResponse, error) {
	return nil, errors.New("unused")
}

func (panicStartTransport) SendNotification(context.Context, mcp.JSONRPCNotification) error {
	return nil
}

func (panicStartTransport) SetNotificationHandler(func(mcp.JSONRPCNotification)) {}

func (panicStartTransport) Close() error { return nil }

func (panicStartTransport) GetSessionId() string { return "" }

func TestConnectPanicBecomesError(t *testing.T) {
	m := NewManager(testManagerConfig(), slog.New(slog.DiscardHandler))
	m.newTransportFn = func(*Conn) (transport.Interface, *cmdCapture, error) {
		return panicStartTransport{}, &cmdCapture{}, nil
	}

	conn := m.lookup("a")
	err := m.connect(context.Background(), context.Background(), conn)
	if err == nil {
		t.Fatal("connect must return an error when the transport panics")
	}
	if !strings.Contains(err.Error(), "panic") {
		t.Fatalf("error = %v, want it to mention the panic", err)
	}

	conn.mu.Lock()
	client := conn.client
	conn.mu.Unlock()
	if client != nil {
		t.Fatal("a panicking connect must not leave a client behind")
	}
}
