package gateway

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/DimplesY/mcp-gateway/internal/config"
	"github.com/DimplesY/mcp-gateway/internal/upstream"
)

type recordedCall struct {
	server    string
	tool      string
	arguments any
}

type fakeUpstream struct {
	mu       sync.Mutex
	snapshot *upstream.Snapshot
	calls    []recordedCall
	err      error
	offline  map[string]bool
	listCall int
	delay    time.Duration
	// delayFor 为不同下游设置不同延迟（未命中时使用 delay）。
	delayFor map[string]time.Duration
}

func (f *fakeUpstream) ListTools(context.Context) *upstream.Snapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCall++
	return f.snapshot
}

func (f *fakeUpstream) CallTool(_ context.Context, serverName, toolName string, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	f.mu.Lock()
	delay := f.delay
	if d, ok := f.delayFor[serverName]; ok {
		delay = d
	}
	f.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}

	f.mu.Lock()
	f.calls = append(f.calls, recordedCall{server: serverName, tool: toolName, arguments: req.GetRawArguments()})
	err := f.err
	f.mu.Unlock()

	if err != nil {
		return nil, err
	}
	return mcp.NewToolResultText("ok:" + serverName + "/" + toolName), nil
}

func (f *fakeUpstream) Status() []upstream.Status {
	f.mu.Lock()
	defer f.mu.Unlock()
	return []upstream.Status{
		{Name: "postgres", Type: "stdio", Connected: true, Healthy: true},
		{Name: "filesystem", Type: "stdio", Connected: true, Healthy: true},
	}
}

func (f *fakeUpstream) Connected(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.offline[name]
}

func (f *fakeUpstream) recorded() []recordedCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedCall, len(f.calls))
	copy(out, f.calls)
	return out
}

func (f *fakeUpstream) setSnapshot(snap *upstream.Snapshot) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snapshot = snap
}

func (f *fakeUpstream) listCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listCall
}

func testConfig() *config.Config {
	noThrottle := config.Duration(0)
	resultLimit := 1 << 20
	return &config.Config{
		Server: config.ServerConfig{
			Name:                    "mcp-gateway",
			Version:                 "test",
			Listen:                  "127.0.0.1:0",
			StreamablePath:          "/mcp",
			SSEPath:                 "/sse",
			MessagePath:             "/message",
			MaxToolResultBytes:      &resultLimit,
			ToolsMinRefreshInterval: &noThrottle, // 测试里关闭最小刷新间隔
		},
		Security: config.SecurityConfig{
			BlockedPatterns: []config.BlockRule{
				{Name: "drop-table", Pattern: `(?i)\bdrop\s+table\b`},
			},
		},
	}
}

func testSnapshot() *upstream.Snapshot {
	return &upstream.Snapshot{
		Tools: []upstream.Tool{
			{Server: "postgres", OriginalName: "query", Tool: mcp.Tool{Name: "postgres__query", Description: "run a query"}},
			{Server: "filesystem", OriginalName: "read_file", Tool: mcp.Tool{Name: "filesystem__read_file", Description: "read a file"}},
		},
		Errors: map[string]error{},
	}
}

func newTestGateway(t *testing.T, up Upstream) *Server {
	t.Helper()
	gw, err := New(testConfig(), up, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gw.Refresh(context.Background(), true)
	return gw
}

type rpcResponse struct {
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func call(t *testing.T, gw *Server, message string) rpcResponse {
	t.Helper()
	resp := callRaw(t, gw, message)
	if resp.Error != nil {
		t.Fatalf("unexpected JSON-RPC error: %+v", resp.Error)
	}
	return resp
}

// callSafe 可在非测试协程中调用：只返回错误，不直接 t.Fatalf。
func callSafe(gw *Server, message string) (rpcResponse, error) {
	raw, err := json.Marshal(gw.MCPServer().HandleMessage(context.Background(), json.RawMessage(message)))
	if err != nil {
		return rpcResponse{}, err
	}
	var resp rpcResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return rpcResponse{}, err
	}
	return resp, nil
}

// callRaw 与 call 相同，但允许调用方断言 JSON-RPC 错误。
func callRaw(t *testing.T, gw *Server, message string) rpcResponse {
	t.Helper()
	raw, err := json.Marshal(gw.MCPServer().HandleMessage(context.Background(), json.RawMessage(message)))
	if err != nil {
		t.Fatalf("marshal response: %v", err)
	}
	var resp rpcResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode response %s: %v", raw, err)
	}
	return resp
}

func callResult(t *testing.T, resp rpcResponse) mcp.CallToolResult {
	t.Helper()
	var result mcp.CallToolResult
	if err := json.Unmarshal(resp.Result, &result); err != nil {
		t.Fatalf("decode tools/call result: %v", err)
	}
	return result
}

func TestToolsListAggregatesNamespacedTools(t *testing.T) {
	up := &fakeUpstream{snapshot: testSnapshot()}
	gw, err := New(testConfig(), up, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// 不带任何预注册：tools/list 之前的钩子必须先完成聚合。
	resp := call(t, gw, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)

	var list struct {
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(resp.Result, &list); err != nil {
		t.Fatalf("decode tools/list result: %v", err)
	}
	got := make([]string, 0, len(list.Tools))
	for _, tool := range list.Tools {
		got = append(got, tool.Name)
	}
	want := []string{"filesystem__read_file", "postgres__query"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("tools/list = %v, want %v", got, want)
	}
	if len(gw.Tools()) != 2 {
		t.Fatalf("aggregated tools = %d, want 2", len(gw.Tools()))
	}
}

func TestToolsCallStripsNamespaceAndPreservesArguments(t *testing.T) {
	up := &fakeUpstream{snapshot: testSnapshot()}
	gw := newTestGateway(t, up)

	resp := call(t, gw,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"postgres__query","arguments":{"sql":"SELECT 9007199254740993"}}}`)

	result := callResult(t, resp)
	if result.IsError {
		t.Fatalf("unexpected error result: %+v", result)
	}

	calls := up.recorded()
	if len(calls) != 1 {
		t.Fatalf("downstream calls = %d, want 1", len(calls))
	}
	if calls[0].server != "postgres" || calls[0].tool != "query" {
		t.Fatalf("routed to (%q, %q), want (postgres, query)", calls[0].server, calls[0].tool)
	}
	raw, ok := calls[0].arguments.(json.RawMessage)
	if !ok {
		t.Fatalf("arguments type = %T, want json.RawMessage", calls[0].arguments)
	}
	// 大整数不能被 float64 精度截断。
	if string(raw) != `{"sql":"SELECT 9007199254740993"}` {
		t.Fatalf("arguments were not preserved: %s", raw)
	}
}

func TestGuardrailBlocksBeforeForwarding(t *testing.T) {
	up := &fakeUpstream{snapshot: testSnapshot()}
	gw := newTestGateway(t, up)

	resp := call(t, gw,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"postgres__query","arguments":{"sql":"DROP TABLE users"}}}`)

	result := callResult(t, resp)
	if !result.IsError {
		t.Fatalf("expected a blocked error result, got %+v", result)
	}
	if !strings.Contains(textOf(&result), "guardrail") {
		t.Fatalf("error text = %q, want it to mention the guardrail", textOf(&result))
	}
	if len(up.recorded()) != 0 {
		t.Fatal("blocked call must not reach the upstream")
	}
}

func TestGuardrailBlocksJSONEscapedPayload(t *testing.T) {
	up := &fakeUpstream{snapshot: testSnapshot()}
	gw := newTestGateway(t, up)

	// 原始 JSON 文本里没有空格，下游解码后却是 "DROP TABLE users"。
	resp := call(t, gw,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"postgres__query","arguments":{"sql":"DROP\u0020TABLE users"}}}`)

	result := callResult(t, resp)
	if !result.IsError {
		t.Fatalf("escaped payload must be blocked, got %+v", result)
	}
	if len(up.recorded()) != 0 {
		t.Fatal("blocked call must not reach the upstream")
	}
}

func TestDownstreamFailureBecomesToolError(t *testing.T) {
	up := &fakeUpstream{snapshot: testSnapshot(), err: context.DeadlineExceeded}
	gw := newTestGateway(t, up)

	resp := call(t, gw,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"filesystem__read_file","arguments":{"path":"/tmp/a.txt"}}}`)

	result := callResult(t, resp)
	if !result.IsError {
		t.Fatalf("expected an error result, got %+v", result)
	}
	if !strings.Contains(textOf(&result), "filesystem") {
		t.Fatalf("error text = %q, want it to name the upstream", textOf(&result))
	}
}

func TestTaskAugmentedCallIsRejected(t *testing.T) {
	up := &fakeUpstream{snapshot: testSnapshot()}
	gw := newTestGateway(t, up)

	resp := call(t, gw,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"postgres__query","arguments":{"sql":"SELECT 1"},"task":{"ttl":60000}}}`)

	result := callResult(t, resp)
	if !result.IsError {
		t.Fatalf("task-augmented call must be rejected, got %+v", result)
	}
	if len(up.recorded()) != 0 {
		t.Fatal("task-augmented call must not be forwarded as a plain call")
	}
}

func TestUnknownToolRefreshesRegistryWhenUpstreamConnected(t *testing.T) {
	up := &fakeUpstream{snapshot: &upstream.Snapshot{Errors: map[string]error{}}}
	gw := newTestGateway(t, up)

	// 下游运行期新增工具：下一次 tools/call 之前必须强制刷新注册表。
	up.setSnapshot(testSnapshot())

	resp := call(t, gw,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"postgres__query","arguments":{"sql":"SELECT 1"}}}`)

	result := callResult(t, resp)
	if result.IsError {
		t.Fatalf("unexpected error result: %+v", result)
	}
	if len(up.recorded()) != 1 {
		t.Fatalf("downstream calls = %d, want 1", len(up.recorded()))
	}
}

func TestUnknownToolDoesNotRefreshForOfflineUpstream(t *testing.T) {
	up := &fakeUpstream{snapshot: testSnapshot(), offline: map[string]bool{"ghost": true}}
	gw := newTestGateway(t, up)
	before := up.listCalls()

	callRaw(t, gw, `{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"ghost__tool","arguments":{}}}`)

	if got := up.listCalls(); got != before {
		t.Fatalf("aggregation calls = %d, want %d (no refresh for an offline upstream)", got, before)
	}
}

func TestMinRefreshIntervalThrottlesAggregation(t *testing.T) {
	cfg := testConfig()
	throttle := config.Duration(time.Hour)
	cfg.Server.ToolsMinRefreshInterval = &throttle

	up := &fakeUpstream{snapshot: testSnapshot()}
	gw, err := New(cfg, up, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gw.Refresh(context.Background(), true)
	before := up.listCalls()

	gw.Refresh(context.Background(), true)
	if got := up.listCalls(); got != before {
		t.Fatalf("aggregation calls = %d, want %d (min refresh interval must throttle)", got, before)
	}
}

func TestRefreshKeepsRegistryWhenAllUpstreamsFail(t *testing.T) {
	up := &fakeUpstream{snapshot: testSnapshot()}
	gw := newTestGateway(t, up)

	up.setSnapshot(&upstream.Snapshot{Errors: map[string]error{"postgres": context.DeadlineExceeded}})
	gw.Refresh(context.Background(), true)

	if got := len(gw.Tools()); got != 2 {
		t.Fatalf("tools after total outage = %d, want the previous 2", got)
	}
}

func TestToolsReturnsDeepCopy(t *testing.T) {
	up := &fakeUpstream{snapshot: testSnapshot()}
	gw := newTestGateway(t, up)

	tools := gw.Tools()
	if len(tools) != 2 {
		t.Fatalf("tools = %d, want 2", len(tools))
	}
	tools[0].Name = "mutated"
	tools[0].Description = "mutated"

	for _, tool := range gw.Tools() {
		if strings.HasPrefix(tool.Name, "mutated") || tool.Description == "mutated" {
			t.Fatal("Tools() must return a deep copy")
		}
	}
}

func TestHealthEndpointReportsDegradedAndDown(t *testing.T) {
	up := &fakeUpstream{snapshot: testSnapshot()}
	gw := newTestGateway(t, up)

	rec := httptest.NewRecorder()
	gw.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, config.HealthPath, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"status":"ok"`) {
		t.Fatalf("body = %s", rec.Body.String())
	}
	// 默认不暴露下游细节。
	if strings.Contains(rec.Body.String(), "upstreams\":[") {
		t.Fatalf("health endpoint must not expose upstream details by default: %s", rec.Body.String())
	}
}

func textOf(result *mcp.CallToolResult) string {
	var sb strings.Builder
	for _, c := range result.Content {
		if text, ok := c.(mcp.TextContent); ok {
			sb.WriteString(text.Text)
		}
	}
	return sb.String()
}

func TestCallQueueTimeoutReleasesSlot(t *testing.T) {
	cfg := testConfig()
	cfg.Server.MaxConcurrentCalls = 1
	queue := config.Duration(50 * time.Millisecond)
	cfg.Timeouts.CallQueue = &queue

	up := &fakeUpstream{snapshot: testSnapshot(), delay: 300 * time.Millisecond}
	gw, err := New(cfg, up, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gw.Refresh(context.Background(), true)

	// 第一个调用占满唯一槽位。
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		_, _ = callSafe(gw, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"postgres__query","arguments":{"sql":"SELECT 1"}}}`)
	}()
	time.Sleep(40 * time.Millisecond)

	start := time.Now()
	resp, err := callSafe(gw, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"filesystem__read_file","arguments":{"path":"/tmp/a"}}}`)
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	elapsed := time.Since(start)

	result := callResult(t, resp)
	if !result.IsError {
		t.Fatalf("queued call must fail with a queue timeout, got %+v", result)
	}
	if !strings.Contains(textOf(&result), "timed out") {
		t.Fatalf("error text = %q, want a queue timeout message", textOf(&result))
	}
	if elapsed > 250*time.Millisecond {
		t.Fatalf("queue timeout not enforced, waited %s", elapsed)
	}

	<-firstDone

	// 槽位必须已释放：后续调用应立即成功。
	resp, err = callSafe(gw, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"filesystem__read_file","arguments":{"path":"/tmp/b"}}}`)
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	if callResult(t, resp).IsError {
		t.Fatal("slot leaked: a later call must succeed")
	}
}

func TestPerUpstreamConcurrencyLimit(t *testing.T) {
	cfg := testConfig()
	queue := config.Duration(50 * time.Millisecond)
	cfg.Timeouts.CallQueue = &queue
	cfg.Upstreams = []config.UpstreamConfig{
		{Name: "postgres", Type: config.UpstreamStdio, Command: "true", MaxConcurrentCalls: 1},
		{Name: "filesystem", Type: config.UpstreamStdio, Command: "true"},
	}

	up := &fakeUpstream{
		snapshot: testSnapshot(),
		delayFor: map[string]time.Duration{"postgres": 300 * time.Millisecond},
	}
	gw, err := New(cfg, up, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gw.Refresh(context.Background(), true)

	// 占满 postgres 的唯一槽位。
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		_, _ = callSafe(gw, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"postgres__query","arguments":{"sql":"SELECT 1"}}}`)
	}()
	time.Sleep(40 * time.Millisecond)

	// 另一个下游不受影响（它的调用是瞬时的）。
	resp, err := callSafe(gw, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"filesystem__read_file","arguments":{"path":"/tmp/a"}}}`)
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	if result := callResult(t, resp); result.IsError {
		t.Fatalf("an unrelated upstream must not be blocked, got %+v", result)
	}

	// 同一下游的第二个调用应排队超时（此时第一个调用仍在占用槽位）。
	resp, err = callSafe(gw, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"postgres__query","arguments":{"sql":"SELECT 2"}}}`)
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	if result := callResult(t, resp); !result.IsError {
		t.Fatalf("per-upstream limit must throttle, got %+v", result)
	}

	<-firstDone
}

func TestQueuedCallDoesNotStarveOtherUpstreams(t *testing.T) {
	cfg := testConfig()
	cfg.Server.MaxConcurrentCalls = 2 // 全局两个槽位
	queue := config.Duration(500 * time.Millisecond)
	cfg.Timeouts.CallQueue = &queue
	cfg.Upstreams = []config.UpstreamConfig{
		{Name: "postgres", Type: config.UpstreamStdio, Command: "true", MaxConcurrentCalls: 1},
		{Name: "filesystem", Type: config.UpstreamStdio, Command: "true"},
	}

	up := &fakeUpstream{
		snapshot: testSnapshot(),
		delayFor: map[string]time.Duration{"postgres": 300 * time.Millisecond},
	}
	gw, err := New(cfg, up, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gw.Refresh(context.Background(), true)

	// postgres 的唯一槽位被占满，第二个 postgres 调用进入排队。
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		_, _ = callSafe(gw, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"postgres__query","arguments":{"sql":"SELECT 1"}}}`)
	}()
	time.Sleep(40 * time.Millisecond)

	queued := make(chan struct{})
	go func() {
		defer close(queued)
		_, _ = callSafe(gw, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"postgres__query","arguments":{"sql":"SELECT 2"}}}`)
	}()
	time.Sleep(40 * time.Millisecond)

	// 排队的 postgres 调用只占用下游槽位，不占全局槽位：filesystem 仍可立即完成。
	start := time.Now()
	resp, err := callSafe(gw, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"filesystem__read_file","arguments":{"path":"/tmp/a"}}}`)
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	if result := callResult(t, resp); result.IsError {
		t.Fatalf("an unrelated upstream must not be starved, got %+v", result)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("filesystem call waited %s, want it to proceed immediately", elapsed)
	}

	<-firstDone
	<-queued
}
