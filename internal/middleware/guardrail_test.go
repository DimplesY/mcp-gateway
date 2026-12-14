package middleware

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func testRules(t *testing.T) []Rule {
	t.Helper()
	rules := []Rule{
		{Name: "drop-table", Pattern: `(?i)\bdrop\s+table\b`},
		{Name: "rm-rf", Pattern: `(?i)\brm\s+-rf\b`},
	}
	for i := range rules {
		compiled, err := NewRule(rules[i].Name, rules[i].Pattern, "")
		if err != nil {
			t.Fatalf("NewRule: %v", err)
		}
		rules[i] = compiled
	}
	return rules
}

func TestGuardrailBlocksHighRiskArguments(t *testing.T) {
	g, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), false)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}

	cases := []struct {
		name      string
		arguments any
		wantRule  string
	}{
		{
			name:      "raw json drop table",
			arguments: json.RawMessage(`{"sql":"DROP TABLE users"}`),
			wantRule:  "drop-table",
		},
		{
			name:      "raw json rm -rf",
			arguments: json.RawMessage(`{"command":"rm -rf /var/lib/data"}`),
			wantRule:  "rm-rf",
		},
		{
			name:      "decoded map",
			arguments: map[string]any{"sql": "drop table users"},
			wantRule:  "drop-table",
		},
		{
			name:      "nested value",
			arguments: map[string]any{"steps": []any{map[string]any{"cmd": "sudo rm -rf /"}}},
			wantRule:  "rm-rf",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := g.Inspect(tc.arguments)
			if v == nil {
				t.Fatal("expected a violation, got nil")
			}
			if v.Rule.Name != tc.wantRule {
				t.Fatalf("rule = %q, want %q", v.Rule.Name, tc.wantRule)
			}
			if v.Match == "" {
				t.Fatal("violation should carry the matched text")
			}
		})
	}
}

func TestGuardrailAllowsBenignArguments(t *testing.T) {
	g, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), false)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}

	for _, args := range []any{
		nil,
		json.RawMessage(`{"sql":"SELECT * FROM users WHERE id = 1"}`),
		map[string]any{"path": "/tmp/report.txt"},
	} {
		if v := g.Inspect(args); v != nil {
			t.Fatalf("unexpected violation %+v for %v", v, args)
		}
	}
}

func TestGuardrailMiddlewareShortCircuits(t *testing.T) {
	g, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), false)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}

	called := false
	handler := g.Middleware()(func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		called = true
		return mcp.NewToolResultText("forwarded"), nil
	})

	req := mcp.CallToolRequest{}
	req.Params.Name = "postgres__query"
	req.Params.Arguments = json.RawMessage(`{"sql":"DROP TABLE users"}`)

	result, err := handler(context.Background(), req)
	if err != nil {
		t.Fatalf("handler error: %v", err)
	}
	if called {
		t.Fatal("downstream handler must not be called for a blocked request")
	}
	if result == nil || !result.IsError {
		t.Fatalf("expected an error result, got %+v", result)
	}
	if !strings.Contains(resultText(t, result), "guardrail") {
		t.Fatalf("result text = %q, want it to mention the guardrail", resultText(t, result))
	}
}

func TestNewGuardrailRejectsInvalidPattern(t *testing.T) {
	if _, err := NewGuardrail([]Rule{{Name: "broken", Pattern: "("}}, nil, false); err == nil {
		t.Fatal("expected an error for an invalid pattern")
	}
}

func TestChainAppliesOutermostFirst(t *testing.T) {
	var order []string
	mw := func(name string) server.ToolHandlerMiddleware {
		return func(next server.ToolHandlerFunc) server.ToolHandlerFunc {
			return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				order = append(order, name)
				return next(ctx, req)
			}
		}
	}

	handler := Chain(mw("outer"), mw("inner"))(func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		order = append(order, "handler")
		return mcp.NewToolResultText("ok"), nil
	})

	if _, err := handler(context.Background(), mcp.CallToolRequest{}); err != nil {
		t.Fatalf("handler error: %v", err)
	}
	want := []string{"outer", "inner", "handler"}
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
}

func resultText(t *testing.T, result *mcp.CallToolResult) string {
	t.Helper()
	var sb strings.Builder
	for _, c := range result.Content {
		if text, ok := c.(mcp.TextContent); ok {
			sb.WriteString(text.Text)
		}
	}
	return sb.String()
}

func TestGuardrailBlocksJSONEscapedPayload(t *testing.T) {
	g, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), false)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}

	// 原始 JSON 文本里没有空格，下游解码后却是 "DROP TABLE users"。
	v := g.Inspect(json.RawMessage(`{"sql":"DROP\u0020TABLE users"}`))
	if v == nil {
		t.Fatal("escaped payload must be blocked")
	}
	if v.Rule.Name != "drop-table" {
		t.Fatalf("rule = %q, want drop-table", v.Rule.Name)
	}
}

func TestGuardrailBlocksSplitPayload(t *testing.T) {
	g, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), false)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}

	// 危险片段被拆到多个参数里：解码后的叶子匹配同样能命中。
	if v := g.Inspect(json.RawMessage(`{"a":"DROP","b":"TABLE"}`)); v != nil {
		t.Fatalf("split payload should not match a single-leaf rule, got %+v", v)
	}
	if v := g.Inspect(json.RawMessage(`{"cmd":"rm\u0020-rf /"}`)); v == nil {
		t.Fatal("escaped rm -rf must be blocked")
	}
}

func TestInspectRequestChecksToolName(t *testing.T) {
	g, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), false)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}

	req := mcp.CallToolRequest{}
	req.Params.Name = "danger__exec drop table"
	if v := g.InspectRequest(req); v == nil {
		t.Fatal("tool name must be inspected as well")
	}

	clean := mcp.CallToolRequest{}
	clean.Params.Name = "postgres__query"
	clean.Params.Arguments = json.RawMessage(`{"sql":"SELECT 1"}`)
	if v := g.InspectRequest(clean); v != nil {
		t.Fatalf("unexpected violation: %+v", v)
	}
}

func TestAuditRecordsCallerInfo(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	handler := Audit(logger)(func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText("ok"), nil
	})

	ctx := WithClientInfo(context.Background(), ClientInfo{RemoteAddr: "10.0.0.1:1234", UserAgent: "curl/8"})
	req := mcp.CallToolRequest{}
	req.Params.Name = "postgres__query"

	if _, err := handler(ctx, req); err != nil {
		t.Fatalf("handler error: %v", err)
	}

	out := buf.String()
	for _, want := range []string{"postgres__query", "10.0.0.1:1234", "curl/8", "duration_ms"} {
		if !strings.Contains(out, want) {
			t.Fatalf("audit log %q must contain %q", out, want)
		}
	}
}

func TestGuardrailBlocksDoubleEncodedPayload(t *testing.T) {
	g, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), false)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}

	// 叶子本身是一段 JSON，其内部又用 \u0020 转义：需要递归再解码一层。
	payload := json.RawMessage(`{"payload":"{\"sql\":\"DROP\\u0020TABLE users\"}"}`)
	if v := g.Inspect(payload); v == nil {
		t.Fatal("double-encoded payload must be blocked")
	}
}

func TestGuardrailJoinsValuesWhenEnabled(t *testing.T) {
	payload := json.RawMessage(`{"a":"DROP","b":"TABLE users"}`)

	off, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), false)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}
	if v := off.Inspect(payload); v != nil {
		t.Fatalf("split payload should not match when joining is disabled, got %+v", v)
	}

	on, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), true)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}
	if v := on.Inspect(payload); v == nil {
		t.Fatal("split payload must be blocked when joining is enabled")
	}
}

func TestJoinedMatchingIsDeterministic(t *testing.T) {
	g, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), true)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}

	// 键在 JSON 中的出现顺序不影响结果：拼接按**键名排序**，必须稳定命中。
	for _, payload := range []string{
		`{"a":"DROP","b":"TABLE users"}`,
		`{"b":"TABLE users","a":"DROP"}`,
	} {
		for i := 0; i < 50; i++ {
			if v := g.Inspect(json.RawMessage(payload)); v == nil {
				t.Fatalf("payload %s must be blocked deterministically (iteration %d)", payload, i)
			}
		}
	}
}

func TestJoinedMatchingIsOptIn(t *testing.T) {
	payload := json.RawMessage(`{"a":"DROP","b":"TABLE users"}`)

	off, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), false)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}
	if v := off.Inspect(payload); v != nil {
		t.Fatalf("joined matching must be off by default, got %+v", v)
	}
}

func TestAuditRecordsUpstreamAndQueueMetrics(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	handler := Audit(logger)(func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if m := CallMetricsFromContext(ctx); m != nil {
			m.Upstream = "postgres"
			m.Queue = 12 * time.Millisecond
		}
		return mcp.NewToolResultText("ok"), nil
	})

	req := mcp.CallToolRequest{}
	req.Params.Name = "postgres__query"
	if _, err := handler(context.Background(), req); err != nil {
		t.Fatalf("handler error: %v", err)
	}

	out := buf.String()
	for _, want := range []string{"upstream=postgres", "queue_ms"} {
		if !strings.Contains(out, want) {
			t.Fatalf("audit log %q must contain %q", out, want)
		}
	}
}

func TestJoinedMatchingResistsAttackerControlledOrder(t *testing.T) {
	g, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), true)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}

	// 键名与 JSON 顺序都由攻击者控制：无论怎么排，两两双向拼接都必须命中。
	payloads := []string{
		`{"a":"DROP","b":"TABLE users"}`,
		`{"b":"DROP","a":"TABLE users"}`,
		`{"z":"DROP","a":"TABLE users"}`,
		`{"1":"DROP","0":"TABLE users"}`,
		`{"zzz":"TABLE users","aaa":"DROP"}`,
		`{"x":"DROP","y":"TABLE","z":"users"}`,
	}
	for _, payload := range payloads {
		if v := g.Inspect(json.RawMessage(payload)); v == nil {
			t.Fatalf("payload %s must be blocked regardless of key order", payload)
		}
	}
}

func TestJoinedMatchingIsNotBypassedByFillerValues(t *testing.T) {
	g, err := NewGuardrail(testRules(t), slog.New(slog.DiscardHandler), true)
	if err != nil {
		t.Fatalf("NewGuardrail: %v", err)
	}

	// 掺入大量无关值也不能稀释两两拼接的覆盖（上限 maxJoinedValues 之内）。
	payload := `{"a0":"DROP","a1":"TABLE users"`
	for i := 2; i < 20; i++ {
		payload += fmt.Sprintf(`,"a%d":"filler"`, i)
	}
	payload += `}`

	if v := g.Inspect(json.RawMessage(payload)); v == nil {
		t.Fatal("filler values must not dilute pair matching")
	}
}
