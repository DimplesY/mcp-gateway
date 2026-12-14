// Package middleware 实现网关的工具调用中间件链：请求耗时审计日志 +
// 基于正则的黑名单参数拦截（安全护栏）。
package middleware

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

// Rule 是一条编译后的黑名单规则。
type Rule struct {
	Name        string
	Pattern     string
	Description string

	re *regexp.Regexp
}

// NewRule 编译一条黑名单规则。
func NewRule(name, pattern, description string) (Rule, error) {
	if strings.TrimSpace(pattern) == "" {
		return Rule{}, fmt.Errorf("rule %q: pattern is required", name)
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return Rule{}, fmt.Errorf("rule %q: invalid pattern %q: %w", name, pattern, err)
	}
	if name == "" {
		name = pattern
	}
	return Rule{Name: name, Pattern: pattern, Description: description, re: re}, nil
}

// Violation 描述一次命中的拦截。
type Violation struct {
	Rule  Rule
	Match string
}

// maxDecodeDepth 限制对「字符串叶子本身又是 JSON」的递归再解码层数，
// 用于拦截 {"payload":"{\"sql\":\"DROP\\u0020TABLE\"}"} 这类双重编码。
const maxDecodeDepth = 2

// maxJoinedValues 限制参与「两两拼接」的字符串值数量（n 个值会产生 n*(n-1) 条文本）。
const maxJoinedValues = 64

// Guardrail 是基于正则黑名单的参数拦截器。
type Guardrail struct {
	logger *slog.Logger
	rules  []Rule
	// matchJoined 为 true 时，额外把所有字符串值拼接后再匹配一次，
	// 用于拦截 {"a":"DROP","b":"TABLE"} 这类跨字段拼接。
	matchJoined bool
}

// NewGuardrail 构造拦截器；rules 中任意一条无法编译都会返回错误。
func NewGuardrail(rules []Rule, logger *slog.Logger, matchJoined bool) (*Guardrail, error) {
	if logger == nil {
		logger = slog.Default()
	}
	compiled := make([]Rule, 0, len(rules))
	for i, r := range rules {
		if r.re == nil {
			var err error
			if r, err = NewRule(r.Name, r.Pattern, r.Description); err != nil {
				return nil, fmt.Errorf("rule[%d]: %w", i, err)
			}
		}
		compiled = append(compiled, r)
	}
	return &Guardrail{logger: logger, rules: compiled, matchJoined: matchJoined}, nil
}

// Len 返回已加载的规则数量。
func (g *Guardrail) Len() int {
	if g == nil {
		return 0
	}
	return len(g.rules)
}

// InspectRequest 检查一次 tools/call 的工具名、参数与 _meta。
func (g *Guardrail) InspectRequest(req mcp.CallToolRequest) *Violation {
	if g == nil || len(g.rules) == 0 {
		return nil
	}
	if v := g.inspectTexts(req.Params.Name); v != nil {
		return v
	}
	if v := g.Inspect(req.GetRawArguments()); v != nil {
		return v
	}
	if req.Params.Meta != nil {
		if encoded, err := json.Marshal(req.Params.Meta); err == nil {
			if v := g.inspectTexts(string(encoded)); v != nil {
				return v
			}
		}
	}
	return nil
}

// Inspect 检查参数是否命中黑名单，命中则返回首个 Violation。
//
// 匹配对象包括：
//  1. 原始 JSON 文本（防结构性绕过）；
//  2. 解码后的每个字符串叶子与键名——JSON 允许 \uXXXX 转义，
//     `{"sql":"DROP\u0020TABLE users"}` 的原文匹配不到 `(?i)\bdrop\s+table\b`，
//     但下游解码后就是 `DROP TABLE users`；
//  3. 叶子本身又是 JSON 时的递归再解码（最多 maxDecodeDepth 层，拦截双重编码）；
//  4. （可选）所有字符串值两两拼接（双向）的文本，拦截跨字段拆分——
//     与键名和 JSON 顺序无关，因此无法通过调整键名绕过。
//
// 解码只用于匹配，不会回写到转发请求，因此不影响 Arguments 的保真度。
func (g *Guardrail) Inspect(arguments any) *Violation {
	if g == nil || len(g.rules) == 0 {
		return nil
	}
	return g.inspectTexts(collectTexts(arguments, g.matchJoined)...)
}

func (g *Guardrail) inspectTexts(texts ...string) *Violation {
	for _, rule := range g.rules {
		for _, text := range texts {
			if text == "" {
				continue
			}
			if loc := rule.re.FindStringIndex(text); loc != nil {
				return &Violation{Rule: rule, Match: text[loc[0]:loc[1]]}
			}
		}
	}
	return nil
}

// collected 汇总一次参数遍历得到的可匹配文本。
type collected struct {
	texts  []string // 键名 + 字符串值
	values []string // 仅字符串值，用于拼接匹配
}

// collectTexts 收集用于匹配的文本：原始负载 + 解码后的字符串叶子与键名（+ 可选拼接）。
func collectTexts(arguments any, join bool) []string {
	var out []string

	if raw, err := marshalArguments(arguments); err == nil && raw != "" {
		out = append(out, raw)
	}

	var decoded any
	switch v := arguments.(type) {
	case nil:
		return out
	case json.RawMessage:
		_ = json.Unmarshal(v, &decoded)
	case []byte:
		_ = json.Unmarshal(v, &decoded)
	case string:
		decoded = v
	default:
		decoded = arguments
	}

	var c collected
	walkStrings(decoded, &c, 0)
	out = append(out, c.texts...)
	if join && len(c.values) > 1 {
		out = append(out, pairTexts(c.values)...)
	}
	return out
}

// pairTexts 生成所有「两两拼接」文本（双向），用于拦截跨字段拆分。
//
// 刻意不依赖任何单一顺序：键名与 JSON 顺序都是攻击者可控的，
// 无论按哪种顺序拼接，{"z":"DROP","a":"TABLE users"} 都可能被拼成
// "TABLE users DROP" 而漏放。两两双向拼接则与顺序无关。
// 超过 maxJoinedValues 时只取前 maxJoinedValues 个值（按键名排序后的稳定顺序）。
func pairTexts(values []string) []string {
	if len(values) > maxJoinedValues {
		values = values[:maxJoinedValues]
	}
	n := len(values)
	out := make([]string, 0, n*(n-1))
	for i := 0; i < n; i++ {
		for j := 0; j < n; j++ {
			if i == j {
				continue
			}
			out = append(out, values[i]+" "+values[j])
		}
	}
	return out
}

func walkStrings(value any, c *collected, depth int) {
	switch v := value.(type) {
	case string:
		c.texts = append(c.texts, v)
		c.values = append(c.values, v)
		// 双重编码：字符串叶子本身又是 JSON 对象/数组时继续解码。
		if depth < maxDecodeDepth && looksLikeJSON(v) {
			var inner any
			if err := json.Unmarshal([]byte(v), &inner); err == nil {
				walkStrings(inner, c, depth+1)
			}
		}
	case map[string]any:
		// 必须按键名排序：Go 的 map 迭代顺序是随机的，
		// 若直接 range，拼接文本的顺序随机，护栏会随机漏放（并导致测试 flaky）。
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			c.texts = append(c.texts, k)
			walkStrings(v[k], c, depth)
		}
	case map[string]string:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			c.texts = append(c.texts, k, v[k])
			c.values = append(c.values, v[k])
		}
	case []any:
		for _, item := range v {
			walkStrings(item, c, depth)
		}
	case []string:
		c.texts = append(c.texts, v...)
		c.values = append(c.values, v...)
	}
}

func looksLikeJSON(s string) bool {
	t := strings.TrimSpace(s)
	if len(t) < 2 {
		return false
	}
	return (t[0] == '{' && t[len(t)-1] == '}') || (t[0] == '[' && t[len(t)-1] == ']')
}

// marshalArguments 把任意形态的参数转换成用于匹配的原始文本。
func marshalArguments(arguments any) (string, error) {
	switch v := arguments.(type) {
	case nil:
		return "", nil
	case string:
		return v, nil
	case json.RawMessage:
		return string(v), nil
	case []byte:
		return string(v), nil
	default:
		encoded, err := json.Marshal(v)
		if err != nil {
			return "", err
		}
		return string(encoded), nil
	}
}

// Middleware 返回 mcp-go 的工具处理中间件：命中黑名单时直接短路，
// 不再向下游转发，并返回 isError=true 的工具结果，让 Agent 能看到拦截原因。
func (g *Guardrail) Middleware() server.ToolHandlerMiddleware {
	return func(next server.ToolHandlerFunc) server.ToolHandlerFunc {
		return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if v := g.InspectRequest(req); v != nil {
				g.logger.Warn("tool call blocked by guardrail",
					"tool", req.Params.Name,
					"rule", v.Rule.Name,
					"pattern", v.Rule.Pattern,
					"match", v.Match)
				return mcp.NewToolResultErrorf(
					"blocked by MCP Gateway guardrail: rule %q matched %q", v.Rule.Name, v.Match), nil
			}
			return next(ctx, req)
		}
	}
}

// ClientInfo 描述发起请求的上游客户端，用于审计归因。
type ClientInfo struct {
	RemoteAddr string
	UserAgent  string
}

type clientInfoKey struct{}

// WithClientInfo 把客户端信息写入上下文。
func WithClientInfo(ctx context.Context, info ClientInfo) context.Context {
	return context.WithValue(ctx, clientInfoKey{}, info)
}

// ClientInfoFromContext 读取上下文中的客户端信息。
func ClientInfoFromContext(ctx context.Context) ClientInfo {
	if info, ok := ctx.Value(clientInfoKey{}).(ClientInfo); ok {
		return info
	}
	return ClientInfo{}
}

// CallMetrics 记录一次 tools/call 在网关内部的排队与路由信息，供审计中间件读取。
type CallMetrics struct {
	// Upstream 是本次调用路由到的下游名称。
	Upstream string
	// Queue 是等待并发槽位花费的时间。
	Queue time.Duration
}

type callMetricsKey struct{}

// WithCallMetrics 在上下文中挂一个可写的指标对象。
func WithCallMetrics(ctx context.Context) (context.Context, *CallMetrics) {
	m := &CallMetrics{}
	return context.WithValue(ctx, callMetricsKey{}, m), m
}

// CallMetricsFromContext 读取上下文中的指标对象（可能为 nil）。
func CallMetricsFromContext(ctx context.Context) *CallMetrics {
	if m, ok := ctx.Value(callMetricsKey{}).(*CallMetrics); ok {
		return m
	}
	return nil
}

// auditSeq 为每条审计日志生成进程内唯一的调用序号，便于串联同一次调用。
var auditSeq atomic.Uint64

// Audit 返回审计中间件：记录每次 tools/call 的耗时、参数规模、调用方与结果状态。
// 它应当注册为最外层中间件，这样被护栏拦截的调用同样会被审计。
func Audit(logger *slog.Logger) server.ToolHandlerMiddleware {
	if logger == nil {
		logger = slog.Default()
	}
	return func(next server.ToolHandlerFunc) server.ToolHandlerFunc {
		return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			start := time.Now()
			seq := auditSeq.Add(1)
			ctx, metrics := WithCallMetrics(ctx)

			result, err := next(ctx, req)

			attrs := []any{
				"call_seq", seq,
				"tool", req.Params.Name,
				"duration_ms", float64(time.Since(start).Microseconds()) / 1000.0,
				"arg_bytes", argumentSize(req.GetRawArguments()),
			}
			if metrics != nil && metrics.Upstream != "" {
				attrs = append(attrs,
					"upstream", metrics.Upstream,
					"queue_ms", float64(metrics.Queue.Microseconds())/1000.0)
			}
			attrs = appendCallerAttrs(ctx, attrs)

			switch {
			case err != nil:
				logger.Error("tools/call failed", append(attrs, "err", err)...)
			case result != nil && result.IsError:
				logger.Warn("tools/call returned error result", append(attrs, "is_error", true)...)
			default:
				logger.Info("tools/call ok", attrs...)
			}
			return result, err
		}
	}
}

// AuditRejected 记录未进入工具处理链的失败请求（例如工具不存在、参数解析失败）。
func AuditRejected(logger *slog.Logger, ctx context.Context, method mcp.MCPMethod, err error) {
	if logger == nil {
		logger = slog.Default()
	}
	attrs := appendCallerAttrs(ctx, []any{"method", string(method), "err", err})
	logger.Warn("request rejected before reaching a tool handler", attrs...)
}

// appendCallerAttrs 追加会话与客户端信息，便于把一次调用归属到具体客户端。
func appendCallerAttrs(ctx context.Context, attrs []any) []any {
	if session := server.ClientSessionFromContext(ctx); session != nil {
		if id := session.SessionID(); id != "" {
			attrs = append(attrs, "session_id", id)
		}
	}
	if info := ClientInfoFromContext(ctx); info.RemoteAddr != "" || info.UserAgent != "" {
		attrs = append(attrs, "remote_addr", info.RemoteAddr, "user_agent", info.UserAgent)
	}
	return attrs
}

func argumentSize(arguments any) int {
	switch v := arguments.(type) {
	case nil:
		return 0
	case string:
		return len(v)
	case json.RawMessage:
		return len(v)
	case []byte:
		return len(v)
	default:
		encoded, err := json.Marshal(v)
		if err != nil {
			return 0
		}
		return len(encoded)
	}
}

// Chain 把多个中间件组合成一个，顺序与 net/http 约定一致：先传入的在最外层。
func Chain(mws ...server.ToolHandlerMiddleware) server.ToolHandlerMiddleware {
	return func(next server.ToolHandlerFunc) server.ToolHandlerFunc {
		for i := len(mws) - 1; i >= 0; i-- {
			if mws[i] == nil {
				continue
			}
			next = mws[i](next)
		}
		return next
	}
}
