// Package config 负责 MCP Gateway 的配置加载：YAML 解析、${ENV} 环境变量展开、
// 默认值填充与合法性校验。
package config

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// 支持的下游传输类型。
const (
	// UpstreamStdio 通过本地子进程（stdin/stdout）连接下游 MCP Server。
	UpstreamStdio = "stdio"
	// UpstreamHTTP 通过 Streamable HTTP 连接远程 MCP Server。
	UpstreamHTTP = "http"
	// UpstreamSSE 通过旧版 HTTP+SSE 连接远程 MCP Server。
	UpstreamSSE = "sse"
)

// NamespaceSeparator 是聚合工具名与下游原始工具名之间的分隔符：
// 下游 postgres 的 query 工具，对外暴露为 postgres__query。
const NamespaceSeparator = "__"

// HealthPath 是网关内置健康检查端点，下游路径配置不得与之冲突。
const HealthPath = "/healthz"

// 默认值。
const (
	DefaultServerName     = "mcp-gateway"
	DefaultServerVersion  = "dev"
	DefaultListen         = ":8080"
	DefaultStreamablePath = "/mcp"
	DefaultSSEPath        = "/sse"
	DefaultMessagePath    = "/message"

	DefaultConnectTimeout      = 10 * time.Second
	DefaultListTimeout         = 5 * time.Second
	DefaultCallTimeout         = 30 * time.Second
	DefaultShutdownTimeout     = 10 * time.Second
	DefaultUpstreamCloseTimout = 10 * time.Second
	DefaultDrainGrace          = 5 * time.Second
	DefaultReconnectInterval   = 30 * time.Second
	DefaultCallQueueTimeout    = 5 * time.Second

	// DefaultToolsCacheTTL 为 0 表示每次 tools/list 都实时聚合；
	// 实际刷新频率仍受 tools_min_refresh_interval 约束。
	DefaultToolsCacheTTL = 0
	// DefaultMinRefreshInterval 是两次全量聚合之间的最小间隔，防止放大攻击。
	DefaultMinRefreshInterval = time.Second
	DefaultSessionIdleTTL     = 30 * time.Minute
	DefaultMaxToolResultBytes = 8 << 20 // 8 MiB
)

// upstreamNamePattern 限制下游名称字符集，避免与命名空间分隔符、JSON-RPC 方法名冲突。
var upstreamNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// envNamePattern 校验 ${...} 中的变量名。
var envNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// maxEnvExpandDepth 限制 ${A:-${B}} 这类嵌套默认值的展开层数。
const maxEnvExpandDepth = 3

// Duration 包装 time.Duration，使其可以写成 "30s"、"500ms" 或纯数字（按秒）。
type Duration time.Duration

// UnmarshalYAML 实现 yaml.Unmarshaler。
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return errors.New("duration must be a scalar such as \"30s\" or a number of seconds")
	}
	switch node.Tag {
	case "!!int", "!!float":
		// 纯数字按秒解析。
		var seconds float64
		if err := node.Decode(&seconds); err != nil {
			return fmt.Errorf("invalid numeric duration %q: %w", node.Value, err)
		}
		*d = Duration(time.Duration(seconds * float64(time.Second)))
		return nil
	}
	var raw string
	if err := node.Decode(&raw); err != nil {
		return fmt.Errorf("duration must be a string such as \"30s\" or a number of seconds: %w", err)
	}
	parsed, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid duration %q (want e.g. \"30s\", \"500ms\" or a number of seconds): %w", raw, err)
	}
	*d = Duration(parsed)
	return nil
}

// MarshalYAML 实现 yaml.Marshaler。
func (d Duration) MarshalYAML() (any, error) { return time.Duration(d).String(), nil }

// Std 返回标准库的 time.Duration。
func (d Duration) Std() time.Duration { return time.Duration(d) }

// Config 是网关的完整配置。
type Config struct {
	Server    ServerConfig     `yaml:"server"`
	Log       LogConfig        `yaml:"log"`
	Timeouts  TimeoutConfig    `yaml:"timeouts"`
	Upstreams []UpstreamConfig `yaml:"upstreams"`
	Security  SecurityConfig   `yaml:"security"`

	// MissingEnv 记录配置中引用但当前环境未设置的环境变量名。
	MissingEnv []string `yaml:"-"`
	// Warnings 收集不影响启动、但值得提示运维的问题。
	Warnings []string `yaml:"-"`
}

// ServerConfig 描述网关对外暴露的 MCP 接入端点。
type ServerConfig struct {
	// Name / Version 会出现在 initialize 握手的 serverInfo 中。
	Name    string `yaml:"name"`
	Version string `yaml:"version"`
	// Listen 是 HTTP 监听地址，例如 ":8080" 或 "127.0.0.1:8080"。
	Listen string `yaml:"listen"`
	// PublicBaseURL 用于 SSE 传输向客户端回传 message 端点；留空时按 Listen 自动推导。
	// 不能包含 query 或 fragment（mcp-go 会静默忽略带 query 的 base URL）。
	PublicBaseURL string `yaml:"public_base_url"`
	// StreamablePath 是 Streamable HTTP 端点路径。
	StreamablePath string `yaml:"streamable_path"`
	// SSEPath / MessagePath 是旧版 HTTP+SSE 端点路径。
	SSEPath     string `yaml:"sse_path"`
	MessagePath string `yaml:"message_path"`
	// EnableSSE 为 nil 时视为 true；设为 false 则只暴露 Streamable HTTP 端点。
	EnableSSE *bool `yaml:"enable_sse"`
	// Stateless 为 true 时不维护 MCP 会话状态（便于水平扩容）。
	Stateless bool `yaml:"stateless"`
	// AllowedHosts 是 DNS rebinding 防护的 Host 白名单。
	// 注意：留空时 mcp-go 只会拒绝「回环连接 + 非回环 Host」的请求；
	// 若监听在非回环地址上，必须显式配置白名单，否则等于没有防护。
	AllowedHosts []string `yaml:"allowed_hosts"`
	// DisableLocalhostProtection 关闭 DNS rebinding 防护（仅建议在受控网络内开启）。
	DisableLocalhostProtection bool `yaml:"disable_localhost_protection"`
	// ToolsCacheTTL 为 0 表示每次 tools/list 都实时聚合下游；大于 0 时在 TTL 内复用上次结果。
	ToolsCacheTTL Duration `yaml:"tools_cache_ttl"`
	// ToolsMinRefreshInterval 是两次全量聚合之间的最小间隔，防止未鉴权客户端放大请求。
	// 缺省为 1s；显式写 0s 表示不做限制（仅建议在嵌入/测试场景使用）。
	ToolsMinRefreshInterval *Duration `yaml:"tools_min_refresh_interval"`
	// SessionIdleTTL 清理长期空闲的 MCP 会话；缺省 30m，显式 0 表示不清理。
	SessionIdleTTL *Duration `yaml:"session_idle_ttl"`
	// MaxToolResultBytes 限制单个工具结果的大小；缺省 8MiB，显式 0 表示不限制。
	MaxToolResultBytes *int `yaml:"max_tool_result_bytes"`
	// MaxConcurrentCalls 限制同时在途的 tools/call 数量；0 表示不限制。
	MaxConcurrentCalls int `yaml:"max_concurrent_calls"`
	// CORSAllowedOrigins 是跨域白名单；留空表示不开放跨域（SSE 默认的 * 会被移除）。
	CORSAllowedOrigins []string `yaml:"cors_allowed_origins"`
	// HealthDetail 为 true 时 /healthz 会暴露各下游的名称与版本；默认只返回聚合状态。
	HealthDetail bool `yaml:"health_detail"`
}

// MinRefreshInterval 返回两次全量聚合之间的最小间隔。
func (s ServerConfig) MinRefreshInterval() time.Duration {
	if s.ToolsMinRefreshInterval == nil {
		return DefaultMinRefreshInterval
	}
	return s.ToolsMinRefreshInterval.Std()
}

// IdleTTL 返回空闲会话清理时间（0 表示不清理）。
func (s ServerConfig) IdleTTL() time.Duration {
	if s.SessionIdleTTL == nil {
		return DefaultSessionIdleTTL
	}
	return s.SessionIdleTTL.Std()
}

// ToolResultLimit 返回单个工具结果的大小上限（0 表示不限制）。
func (s ServerConfig) ToolResultLimit() int {
	if s.MaxToolResultBytes == nil {
		return DefaultMaxToolResultBytes
	}
	return *s.MaxToolResultBytes
}

// SSEEnabled 返回是否暴露旧版 HTTP+SSE 端点（默认开启）。
func (s ServerConfig) SSEEnabled() bool { return s.EnableSSE == nil || *s.EnableSSE }

// LogConfig 描述结构化日志输出。
type LogConfig struct {
	// Level: debug | info | warn | error。
	Level string `yaml:"level"`
	// Format: json | text。
	Format string `yaml:"format"`
	// UpstreamStderrLevel: 下游 stdio 子进程 stderr 的日志级别，默认 warn。
	UpstreamStderrLevel string `yaml:"upstream_stderr_level"`
}

// TimeoutConfig 是全局超时配置。
type TimeoutConfig struct {
	// Connect 是与单个下游完成启动 + initialize 握手的超时。
	Connect Duration `yaml:"connect"`
	// List 是 tools/list 聚合时单个下游的超时。
	List Duration `yaml:"list"`
	// Call 是 tools/call 转发到下游的默认超时，可被单个下游覆盖。
	Call Duration `yaml:"call"`
	// Shutdown 是收到退出信号后 HTTP 端点的优雅关闭窗口。
	Shutdown Duration `yaml:"shutdown"`
	// UpstreamClose 是关闭所有下游连接（含回收子进程）的总预算。
	UpstreamClose Duration `yaml:"upstream_close"`
	// DrainGrace 是关闭时给在途请求的排空时间，超过后主动结束长驻的 GET / SSE 流；
	// 缺省 5s，显式 0 表示一直等到 shutdown 预算耗尽。
	DrainGrace *Duration `yaml:"drain_grace"`
	// Reconnect 是后台重连失败下游的轮询间隔；缺省 30s，显式 0 表示关闭自动重连。
	Reconnect *Duration `yaml:"reconnect"`
	// CallQueue 是等待并发槽位（max_concurrent_calls）的排队超时；
	// 缺省 5s，显式 0 表示一直等到请求上下文结束。
	CallQueue *Duration `yaml:"call_queue"`
}

// DrainGraceDuration 返回关闭时的排空时间（0 表示不主动结束长驻流）。
func (t TimeoutConfig) DrainGraceDuration() time.Duration {
	if t.DrainGrace == nil {
		return DefaultDrainGrace
	}
	return t.DrainGrace.Std()
}

// ReconnectInterval 返回后台重连轮询间隔（0 表示关闭自动重连）。
func (t TimeoutConfig) ReconnectInterval() time.Duration {
	if t.Reconnect == nil {
		return DefaultReconnectInterval
	}
	return t.Reconnect.Std()
}

// CallQueueTimeout 返回等待并发槽位的排队超时（0 表示不额外限时）。
func (t TimeoutConfig) CallQueueTimeout() time.Duration {
	if t.CallQueue == nil {
		return DefaultCallQueueTimeout
	}
	return t.CallQueue.Std()
}

// UpstreamConfig 描述一个下游 MCP Server。
type UpstreamConfig struct {
	// Name 用于生成命名空间前缀，不能包含 "__"。
	Name string `yaml:"name"`
	// Type: stdio | http | sse。
	Type string `yaml:"type"`
	// Enabled 为 nil 时视为 true。
	Enabled *bool `yaml:"enabled"`

	// stdio 专用。
	Command string            `yaml:"command"`
	Args    []string          `yaml:"args"`
	Env     map[string]string `yaml:"env"`
	// InheritEnv 为 nil 时视为 true；设为 false 时子进程只拿到 Env 中声明的变量
	// 以及 PATH / HOME，避免把网关自身的凭据泄露给每一个 stdio 子进程。
	InheritEnv *bool `yaml:"inherit_env"`

	// http / sse 专用。
	URL     string            `yaml:"url"`
	Headers map[string]string `yaml:"headers"`

	// CallTimeout 覆盖全局 tools/call 超时；0 表示使用全局值。
	CallTimeout Duration `yaml:"call_timeout"`
	// MaxConcurrentCalls 限制同时发往该下游的 tools/call 数量；0 表示不限制。
	// 用于避免单个慢下游占满全局并发槽位。
	MaxConcurrentCalls int `yaml:"max_concurrent_calls"`
}

// IsEnabled 返回该下游是否启用。
func (u UpstreamConfig) IsEnabled() bool { return u.Enabled == nil || *u.Enabled }

// InheritEnvEnabled 返回 stdio 子进程是否继承网关环境变量（默认继承）。
func (u UpstreamConfig) InheritEnvEnabled() bool { return u.InheritEnv == nil || *u.InheritEnv }

// SecurityConfig 是安全护栏与审计配置。
type SecurityConfig struct {
	// AuditLog 为 nil 时视为 true。
	AuditLog *bool `yaml:"audit_log"`
	// BlockedPatterns 是基于正则的黑名单规则，命中任意一条即拦截该次 tools/call。
	BlockedPatterns []BlockRule `yaml:"blocked_patterns"`
	// RequireEnv 为 true 时，配置中引用但未设置的环境变量会直接导致启动失败。
	RequireEnv bool `yaml:"require_env"`
	// MatchJoinedValues 默认关闭：开启后除逐字段匹配外，还会把所有字符串值拼接后
	// 再匹配一次，用于拦截 {"a":"DROP","b":"TABLE"} 这类跨字段拼接。
	// 代价是明显提高误杀率（例如 {"path":"/tmp/drop","content":"table tennis"}），
	// 因此必须显式设为 true 才会启用。
	MatchJoinedValues *bool `yaml:"match_joined_values"`
}

// AuditEnabled 返回是否开启审计日志。
func (s SecurityConfig) AuditEnabled() bool { return s.AuditLog == nil || *s.AuditLog }

// JoinValuesEnabled 返回是否对拼接后的参数值再做一次匹配（默认关闭，避免误杀）。
func (s SecurityConfig) JoinValuesEnabled() bool {
	return s.MatchJoinedValues != nil && *s.MatchJoinedValues
}

// BlockRule 是一条黑名单规则。
type BlockRule struct {
	Name        string `yaml:"name"`
	Pattern     string `yaml:"pattern"`
	Description string `yaml:"description"`
}

// EnabledUpstreams 返回所有启用的下游配置（保持配置文件中的顺序）。
func (c *Config) EnabledUpstreams() []UpstreamConfig {
	out := make([]UpstreamConfig, 0, len(c.Upstreams))
	for _, u := range c.Upstreams {
		if u.IsEnabled() {
			out = append(out, u)
		}
	}
	return out
}

// Load 读取并校验配置文件。
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}

	cfg := &Config{}
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", path, err)
	}

	// 空文件时 doc.Kind 为 0，跳过解码，后续由 Validate 报出“未配置下游”。
	if doc.Kind != 0 {
		var missing, expandWarnings []string
		expandEnv(&doc, &missing, &expandWarnings)
		if err := decodeStrict(&doc, cfg); err != nil {
			return nil, fmt.Errorf("decode config %q: %w", path, err)
		}
		cfg.MissingEnv = dedupe(missing)
		cfg.Warnings = append(cfg.Warnings, expandWarnings...)
	}

	cfg.applyDefaults()
	cfg.collectWarnings(path)

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config %q: %w", path, err)
	}
	if cfg.Security.RequireEnv && len(cfg.MissingEnv) > 0 {
		return nil, fmt.Errorf("invalid config %q: security.require_env is set but these environment variables are not set: %s",
			path, strings.Join(cfg.MissingEnv, ", "))
	}
	return cfg, nil
}

// decodeStrict 以 KnownFields 模式解码，未知字段（例如拼写错误）直接报错，
// 而不是静默忽略并回落到默认值。
func decodeStrict(doc *yaml.Node, cfg *Config) error {
	expanded, err := yaml.Marshal(doc)
	if err != nil {
		return fmt.Errorf("re-encode config: %w", err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(expanded))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil {
		return err
	}
	return nil
}

// expandEnv 递归遍历 YAML 节点，对所有字符串标量做 ${NAME} / ${NAME:-default} 展开。
// 只展开值（mapping 的 value），不展开键，避免破坏配置结构。
func expandEnv(node *yaml.Node, missing, warnings *[]string) {
	if node == nil {
		return
	}
	switch node.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, child := range node.Content {
			expandEnv(child, missing, warnings)
		}
	case yaml.MappingNode:
		// Content 形如 [key0, value0, key1, value1, ...]
		for i := 1; i < len(node.Content); i += 2 {
			expandEnv(node.Content[i], missing, warnings)
		}
	case yaml.ScalarNode:
		if node.Tag != "" && node.Tag != "!!str" {
			return
		}
		node.Value = expandString(node.Value, missing, warnings, 0)
		node.Tag = "!!str"
	}
}

// expandString 只展开 ${NAME} 与 ${NAME:-default}（支持有限层数的嵌套默认值），
// 其余 $ 字符原样保留——os.Expand 会把 $word、$1、$@ 也当作变量，静默篡改配置值。
func expandString(in string, missing, warnings *[]string, depth int) string {
	if !strings.Contains(in, "${") {
		return in
	}
	if depth > maxEnvExpandDepth {
		// 超过嵌套上限时不静默留下字面量，明确告警。
		*warnings = append(*warnings, fmt.Sprintf(
			"environment variable default nesting exceeds the limit of %d levels, left unexpanded: %q",
			maxEnvExpandDepth, in))
		return in
	}

	var sb strings.Builder
	for i := 0; i < len(in); {
		if in[i] != '$' || i+1 >= len(in) || in[i+1] != '{' {
			sb.WriteByte(in[i])
			i++
			continue
		}

		// 找到与之匹配的 '}'（允许嵌套 ${...}）。
		level := 1
		j := i + 2
		for ; j < len(in) && level > 0; j++ {
			switch in[j] {
			case '{':
				level++
			case '}':
				level--
			}
		}
		if level != 0 {
			// 未闭合：原样保留剩余内容。
			sb.WriteString(in[i:])
			break
		}

		inner := in[i+2 : j-1]
		name, fallback, hasFallback := splitEnvDefault(inner)
		if !envNamePattern.MatchString(name) {
			// 不是合法变量名（例如 ${1}、${}）：原样保留。
			sb.WriteString(in[i:j])
			i = j
			continue
		}

		if v, ok := os.LookupEnv(name); ok && v != "" {
			sb.WriteString(v)
		} else if hasFallback {
			sb.WriteString(expandString(fallback, missing, warnings, depth+1))
		} else {
			*missing = append(*missing, name)
		}
		i = j
	}
	return sb.String()
}

// splitEnvDefault 把 ${...} 内部拆成变量名与默认值。
func splitEnvDefault(inner string) (name, fallback string, hasFallback bool) {
	if idx := strings.Index(inner, ":-"); idx >= 0 {
		return inner[:idx], inner[idx+2:], true
	}
	return inner, "", false
}

func dedupe(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func (c *Config) applyDefaults() {
	s := &c.Server
	if s.Name == "" {
		s.Name = DefaultServerName
	}
	if s.Version == "" {
		s.Version = DefaultServerVersion
	}
	if s.Listen == "" {
		s.Listen = DefaultListen
	}
	if s.StreamablePath == "" {
		s.StreamablePath = DefaultStreamablePath
	}
	if s.SSEPath == "" {
		s.SSEPath = DefaultSSEPath
	}
	if s.MessagePath == "" {
		s.MessagePath = DefaultMessagePath
	}
	if s.ToolsCacheTTL < 0 {
		s.ToolsCacheTTL = Duration(DefaultToolsCacheTTL)
	}
	// 指针字段的默认值由访问器（MinRefreshInterval / IdleTTL / ToolResultLimit）提供，
	// 这里只做负值归一化；显式 0 表示“关闭该保护”。
	if s.ToolsMinRefreshInterval != nil && *s.ToolsMinRefreshInterval < 0 {
		s.ToolsMinRefreshInterval = nil
	}
	if s.SessionIdleTTL != nil && *s.SessionIdleTTL < 0 {
		s.SessionIdleTTL = nil
	}
	if s.MaxToolResultBytes != nil && *s.MaxToolResultBytes < 0 {
		s.MaxToolResultBytes = nil
	}
	if s.MaxConcurrentCalls < 0 {
		s.MaxConcurrentCalls = 0
	}

	t := &c.Timeouts
	if t.Connect <= 0 {
		t.Connect = Duration(DefaultConnectTimeout)
	}
	if t.List <= 0 {
		t.List = Duration(DefaultListTimeout)
	}
	if t.Call <= 0 {
		t.Call = Duration(DefaultCallTimeout)
	}
	if t.Shutdown <= 0 {
		t.Shutdown = Duration(DefaultShutdownTimeout)
	}
	if t.UpstreamClose <= 0 {
		t.UpstreamClose = Duration(DefaultUpstreamCloseTimout)
	}
	if t.DrainGrace != nil && *t.DrainGrace < 0 {
		t.DrainGrace = nil
	}
	if t.Reconnect != nil && *t.Reconnect < 0 {
		t.Reconnect = nil
	}
	if t.CallQueue != nil && *t.CallQueue < 0 {
		t.CallQueue = nil
	}

	if c.Log.Level == "" {
		c.Log.Level = "info"
	}
	if c.Log.Format == "" {
		c.Log.Format = "json"
	}
	if c.Log.UpstreamStderrLevel == "" {
		c.Log.UpstreamStderrLevel = "warn"
	}

	for i := range c.Upstreams {
		u := &c.Upstreams[i]
		u.Type = strings.ToLower(strings.TrimSpace(u.Type))
		if u.CallTimeout < 0 {
			u.CallTimeout = 0
		}
		if u.MaxConcurrentCalls < 0 {
			u.MaxConcurrentCalls = 0
		}
	}
}

// collectWarnings 收集不影响启动、但值得提示的问题（Validate 保持无副作用）。
func (c *Config) collectWarnings(path string) {
	if info, err := os.Stat(path); err == nil {
		if mode := info.Mode().Perm(); mode&0o077 != 0 {
			c.Warnings = append(c.Warnings, fmt.Sprintf(
				"config file %s is group/world accessible (%04o); it may contain credentials, consider chmod 600",
				path, mode))
		}
	}

	if !c.Server.DisableLocalhostProtection && len(c.Server.AllowedHosts) == 0 && !isLoopbackListen(c.Server.Listen) {
		c.Warnings = append(c.Warnings, fmt.Sprintf(
			"server.listen %q is not a loopback address and server.allowed_hosts is empty: "+
				"DNS rebinding protection is effectively disabled, set allowed_hosts or bind to 127.0.0.1",
			c.Server.Listen))
	}

	for _, name := range c.MissingEnv {
		c.Warnings = append(c.Warnings, fmt.Sprintf("environment variable %q referenced in config is not set", name))
	}

	// 明显不合理的上限值等于关闭保护，给出告警。
	if n := c.Server.MaxConcurrentCalls; n > 4096 {
		c.Warnings = append(c.Warnings, fmt.Sprintf(
			"server.max_concurrent_calls = %d is very large and effectively disables the concurrency guard", n))
	}
	if n := c.Server.ToolResultLimit(); n > 1<<30 {
		c.Warnings = append(c.Warnings, fmt.Sprintf(
			"server.max_tool_result_bytes = %d is larger than 1 GiB and may exhaust memory", n))
	}
	for _, u := range c.Upstreams {
		if u.MaxConcurrentCalls > 4096 {
			c.Warnings = append(c.Warnings, fmt.Sprintf(
				"upstreams[%q].max_concurrent_calls = %d is very large and effectively disables the concurrency guard",
				u.Name, u.MaxConcurrentCalls))
		}
	}

	// 被禁用的下游配置有误时不阻塞启动，只告警。
	for _, u := range c.Upstreams {
		if u.IsEnabled() {
			continue
		}
		if errs := validateUpstream(u, fmt.Sprintf("upstreams (name=%q)", u.Name)); len(errs) > 0 {
			c.Warnings = append(c.Warnings, fmt.Sprintf("disabled upstream %q has issues: %v", u.Name, errors.Join(errs...)))
		}
	}
}

// isLoopbackListen 判断监听地址是否只绑定回环接口。
// 注意：空 host（":8080"）表示监听所有网卡，**不是**回环。
func isLoopbackListen(listen string) bool {
	host, _, err := net.SplitHostPort(listen)
	if err != nil {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if host == "" {
		return false
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

// Validate 校验配置合法性，返回所有问题（而不是遇到第一个就退出）。它没有任何副作用。
func (c *Config) Validate() error {
	var problems []error

	if _, _, err := net.SplitHostPort(c.Server.Listen); err != nil {
		problems = append(problems, fmt.Errorf("server.listen %q is not a valid host:port: %w", c.Server.Listen, err))
	}

	// 端点路径必须以 / 开头，且互不冲突（http.ServeMux 对冲突模式会 panic）。
	type pathEntry struct{ field, path string }
	paths := []pathEntry{{"server.streamable_path", c.Server.StreamablePath}}
	if c.Server.SSEEnabled() {
		paths = append(paths,
			pathEntry{"server.sse_path", c.Server.SSEPath},
			pathEntry{"server.message_path", c.Server.MessagePath},
		)
	}
	seen := make(map[string]string, len(paths))
	for _, entry := range paths {
		if !strings.HasPrefix(entry.path, "/") {
			problems = append(problems, fmt.Errorf("%s %q must start with \"/\"", entry.field, entry.path))
			continue
		}
		if entry.path == HealthPath {
			problems = append(problems, fmt.Errorf("%s %q conflicts with the built-in health endpoint %s", entry.field, entry.path, HealthPath))
			continue
		}
		if other, dup := seen[entry.path]; dup {
			problems = append(problems, fmt.Errorf("%s %q conflicts with %s", entry.field, entry.path, other))
			continue
		}
		seen[entry.path] = entry.field
	}

	if c.Server.PublicBaseURL != "" {
		if err := validateBaseURL(c.Server.PublicBaseURL); err != nil {
			problems = append(problems, fmt.Errorf("server.public_base_url: %w", err))
		}
	}

	switch strings.ToLower(c.Log.Level) {
	case "debug", "info", "warn", "warning", "error":
	default:
		problems = append(problems, fmt.Errorf("log.level %q must be one of debug|info|warn|error", c.Log.Level))
	}
	switch strings.ToLower(c.Log.Format) {
	case "json", "text":
	default:
		problems = append(problems, fmt.Errorf("log.format %q must be one of json|text", c.Log.Format))
	}
	switch strings.ToLower(c.Log.UpstreamStderrLevel) {
	case "debug", "info", "warn", "warning", "error":
	default:
		problems = append(problems, fmt.Errorf("log.upstream_stderr_level %q must be one of debug|info|warn|error", c.Log.UpstreamStderrLevel))
	}

	if len(c.EnabledUpstreams()) == 0 {
		problems = append(problems, errors.New("upstreams: at least one enabled upstream is required"))
	}

	seenNames := make(map[string]struct{}, len(c.Upstreams))
	for i, u := range c.Upstreams {
		prefix := fmt.Sprintf("upstreams[%d] (name=%q)", i, u.Name)
		if u.Name != "" {
			if _, dup := seenNames[u.Name]; dup {
				problems = append(problems, fmt.Errorf("%s: duplicate upstream name", prefix))
			}
			seenNames[u.Name] = struct{}{}
		}
		// 被禁用的下游不阻塞启动（告警在 collectWarnings 中给出）。
		if !u.IsEnabled() {
			continue
		}
		problems = append(problems, validateUpstream(u, prefix)...)
	}

	for i, rule := range c.Security.BlockedPatterns {
		prefix := fmt.Sprintf("security.blocked_patterns[%d]", i)
		if strings.TrimSpace(rule.Pattern) == "" {
			problems = append(problems, fmt.Errorf("%s: pattern is required", prefix))
			continue
		}
		if _, err := regexp.Compile(rule.Pattern); err != nil {
			problems = append(problems, fmt.Errorf("%s (%s): invalid regexp: %w", prefix, rule.Name, err))
		}
	}

	return errors.Join(problems...)
}

func validateUpstream(u UpstreamConfig, prefix string) []error {
	var problems []error

	if u.Name == "" {
		problems = append(problems, fmt.Errorf("%s: name is required", prefix))
	} else {
		if !upstreamNamePattern.MatchString(u.Name) {
			problems = append(problems, fmt.Errorf("%s: name must match %s", prefix, upstreamNamePattern))
		}
		if strings.Contains(u.Name, NamespaceSeparator) {
			problems = append(problems, fmt.Errorf("%s: name must not contain %q (reserved as namespace separator)", prefix, NamespaceSeparator))
		}
	}

	switch u.Type {
	case UpstreamStdio:
		if strings.TrimSpace(u.Command) == "" {
			problems = append(problems, fmt.Errorf("%s: command is required for type %q", prefix, UpstreamStdio))
		}
	case UpstreamHTTP, UpstreamSSE:
		if strings.TrimSpace(u.URL) == "" {
			problems = append(problems, fmt.Errorf("%s: url is required for type %q", prefix, u.Type))
		} else if err := validateHTTPURL(u.URL); err != nil {
			problems = append(problems, fmt.Errorf("%s: url: %w", prefix, err))
		}
	case "":
		problems = append(problems, fmt.Errorf("%s: type is required (stdio|http|sse)", prefix))
	default:
		problems = append(problems, fmt.Errorf("%s: unsupported type %q (want stdio|http|sse)", prefix, u.Type))
	}

	return problems
}

func validateHTTPURL(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid url %q: %w", raw, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("url %q must use http or https scheme", raw)
	}
	if parsed.Host == "" {
		return fmt.Errorf("url %q is missing host", raw)
	}
	return nil
}

// validateBaseURL 额外拒绝 query / fragment：mcp-go 的 WithBaseURL 会静默忽略带 query 的 URL，
// 导致 SSE 回传给客户端的 message 端点变成相对路径。
func validateBaseURL(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid url %q: %w", raw, err)
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return fmt.Errorf("url %q must not contain query or fragment (mcp-go silently ignores such base URLs)", raw)
	}
	return validateHTTPURL(raw)
}
