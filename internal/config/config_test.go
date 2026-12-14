package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func TestLoadExpandsEnvAndAppliesDefaults(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "ghp_secret")
	t.Setenv("PGPASSWORD", "")

	cfg, err := Load(writeConfig(t, `
server:
  listen: "127.0.0.1:9090"
upstreams:
  - name: github
    type: http
    url: https://example.com/mcp
    headers:
      Authorization: "Bearer ${GITHUB_TOKEN}"
  - name: postgres
    type: stdio
    command: npx
    args: ["-y", "server-postgres"]
    env:
      PGPASSWORD: ${PGPASSWORD:-postgres}
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if got := cfg.Upstreams[0].Headers["Authorization"]; got != "Bearer ghp_secret" {
		t.Errorf("env expansion = %q, want %q", got, "Bearer ghp_secret")
	}
	if got := cfg.Upstreams[1].Env["PGPASSWORD"]; got != "postgres" {
		t.Errorf("default expansion = %q, want %q", got, "postgres")
	}
	if len(cfg.MissingEnv) != 0 {
		t.Errorf("MissingEnv = %v, want empty", cfg.MissingEnv)
	}

	if cfg.Server.Name != DefaultServerName || cfg.Server.Version != DefaultServerVersion {
		t.Errorf("server defaults = %q/%q", cfg.Server.Name, cfg.Server.Version)
	}
	if cfg.Server.StreamablePath != DefaultStreamablePath {
		t.Errorf("streamable path = %q", cfg.Server.StreamablePath)
	}
	if cfg.Timeouts.List.Std() != 5*time.Second {
		t.Errorf("list timeout = %s, want 5s", cfg.Timeouts.List.Std())
	}
	if cfg.Timeouts.Call.Std() != 30*time.Second {
		t.Errorf("call timeout = %s, want 30s", cfg.Timeouts.Call.Std())
	}
	if !cfg.Security.AuditEnabled() {
		t.Error("audit log should default to enabled")
	}
}

func TestLoadReportsMissingEnv(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
upstreams:
  - name: github
    type: http
    url: https://example.com/mcp
    headers:
      Authorization: "Bearer ${NOT_SET_ANYWHERE}"
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.MissingEnv) != 1 || cfg.MissingEnv[0] != "NOT_SET_ANYWHERE" {
		t.Fatalf("MissingEnv = %v", cfg.MissingEnv)
	}
	if got := cfg.Upstreams[0].Headers["Authorization"]; got != "Bearer " {
		t.Errorf("unset env should expand to empty, got %q", got)
	}
}

func TestLoadRejectsInvalidConfigs(t *testing.T) {
	cases := map[string]struct {
		yaml    string
		wantErr string
	}{
		"no upstreams": {
			yaml:    "server:\n  listen: \":8080\"\n",
			wantErr: "at least one enabled upstream",
		},
		"namespace separator in name": {
			yaml:    "upstreams:\n  - name: bad__name\n    type: stdio\n    command: npx\n",
			wantErr: "reserved as namespace separator",
		},
		"duplicate names": {
			yaml: "upstreams:\n" +
				"  - name: dup\n    type: stdio\n    command: npx\n" +
				"  - name: dup\n    type: stdio\n    command: npx\n",
			wantErr: "duplicate upstream name",
		},
		"stdio without command": {
			yaml:    "upstreams:\n  - name: a\n    type: stdio\n",
			wantErr: "command is required",
		},
		"http without url": {
			yaml:    "upstreams:\n  - name: a\n    type: http\n",
			wantErr: "url is required",
		},
		"unsupported type": {
			yaml:    "upstreams:\n  - name: a\n    type: grpc\n    url: http://x\n",
			wantErr: "unsupported type",
		},
		"bad regexp": {
			yaml: "upstreams:\n  - name: a\n    type: stdio\n    command: npx\n" +
				"security:\n  blocked_patterns:\n    - name: broken\n      pattern: \"(\"\n",
			wantErr: "invalid regexp",
		},
		"bad duration": {
			yaml:    "timeouts:\n  call: 30 seconds\nupstreams:\n  - name: a\n    type: stdio\n    command: npx\n",
			wantErr: "invalid duration",
		},
		"bad listen": {
			yaml:    "server:\n  listen: \"8080\"\nupstreams:\n  - name: a\n    type: stdio\n    command: npx\n",
			wantErr: "not a valid host:port",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Load(writeConfig(t, tc.yaml))
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestDisabledUpstreamIsSkipped(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
upstreams:
  - name: on
    type: stdio
    command: npx
  - name: off
    type: stdio
    command: npx
    enabled: false
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	enabled := cfg.EnabledUpstreams()
	if len(enabled) != 1 || enabled[0].Name != "on" {
		t.Fatalf("EnabledUpstreams = %+v", enabled)
	}
}

func TestExpandOnlyBracedVariables(t *testing.T) {
	t.Setenv("word", "OOPS")

	cfg, err := Load(writeConfig(t, `
upstreams:
  - name: a
    type: stdio
    command: npx
    env:
      PASSWORD: "pa$word"
      COST: "cost$1"
      BRACED: "${word}"
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	env := cfg.Upstreams[0].Env
	if env["PASSWORD"] != "pa$word" {
		t.Errorf("PASSWORD = %q, want %q (bare $ must not be expanded)", env["PASSWORD"], "pa$word")
	}
	if env["COST"] != "cost$1" {
		t.Errorf("COST = %q, want %q", env["COST"], "cost$1")
	}
	if env["BRACED"] != "OOPS" {
		t.Errorf("BRACED = %q, want %q", env["BRACED"], "OOPS")
	}
}

func TestUnknownFieldIsRejected(t *testing.T) {
	_, err := Load(writeConfig(t, `
upstreams:
  - name: a
    type: stdio
    command: npx
    call_timout: 5s
`))
	if err == nil || !strings.Contains(err.Error(), "call_timout") {
		t.Fatalf("error = %v, want it to mention the unknown field call_timout", err)
	}
}

func TestPathConflictsAreRejected(t *testing.T) {
	cases := map[string]string{
		"streamable equals sse": `
server:
  streamable_path: /mcp
  sse_path: /mcp
upstreams:
  - name: a
    type: stdio
    command: npx
`,
		"path equals health": `
server:
  message_path: /healthz
upstreams:
  - name: a
    type: stdio
    command: npx
`,
	}
	for name, yaml := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Load(writeConfig(t, yaml))
			if err == nil || !strings.Contains(err.Error(), "conflicts with") {
				t.Fatalf("error = %v, want a path conflict error", err)
			}
		})
	}
}

func TestRequireEnvFailsOnMissingVariable(t *testing.T) {
	_, err := Load(writeConfig(t, `
security:
  require_env: true
upstreams:
  - name: github
    type: http
    url: https://example.com/mcp
    headers:
      Authorization: "Bearer ${NOT_SET_ANYWHERE}"
`))
	if err == nil || !strings.Contains(err.Error(), "NOT_SET_ANYWHERE") {
		t.Fatalf("error = %v, want it to name the missing variable", err)
	}
}

func TestDurationAcceptsNumbers(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
timeouts:
  call: 15
upstreams:
  - name: a
    type: stdio
    command: npx
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Timeouts.Call.Std(); got != 15*time.Second {
		t.Fatalf("call timeout = %s, want 15s", got)
	}
}

func TestDisabledUpstreamDoesNotBlockStartup(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
upstreams:
  - name: good
    type: stdio
    command: npx
  - name: broken
    type: stdio
    enabled: false
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.EnabledUpstreams()) != 1 {
		t.Fatalf("enabled upstreams = %d, want 1", len(cfg.EnabledUpstreams()))
	}
	found := false
	for _, w := range cfg.Warnings {
		if strings.Contains(w, "broken") {
			found = true
		}
	}
	if !found {
		t.Fatalf("warnings = %v, want one about the disabled upstream", cfg.Warnings)
	}
}

func TestPublicBaseURLRejectsQuery(t *testing.T) {
	_, err := Load(writeConfig(t, `
server:
  public_base_url: "http://example.com/base?x=1"
upstreams:
  - name: a
    type: stdio
    command: npx
`))
	if err == nil || !strings.Contains(err.Error(), "query or fragment") {
		t.Fatalf("error = %v, want a query/fragment rejection", err)
	}
}

func TestDefaultsAreAppliedWhenFieldsAreAbsent(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
upstreams:
  - name: a
    type: stdio
    command: npx
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Server.MinRefreshInterval(); got != time.Second {
		t.Errorf("MinRefreshInterval = %s, want 1s", got)
	}
	if got := cfg.Server.IdleTTL(); got != 30*time.Minute {
		t.Errorf("IdleTTL = %s, want 30m", got)
	}
	if got := cfg.Server.ToolResultLimit(); got != DefaultMaxToolResultBytes {
		t.Errorf("ToolResultLimit = %d, want %d", got, DefaultMaxToolResultBytes)
	}
	if got := cfg.Timeouts.ReconnectInterval(); got != 30*time.Second {
		t.Errorf("ReconnectInterval = %s, want 30s", got)
	}
	if got := cfg.Timeouts.DrainGraceDuration(); got != 5*time.Second {
		t.Errorf("DrainGrace = %s, want 5s", got)
	}
	if cfg.Security.JoinValuesEnabled() {
		t.Error("match_joined_values must default to false")
	}
}

func TestExplicitZeroDisablesProtections(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
server:
  tools_min_refresh_interval: 0s
  session_idle_ttl: 0s
  max_tool_result_bytes: 0
timeouts:
  reconnect: 0s
  drain_grace: 0s
upstreams:
  - name: a
    type: stdio
    command: npx
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Server.MinRefreshInterval(); got != 0 {
		t.Errorf("MinRefreshInterval = %s, want 0", got)
	}
	if got := cfg.Server.IdleTTL(); got != 0 {
		t.Errorf("IdleTTL = %s, want 0", got)
	}
	if got := cfg.Server.ToolResultLimit(); got != 0 {
		t.Errorf("ToolResultLimit = %d, want 0", got)
	}
	if got := cfg.Timeouts.ReconnectInterval(); got != 0 {
		t.Errorf("ReconnectInterval = %s, want 0", got)
	}
	if got := cfg.Timeouts.DrainGraceDuration(); got != 0 {
		t.Errorf("DrainGrace = %s, want 0", got)
	}
}

func TestWildcardListenWarnsAboutDNSRebinding(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
server:
  listen: ":8080"
upstreams:
  - name: a
    type: stdio
    command: npx
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	found := false
	for _, w := range cfg.Warnings {
		if strings.Contains(w, "DNS rebinding") {
			found = true
		}
	}
	if !found {
		t.Fatalf("warnings = %v, want a DNS rebinding warning for a wildcard listen address", cfg.Warnings)
	}
}

func TestLoopbackListenDoesNotWarn(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
server:
  listen: "127.0.0.1:8080"
upstreams:
  - name: a
    type: stdio
    command: npx
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for _, w := range cfg.Warnings {
		if strings.Contains(w, "DNS rebinding") {
			t.Fatalf("unexpected DNS rebinding warning for a loopback address: %v", w)
		}
	}
}

func TestNestedDefaultExpansion(t *testing.T) {
	t.Setenv("INNER", "inner-value")

	cfg, err := Load(writeConfig(t, `
upstreams:
  - name: a
    type: stdio
    command: npx
    env:
      OUTER: "${MISSING_OUTER:-${INNER}}"
      LITERAL: "${1}"
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	env := cfg.Upstreams[0].Env
	if env["OUTER"] != "inner-value" {
		t.Errorf("OUTER = %q, want %q", env["OUTER"], "inner-value")
	}
	if env["LITERAL"] != "${1}" {
		t.Errorf("LITERAL = %q, want it kept verbatim", env["LITERAL"])
	}
	if len(cfg.MissingEnv) != 0 {
		t.Errorf("MissingEnv = %v, want empty (defaults must not count as missing)", cfg.MissingEnv)
	}
}

func TestJoinedMatchingIsOptInByDefault(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
upstreams:
  - name: a
    type: stdio
    command: npx
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Security.JoinValuesEnabled() {
		t.Fatal("match_joined_values must default to false to avoid false positives")
	}

	on, err := Load(writeConfig(t, `
security:
  match_joined_values: true
upstreams:
  - name: a
    type: stdio
    command: npx
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !on.Security.JoinValuesEnabled() {
		t.Fatal("match_joined_values: true must enable joined matching")
	}
}

func TestCallQueueTimeout(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
upstreams:
  - name: a
    type: stdio
    command: npx
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Timeouts.CallQueueTimeout(); got != 5*time.Second {
		t.Fatalf("CallQueueTimeout = %s, want 5s", got)
	}

	zero, err := Load(writeConfig(t, `
timeouts:
  call_queue: 0s
upstreams:
  - name: a
    type: stdio
    command: npx
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := zero.Timeouts.CallQueueTimeout(); got != 0 {
		t.Fatalf("CallQueueTimeout = %s, want 0 (no queue timeout)", got)
	}
}

func TestPerUpstreamConcurrencyLimit(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
upstreams:
  - name: slow
    type: stdio
    command: npx
    max_concurrent_calls: 2
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Upstreams[0].MaxConcurrentCalls; got != 2 {
		t.Fatalf("max_concurrent_calls = %d, want 2", got)
	}
}

func TestSanityWarningsForHugeLimits(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
server:
  max_concurrent_calls: 100000
  max_tool_result_bytes: 2147483648
upstreams:
  - name: a
    type: stdio
    command: npx
    max_concurrent_calls: 100000
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	joined := strings.Join(cfg.Warnings, "\n")
	for _, want := range []string{"max_concurrent_calls", "max_tool_result_bytes", "upstreams[\"a\"].max_concurrent_calls"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("warnings = %v, want one mentioning %q", cfg.Warnings, want)
		}
	}
}

func TestExpansionDepthWarning(t *testing.T) {
	cfg, err := Load(writeConfig(t, `
upstreams:
  - name: a
    type: stdio
    command: npx
    env:
      DEEP: "${A:-${B:-${C:-${D:-${E:-tooDeep}}}}}"
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	found := false
	for _, w := range cfg.Warnings {
		if strings.Contains(w, "nesting exceeds") {
			found = true
		}
	}
	if !found {
		t.Fatalf("warnings = %v, want a nesting-depth warning", cfg.Warnings)
	}
}
