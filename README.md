# MCP Gateway

单二进制、零外部依赖的 **MCP 聚合网关**：把多个下游 MCP Server（本地 `stdio` 子进程 / 远程 `http` / `sse`）
聚合成一个统一的 MCP 接入端点，对上游 Agent 客户端（Claude Desktop、Claude Code、Cursor、T3 Code 等）
提供 **Streamable HTTP + SSE** 两种接入方式，并在中间层提供 **安全护栏** 与 **审计日志**。

- 纯内存状态：不引入数据库 / Redis，下载单二进制即可运行
- 命名空间隔离：下游 `postgres` 的 `query` → 对外 `postgres__query`
- 局部失败降级：某个下游挂掉 / 超时只记 Warn 并跳过，绝不让整个网关报错
- 自动恢复：后台重连失败下游（指数退避，连续 3 次传输故障才判定不健康），下游 `tools/list_changed` 触发异步刷新
- 资源安全：退出时并发关闭所有下游并按**进程组**回收 `stdio` 子进程（Linux 另有 `Pdeathsig` 兜底），不留孤儿进程

---

## 一、架构与数据流

```
┌──────────────┐   ┌──────────────┐   ┌──────────────┐
│ Claude       │   │ Cursor       │   │ T3 Code      │      上游 Agent 客户端
│ Desktop      │   │              │   │              │
└──────┬───────┘   └──────┬───────┘   └──────┬───────┘
       │  Streamable HTTP (POST/GET/DELETE /mcp) 或 旧版 SSE (GET /sse + POST /message)
       ▼                  ▼                  ▼
┌───────────────────────────────────────────────────────────────────────────┐
│                           MCP Gateway (单进程)                             │
│                                                                           │
│  net/http ServeMux ──► /mcp (Streamable HTTP)   /sse + /message   /healthz │
│                                │                                          │
│                                ▼                                          │
│                     mcp-go MCPServer（注册聚合后的工具表）                   │
│                                │                                          │
│   hooks: BeforeListTools → Refresh()；BeforeCallTool → 未知工具按需强制刷新； │
│          OnError → 审计「工具不存在 / 参数解析失败」等未进入处理链的请求        │
│                                │                                          │
│      中间件链： ① 审计(耗时/参数规模/会话/来源)  →  ② 护栏(正则黑名单)  →  ③ 路由 │
│                                │                                          │
│              按第一个 "__" 切分：postgres__query → (postgres, query)        │
└────────────────────────────────┬──────────────────────────────────────────┘
                                 │  保留原始 Arguments（原始 JSON，大整数不丢精度）
        ┌────────────────────────┼────────────────────────┐
        ▼                        ▼                        ▼
┌───────────────┐        ┌───────────────┐        ┌───────────────┐
│ stdio 子进程   │        │ 远程 HTTP      │        │ 远程 SSE       │   下游 MCP Server
│ (npx / 二进制) │        │ (Streamable)  │        │ (legacy)      │
└───────────────┘        └───────────────┘        └───────────────┘
```

关键数据流：

1. **启动**：`config.Load`（严格 YAML、只展开 `${NAME}` / `${NAME:-default}`、默认值、校验）
   → `upstream.ConnectAll` 用 `errgroup` 并发启动 + `initialize` 握手（单个下游启动/握手都有超时，失败仅 Warn）
   → `gateway.Refresh` 首次聚合工具表并注册到 MCP Server。
2. **`tools/list`**：`BeforeListTools` 钩子触发聚合：并发请求所有下游，单下游 5s 超时；
   工具名加 `<server>__` 前缀后 `SetTools` 原子替换注册表（内容未变则不重复注册、不发多余通知）。
   刷新受 `tools_cache_ttl` 与 `tools_min_refresh_interval` 双重约束，并发请求会被合并成一次聚合。
3. **`tools/call`**：中间件链先跑（审计 → 护栏），护栏命中则直接短路返回 `isError` 结果；
   否则按第一个 `__` 切分还原原始工具名，带 30s 默认超时转发给对应下游，**保留原始 Arguments**。
   task 增强型调用（`params.task`）会被显式拒绝——网关不实现任务生命周期管理。
4. **恢复**：后台协程按 `timeouts.reconnect` 轮询，指数退避重连未连接/不健康的下游；
   下游的 `notifications/tools/list_changed` 只投递一个**非阻塞信号**，由独立协程异步刷新
   （绝不在下游传输的读循环里同步聚合，否则会自锁）。
5. **退出**：`SIGINT`/`SIGTERM`（启动阶段也生效；**第二次信号直接强制退出**）→ `http.Server.Shutdown` 排空在途请求
   （超过 `timeouts.drain_grace` 才主动结束长驻 GET/SSE 流）→ 停止后台协程
   → 并发关闭所有下游 Client，并对 stdio 子进程做**进程组清扫**（SIGTERM → 等待 → SIGKILL）
   → 兜底取消根上下文。

---

## 二、目录结构

```
mcp-gateway/
├── go.mod
├── config.example.yaml          # stdio + http 下游示例与安全规则示例
├── README.md
├── cmd/gateway/main.go          # 入口：加载配置、启动网关、监听信号优雅关闭
└── internal/
    ├── config/config.go         # 配置结构体、${ENV} 展开、默认值与校验
    ├── upstream/manager.go      # 下游连接池：传输封装、握手、并发聚合、健康、重连、关闭
    ├── upstream/proc_unix.go    # 进程组回收（unix）；proc_other.go 为其它平台空实现
    ├── middleware/guardrail.go  # 中间件链：耗时审计日志 + 正则黑名单拦截
    └── gateway/server.go        # 对外 MCP Server：注册聚合工具、剥离前缀、路由转发
```

---

## 三、快速开始

```bash
# 0. 获取代码（或直接 go install github.com/DimplesY/mcp-gateway/cmd/gateway@latest）
git clone https://github.com/DimplesY/mcp-gateway.git && cd mcp-gateway

# 1. 准备配置
cp config.example.yaml config.yaml
chmod 600 config.yaml            # 配置里可能含凭据
export GITHUB_TOKEN=ghp_xxx      # 配置里用 ${GITHUB_TOKEN} 引用

# 2. 编译（单二进制，无 CGO 依赖）
go build -o bin/mcp-gateway ./cmd/gateway

# 3. 运行
./bin/mcp-gateway -config config.yaml
```

启动后：

| 端点 | 用途 |
| --- | --- |
| `http://127.0.0.1:8080/mcp` | Streamable HTTP（推荐） |
| `http://127.0.0.1:8080/sse` + `/message` | 旧版 HTTP+SSE（兼容老客户端） |
| `http://127.0.0.1:8080/healthz` | 健康检查：全部下游不可用时返回 503 |

自检：

```bash
curl -s http://127.0.0.1:8080/healthz | jq
# {"status":"degraded","tools":12,"upstreams_total":3,"upstreams_healthy":2,...}
```

`status` 取值：`ok`（全部健康）/ `degraded`（部分可用）/ `down`（全部不可用，HTTP 503）。
默认不暴露各下游名称与版本，`server.health_detail: true` 才返回明细。

> **Go 版本说明**：本项目依赖 `github.com/mark3labs/mcp-go` 最新版 v1.9.0，其 `go.mod` 要求
> **Go ≥ 1.25.5**（Go 1.21+ 的 toolchain 自动下载机制会在你本机 Go 版本较低时自动拉取所需工具链）。
> 代码本身只用到 Go 1.23 级别的语言特性；若必须锁定 Go 1.23，请把依赖降到
> `mcp-go v0.58.0`（`go get github.com/mark3labs/mcp-go@v0.58.0`），并把转发处用到的
> `Params.RawArguments` / `GetRawArguments()` 改为 `Params.Arguments`（v0.x 无该字段）。

---

## 四、配置说明

完整示例见 [`config.example.yaml`](./config.example.yaml)。

**环境变量展开只识别 `${NAME}` 与 `${NAME:-default}`**，其余 `$` 字符原样保留
（不会像 shell 那样把 `pa$word`、`cost$1` 当成变量）。未知字段会直接报错，拼写错误不会静默失效。

### server

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `name` / `version` | `mcp-gateway` / `dev` | 出现在 `initialize` 的 `serverInfo` |
| `listen` | `:8080` | HTTP 监听地址，生产建议 `127.0.0.1:8080` + 反向代理 |
| `streamable_path` | `/mcp` | Streamable HTTP 端点 |
| `enable_sse` / `sse_path` / `message_path` | `true` / `/sse` / `/message` | 旧版 SSE 端点；三个路径必须互不相同且不能是 `/healthz` |
| `public_base_url` | 按 `listen` 推导 | SSE 回传的 message 端点 base URL；不能带 query / fragment |
| `stateless` | `false` | true 时不维护 MCP 会话状态，便于多实例扩容 |
| `allowed_hosts` | `[]` | DNS rebinding 防护白名单。**监听在非回环地址时必须显式配置**，否则等于没有防护（启动会给出告警） |
| `disable_localhost_protection` | `false` | 关闭 DNS rebinding 防护（仅受控网络内使用） |
| `tools_cache_ttl` | `0s` | tools/list 聚合缓存；0 表示每次实时聚合 |
| `tools_min_refresh_interval` | `1s` | 两次全量聚合的最小间隔，防止未鉴权客户端放大请求；显式 `0s` 关闭该保护 |
| `session_idle_ttl` | `30m` | 空闲会话清理；显式 `0` 不清理 |
| `max_tool_result_bytes` | `8388608` | 单个工具结果大小上限，超出返回错误结果；显式 `0` 不限制 |
| `max_concurrent_calls` | `0` | 全局同时在途的 tools/call 上限；0 不限制（另有每下游的 `upstreams[].max_concurrent_calls`） |
| `cors_allowed_origins` | `[]` | 跨域白名单；留空表示不开放跨域（会移除 mcp-go SSE 默认的 `*`） |
| `health_detail` | `false` | true 时 `/healthz` 返回各下游名称、版本与最近错误 |

### log

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `level` | `info` | `debug` / `info` / `warn` / `error` |
| `format` | `json` | `json` / `text` |
| `upstream_stderr_level` | `warn` | stdio 下游 stderr 的日志级别（超长行会截断并标注） |

### timeouts

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `connect` | `10s` | 单个下游「启动 + initialize 握手」超时（启动阻塞也会被它兜住） |
| `list` | `5s` | tools/list 聚合时**单个下游**超时（超时仅跳过该下游） |
| `call` | `30s` | tools/call 转发默认超时（可被单个下游 `call_timeout` 覆盖） |
| `shutdown` | `10s` | 退出信号后 HTTP 端点的优雅关闭窗口 |
| `upstream_close` | `10s` | 关闭所有下游连接（含进程组回收）的总预算 |
| `drain_grace` | `5s` | 关闭时在途请求的排空时间，超时后主动结束长驻 GET/SSE 流；显式 `0` 表示一直等到 `shutdown` 预算耗尽 |
| `reconnect` | `30s` | 后台重连轮询间隔；显式 `0` 关闭自动重连 |
| `call_queue` | `5s` | 等待并发槽位（`max_concurrent_calls`）的排队超时；显式 `0` 表示一直等到请求结束 |

### upstreams

| 字段 | 说明 |
| --- | --- |
| `name` | 命名空间前缀，**不能包含 `__`**（保留为分隔符），字符集 `[A-Za-z0-9._-]` |
| `type` | `stdio` / `http`（Streamable HTTP）/ `sse`（旧版） |
| `enabled` | 缺省为 true；被禁用的下游即使配置有误也只告警、不阻塞启动 |
| `command` / `args` / `env` | `stdio` 专用；`env` 在继承网关环境的基础上覆盖 |
| `inherit_env` | 默认 true；设为 false 时子进程只拿到 `env` 中声明的变量（外加 `PATH`/`HOME`），避免跨下游泄露凭据 |
| `url` / `headers` | `http` / `sse` 专用 |
| `call_timeout` | 覆盖全局 tools/call 超时 |
| `max_concurrent_calls` | 限制同时发往该下游的调用数；0 不限制（避免慢下游占满全局槽位） |

### security

| 字段 | 说明 |
| --- | --- |
| `audit_log` | 默认 true，记录每次 tools/call 的耗时、参数规模、会话与来源 |
| `require_env` | 默认 false；true 时引用但未设置的环境变量直接导致启动失败 |
| `match_joined_values` | **默认 false**；开启后额外对所有字符串值做两两双向拼接匹配（拦截 `{"a":"DROP","b":"TABLE"}` 等跨字段拆分，与键名/顺序无关）。误杀明显，需显式开启 |
| `blocked_patterns` | 正则黑名单；命中任意一条即拦截，**不会转发给下游** |

---

## 五、接入上游客户端

假设网关跑在本机 `http://127.0.0.1:8080`。

### Claude Desktop

`claude_desktop_config.json`（macOS：`~/Library/Application Support/Claude/claude_desktop_config.json`）
原生以 stdio 方式启动 MCP Server，因此用 `mcp-remote` 桥接到网关的 Streamable HTTP 端点：

```json
{
  "mcpServers": {
    "gateway": {
      "command": "npx",
      "args": ["-y", "mcp-remote", "http://127.0.0.1:8080/mcp"]
    }
  }
}
```

> 若你的 Claude Desktop 版本已支持远程 MCP（Connectors），也可以直接添加
> `http://127.0.0.1:8080/mcp` 作为远程服务器，无需 `mcp-remote`。

### Claude Code

```bash
claude mcp add --transport http gateway http://127.0.0.1:8080/mcp
```

### Cursor

`.cursor/mcp.json`（或 Settings → MCP → Add new MCP server）：

```json
{
  "mcpServers": {
    "gateway": {
      "url": "http://127.0.0.1:8080/mcp"
    }
  }
}
```

### T3 Code

Settings → Tools → MCP servers 添加，或直接编辑 `~/.t3/userdata/settings.json`
（名称只能用小写字母、数字、`-`、`_`，最长 48 字符；URL 型服务器用 `url` 字段）：

```json
{
  "mcpServers": {
    "gateway": {
      "url": "http://127.0.0.1:8080/mcp"
    }
  }
}
```

> T3 Code 会在 agent session 启动时读取该文件；改完重新开会话即可。

---

## 六、安全护栏与审计

**护栏（Guardrail）** 在中间件层对 `tools/call` 做正则匹配，命中即短路。匹配对象取“或”：

1. **原始 JSON 文本**（防结构性绕过）；
2. **解码后的每个字符串叶子与键名** —— 这一层是必须的，因为 JSON 允许 `\uXXXX` 转义：
   `{"sql":"DROP\u0020TABLE users"}` 的原文匹配不到 `(?i)\bdrop\s+table\b`，但下游解码后就是 `DROP TABLE users`；
3. **叶子本身又是 JSON 时的递归再解码**（最多 2 层），拦截 `{"payload":"{\"sql\":\"DROP\\u0020TABLE\"}"}` 这类双重编码；
4. **所有字符串值两两拼接（双向）的文本**（`security.match_joined_values`，**默认关闭**），拦截跨字段拆分。
   刻意不依赖任何单一顺序——键名与 JSON 顺序都是攻击者可控的（`{"z":"DROP","a":"TABLE users"}`
   按键名排序会拼成 `"TABLE users DROP"` 而漏放），两两双向拼接则与顺序无关。
   代价是误杀明显（例如 `{"path":"/tmp/drop","content":"table tennis"}`），因此需要显式开启。

工具名与 `_meta` 同样在检查范围内。解码只用于匹配，不会回写转发请求，因此不影响 Arguments 保真。

```yaml
security:
  audit_log: true
  blocked_patterns:
    - name: drop-table
      pattern: '(?i)\bdrop\s+table\b'
    - name: rm-rf
      pattern: '(?i)\brm\s+-rf\b'
```

被拦截的调用返回 `isError: true` 的工具结果（Agent 能看到原因），并且**不会**到达下游：

```json
{"content":[{"type":"text","text":"blocked by MCP Gateway guardrail: rule \"drop-table\" matched \"DROP TABLE\""}],"isError":true}
```

**审计日志** 使用标准库 `log/slog` 输出结构化 JSON（`log.format: text` 可切换），每次调用一条，
并带上会话 ID、来源地址与 User-Agent；工具不存在等未进入处理链的失败请求也会留痕：

```json
{"time":"...","level":"INFO","msg":"tools/call ok","call_seq":1,"tool":"postgres__query","duration_ms":12.4,"arg_bytes":33,"session_id":"mcp-session-…","remote_addr":"127.0.0.1:52667","user_agent":"curl/8.7.1"}
{"time":"...","level":"WARN","msg":"tool call blocked by guardrail","tool":"postgres__query","rule":"drop-table","pattern":"(?i)\\bdrop\\s+table\\b","match":"DROP TABLE"}
{"time":"...","level":"WARN","msg":"request rejected before reaching a tool handler","method":"tools/call","err":"tool 'nope__x' not found: tool not found"}
```

> 注意：正则护栏是**兜底防线**而非完备防御（仍可能被拆分参数、编码载荷等方式绕过）。
> 生产环境请同时配合下游最小权限、数据库只读账号、网络隔离与人工审批。

---

## 七、核心工程约束的实现位置

| 约束 | 实现 |
| --- | --- |
| 命名空间聚合 `<server>__<tool>` | `internal/upstream/manager.go`：`NamespacedName` / `ListTools` |
| 按第一个 `__` 切分还原工具名 | `internal/upstream/manager.go`：`SplitNamespacedName`；配置校验禁止下游名含 `__` |
| 转发保留原始 `Arguments` | `internal/upstream/manager.go`：`CallTool` 使用 `req.GetRawArguments()`（`json.RawMessage`，大整数不丢精度；`<`/`>`/`&` 会被 `encoding/json` 转义，属语义等价） |
| `tools/list` 并发 + 单下游 5s 超时 + 局部失败降级 | `internal/upstream/manager.go`：`ListTools`（`errgroup` + `context.WithTimeout`，失败只 Warn 并 `return nil`） |
| `tools/call` 30s 默认超时 | `internal/upstream/manager.go`：`CallTool`（可按下游覆盖） |
| 退出时遍历关闭所有下游 Client | `internal/upstream/manager.go`：`Close(ctx)`（并发、限时、关闭后二次清扫）+ 进程组清扫；`cmd/gateway/main.go` 关闭顺序 |
| 审计 + 黑名单中间件链 | `internal/middleware/guardrail.go`：`Audit` / `Guardrail.Middleware` / `Chain` |
| 对外 MCP Server 注册与路由 | `internal/gateway/server.go`：`Refresh` / `routeHandler` |

---

## 八、本地编译与测试

```bash
# 依赖整理
go mod tidy

# 编译
go build ./...
go build -o bin/mcp-gateway ./cmd/gateway

# 静态检查
go vet ./...

# 单元测试（含竞态检测）
go test ./...
go test -race ./...

# 单个包 / 单个用例
go test ./internal/gateway/ -run TestGuardrailBlocksJSONEscapedPayload -v
```

测试覆盖：配置展开（含 `$` 安全、`${A:-${B}}` 嵌套与超深告警）、默认值与显式关闭、严格 YAML、
路径冲突、通配监听告警、禁用下游、命名空间切分、护栏（原文 / 解码叶子 / 工具名 / 转义绕过 /
双重编码 / 跨字段拼接及其确定性）、审计归因与排队指标、中间件顺序、聚合注册与节流、
`tools/call` 剥离前缀并保留参数、task 拒绝、全局与每下游并发槽位及排队超时、
下游失败转 `isError`、全下游故障保留旧注册表、未连接下游的降级、健康检查状态与失败阈值、
传输故障 / 应用错误 / HTTP 4xx 分类、通知信号非阻塞、后台协程 panic 恢复、
进程组清扫守卫与退避边界。

端到端自测（本地起一个 stdio 下游）：

```bash
# 终端 1：启动网关
./bin/mcp-gateway -config config.yaml

# 终端 2：握手 → 列表 → 调用
SID=$(curl -sD - -o /dev/null -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"curl","version":"1"}}}' \
  http://127.0.0.1:8080/mcp | awk -F': ' '/^Mcp-Session-Id/{print $2}' | tr -d '\r')

curl -s -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -H "Mcp-Session-Id: $SID" -d '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
  http://127.0.0.1:8080/mcp

curl -s -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -H "Mcp-Session-Id: $SID" \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"postgres__query","arguments":{"sql":"SELECT 1"}}}' \
  http://127.0.0.1:8080/mcp
```

---

## 九、生产部署建议

- 只监听回环地址（`listen: 127.0.0.1:8080`），由 Nginx / Caddy 终止 TLS 并做鉴权；
  通过域名或局域网暴露时**必须**把 Host 写进 `allowed_hosts`。
- 网关本身不做上游鉴权：不要把 `/mcp` 直接暴露到公网。
- 配置文件 `chmod 600`；敏感凭据用 `${ENV}` 从环境注入，并考虑 `security.require_env: true`
  让缺失凭据在启动时就失败，而不是运行期反复 401。
- `stdio` 下游默认继承网关全部环境变量；跨下游隔离凭据时用 `inherit_env: false` + 显式 `env`。
- 多实例部署时建议 `stateless: true`；`tools_cache_ttl` 大于 0 可进一步降低下游压力
  （`tools_min_refresh_interval` 始终生效，是兜底防放大手段）。
- 用 `systemd` / `launchd` 托管进程，配合 `shutdown` / `drain_grace` / `upstream_close` 三个窗口；
  关闭流程中再按一次 Ctrl-C 会立即强制退出。
- 并发保护是两级信号量（全局 + 每下游，**先取下游槽位再取全局槽位**，避免慢下游饿死其它下游），
  排队超过 `timeouts.call_queue` 会返回明确的 `isError`；审计日志里带 `upstream` 与 `queue_ms`（排队失败也会记录）。
- 下游持续返回 HTTP 4xx（凭据/URL 配错）不会触发无谓重连，但会被标记为 `misconfigured`，
  并在 `/healthz` 中体现为 `degraded`。
- 网关**不向**下游声明 sampling / elicitation 能力，因此下游不会发起这类请求；
  若下游仍发起，调用会失败并给出明确原因。
- 网关被 `SIGKILL` 时无法执行清理：Linux 上子进程会收到 `Pdeathsig`（SIGTERM）兜底，
  其它平台需依赖进程管理器（如 systemd 的 `KillMode=control-group`）回收子进程。
