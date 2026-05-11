# Alpaca MCP 接入问题复盘与扩展指南

> 日期：2026-05-11  
> 范围：BeeBotOS Agent Runtime、Gateway WebChat、MCP stdio transport、Alpaca MCP server adapter  
> 相关文档：`docs/api/mcp-integration.md`、`docs/specs/mcp-integration-spec-v1.md`、`docs/evolution/mcp-skill-parameter-extraction-design.md`

## 1. 背景

本次处理的目标是在 BeeBotOS 中接入本地 `alpaca-mcp-server`，让 WebChat/Agent 可以通过 MCP 查询 Alpaca 账户、持仓和 BTC 市场数据。

接入链路如下：

```text
用户消息
  -> Gateway WebChat message processor
  -> AgentRuntimeManager 创建/获取 Agent
  -> Agent ReAct / Skill Matching
  -> MCP Skill Bridge: mcp:alpaca/<tool_name>
  -> MCPManager 获取 alpaca client
  -> StdioTransport 启动 beebotos_mcp_adapter.py
  -> Alpaca FastMCP server
  -> Alpaca API
  -> ToolContent text(JSON)
  -> BeeBotOS formatter
  -> WebChat 可读回复
```

其中 `alpaca-mcp-server/scripts/beebotos_mcp_adapter.py` 是兼容层：BeeBotOS stdio transport 使用行分隔 JSON-RPC，adapter 将 `tools/list`、`tools/call` 转发给 Alpaca FastMCP server，并把结果包装为 MCP `content` / `isError` 结构。

## 2. 错误情况

### 2.1 WebChat 中模型声称无法调用 Alpaca API

早期现象：

```text
很抱歉，目前我無法直接通過 Alpaca API 或網頁獲取 BTC 的實時數據...
Alpaca API 需要身份驗證（API Key），我目前無法直接調用
```

这类回复不是 Alpaca API 明确返回的认证错误，而是 Agent 没有真正走到 MCP tool call，或者 tool 调用能力没有被注入到对应的 WebChat Agent runtime 中，导致 LLM 只能根据常识回答。

### 2.2 ReAct 返回原始 `SKILL:mcp:...` 协议文本

部分 ReAct 路径会生成类似：

```text
SKILL:mcp:alpaca/get_crypto_latest_quote|{"symbols":"BTC/USD","loc":"us"}
```

如果外层没有兜底执行这段协议文本，WebChat 会把内部控制协议直接返回给用户。

### 2.3 持仓被渲染为 `UNKNOWN 数量 -`

用户看到：

```text
📌 Alpaca 持仓：UNKNOWN 数量 -
```

直接调用 Alpaca MCP 后确认，`get_all_positions` 成功响应的真实形状是：

```json
{
  "result": [
    {
      "symbol": "BTCUSD",
      "asset_class": "crypto",
      "qty": "0.001217063",
      "side": "long",
      "market_value": "99.03311",
      "avg_entry_price": "80349",
      "current_price": "81370.57",
      "unrealized_pl": "1.243315",
      "unrealized_plpc": "0.01271"
    }
  ]
}
```

旧 formatter 只识别：

- 裸数组：`[{...position...}]`
- `positions` 包装：`{"positions":[...]}`
- 任意 JSON object：直接当成单个 position

因此当返回为 `{"result":[...]}` 时，顶层 object 被误认为“单个持仓对象”，但顶层没有 `symbol` / `qty` 字段，于是渲染出 `UNKNOWN 数量 -`。

### 2.4 网络不可达时错误不够可读

在当前受限运行环境中，直接调用 BTC quote 会得到：

```json
{
  "jsonrpc": "2.0",
  "id": 24,
  "error": {
    "code": -32000,
    "message": "Error calling tool 'get_crypto_latest_quote': Request error (ConnectError): All connection attempts failed"
  }
}
```

放开外部网络后，同一个只读请求成功，样例返回：

```json
{
  "quotes": {
    "BTC/USD": {
      "ap": 81383.1,
      "as": 0.77885,
      "bp": 81306.917,
      "bs": 0.77616,
      "t": "2026-05-10T19:13:06.297246635Z"
    }
  }
}
```

这说明 `.env` 中的 key 已经可被进程加载，主要问题是运行环境网络/代理，而不是 Alpaca 凭证未注入。

## 3. 根因总结

| 问题 | 根因 | 影响 |
|------|------|------|
| LLM 说无法调用 Alpaca | WebChat 背景 Agent runtime 没完整持有/传递 `MCPManager`，或工具能力没进入实际执行链路 | 用户收到模型猜测，而不是真实工具结果 |
| `.env` 已配置但 MCP 子进程仍不可用 | stdio transport 需要将 TOML 中 `${ALPACA_API_KEY}` 等占位符展开为真实环境变量 | 子进程拿不到凭证会启动失败或无法认证 |
| 原始 `SKILL:mcp:...` 返回给用户 | ReAct 文本协议缺少最后一层执行兜底 | 内部控制协议泄露到前端 |
| `UNKNOWN 数量 -` | formatter 把任意 JSON object 当成 position，且不支持 Alpaca `result` 包装 | 错误/未知结构被渲染成假持仓 |
| ConnectError 时回复不清楚 | MCP error 没被标准化成人类可读错误 | 用户误以为是 key 问题或工具不存在 |

## 4. 已完成修复

### 4.1 MCP 配置与环境变量

在 `config/beebotos.toml` 中配置 `alpaca` server：

```toml
[[mcp.servers]]
name = "alpaca"
transport = "stdio"
command = "/home/huangrui/alpaca-mcp-server/.venv/bin/python"
args = ["/home/huangrui/alpaca-mcp-server/scripts/beebotos_mcp_adapter.py"]
env = {
  ALPACA_API_KEY = "${ALPACA_API_KEY}",
  ALPACA_SECRET_KEY = "${ALPACA_SECRET_KEY}",
  ALPACA_PAPER_TRADE = "${ALPACA_PAPER_TRADE}",
  ALPACA_TOOLSETS = "${ALPACA_TOOLSETS}"
}
```

同时在 stdio transport 中支持 `${VAR}` 环境变量占位符展开，使敏感信息留在 `.env`，不写死在 TOML。

### 4.2 Gateway Agent runtime 注入 MCPManager

WebChat 背景 Agent 需要拿到同一个 `MCPManager`，否则即使系统启动时 MCP client 已初始化，具体 Agent 仍然无法调用。

修复点：

- `apps/gateway/src/main.rs`
- `apps/gateway/src/services/agent_runtime_manager.rs`

### 4.3 ReAct 文本 skill trigger 兜底执行

在 Agent 中增加 `try_execute_skill_trigger_text`：当 ReAct 没有走 native tool call，而是输出 `SKILL:mcp:alpaca/...|{...}` 文本时，系统会解析并执行对应 skill，而不是把协议文本返回给用户。

### 4.4 Alpaca formatter 增强

在 `crates/agents/src/agent_impl.rs` 中新增/增强：

- `format_structured_mcp_error`
- `format_mcp_call_error`
- `format_alpaca_positions`
- `is_alpaca_position`
- `format_crypto_quote`
- `format_crypto_orderbook`

关键策略：

1. 先识别 MCP/JSON-RPC error，再进入业务 formatter。
2. `get_all_positions` 同时支持裸数组、`positions`、`result` 三种包装。
3. 只有对象中存在 `symbol` 且有 position 相关字段时，才按持仓渲染。
4. 网络连接失败统一返回：

```text
Alpaca MCP 调用失败：已找到 Alpaca 凭证和工具，但当前运行环境无法连接 Alpaca API。
请确认 BeeBotOS 进程所在环境允许访问 Alpaca 域名，或检查网络/代理配置后重试。
```

### 4.5 回归测试

新增测试覆盖：

- Alpaca `{"result":[...]}` 持仓包装不会渲染为 `UNKNOWN`
- JSON-RPC / MCP error 不会被误渲染为持仓

验证命令：

```bash
cargo check -p beebotos-agents
cargo test -p beebotos-agents test_alpaca
```

## 5. 排查 Runbook

### 5.1 确认本地 server 和 adapter 存在

```bash
test -d /home/huangrui/alpaca-mcp-server
test -x /home/huangrui/alpaca-mcp-server/.venv/bin/python
test -f /home/huangrui/alpaca-mcp-server/scripts/beebotos_mcp_adapter.py
```

### 5.2 确认 `.env` 中凭证可加载

不要打印 key，只检查是否存在：

```bash
bash -lc 'set -a; . /home/huangrui/beebotos/.env; set +a; test -n "$ALPACA_API_KEY" && test -n "$ALPACA_SECRET_KEY" && echo alpaca_env_ok'
```

### 5.3 列出工具

```bash
bash -lc 'set -a; . /home/huangrui/beebotos/.env; set +a; printf "%s\n" "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\",\"params\":{}}" | /home/huangrui/alpaca-mcp-server/.venv/bin/python /home/huangrui/alpaca-mcp-server/scripts/beebotos_mcp_adapter.py'
```

如果 `tools/list` 成功，但具体行情/持仓调用失败，通常说明 adapter 和凭证加载没问题，需要继续看网络、权限或具体 API 错误。

### 5.4 直接调用 BTC quote

```bash
bash -lc 'set -a; . /home/huangrui/beebotos/.env; set +a; printf "%s\n" "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"get_crypto_latest_quote\",\"arguments\":{\"symbols\":\"BTC/USD\",\"loc\":\"us\"}}}" | /home/huangrui/alpaca-mcp-server/.venv/bin/python /home/huangrui/alpaca-mcp-server/scripts/beebotos_mcp_adapter.py'
```

成功响应一般包含：

```json
{"quotes":{"BTC/USD":{"ap":...,"bp":...,"t":"..."}}}
```

### 5.5 直接调用持仓

```bash
bash -lc 'set -a; . /home/huangrui/beebotos/.env; set +a; printf "%s\n" "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"get_all_positions\",\"arguments\":{}}}" | /home/huangrui/alpaca-mcp-server/.venv/bin/python /home/huangrui/alpaca-mcp-server/scripts/beebotos_mcp_adapter.py'
```

成功响应可能是：

```json
{"result":[{"symbol":"BTCUSD","qty":"..."}]}
```

### 5.6 判断错误类型

| 现象 | 判断 |
|------|------|
| adapter stderr 提示 `ALPACA_API_KEY and ALPACA_SECRET_KEY must be set` | `.env` 未加载到子进程，检查 TOML env 和 stdio env expansion |
| `tools/list` 成功，`tools/call` 返回 `ConnectError` | 网络/代理/运行环境无法访问 Alpaca API |
| `tools/call` 返回 401/403 | key/secret、paper/live 环境或 Alpaca 权限问题 |
| BeeBotOS 回复 `UNKNOWN` | formatter 未识别返回结构，需要补 schema/formatter |
| BeeBotOS 说“无法调用 API”但没有工具错误 | Agent 未进入 MCP tool call，检查 skill matching、MCPManager 注入、ReAct tool loop |

## 6. 后续拓展建议

### 6.1 建立 MCP 结果规范化层

当前 formatter 分散在 Agent 输出合成阶段。建议新增统一的 MCP result normalizer：

```text
Raw MCP response
  -> transport/protocol error normalization
  -> tool-specific envelope unwrap
  -> domain object validation
  -> formatter / LLM synthesis
```

这样每个 MCP server 只需要注册：

- 支持的 envelope：`result`、`data`、`items`、`positions`
- 错误字段：`error`、`isError`、provider-specific error
- domain schema：position、quote、order、account 等

### 6.2 为 MCP tool 增加 contract tests

每接入一个新的 MCP server，至少提供三类 fixture：

1. 成功响应 fixture
2. 空数据 fixture
3. 错误响应 fixture

并测试：

- 不产生 `UNKNOWN` / `null` / 空壳结果
- 错误不会被当业务数据渲染
- 关键字段能被抽取成可读文本

### 6.3 区分“工具不可用”和“业务 API 不可达”

建议统一错误层级：

| 层级 | 示例 | 用户可读表达 |
|------|------|--------------|
| Tool unavailable | MCP client not found | 当前工具服务未启动或未配置 |
| Auth missing | API key missing | 凭证未配置到运行环境 |
| Auth rejected | 401/403 | 凭证无效或权限不足 |
| Network failed | ConnectError | 运行环境无法连接外部 API |
| Provider error | rate limit / invalid symbol | 第三方 API 拒绝请求 |
| Formatter mismatch | unknown schema | 工具返回结构暂未适配 |

### 6.4 对金融/交易 MCP 引入更强安全边界

Alpaca 同时支持只读行情、账户查询和交易操作。建议按风险拆分策略：

- read-only：行情、账户、持仓、订单查询，可自动执行
- medium-risk：取消订单、替换订单，需要确认
- high-risk：下单、平仓、期权行权，必须二次确认

确认卡片应展示完整参数：

```text
环境：paper/live
品种：BTC/USD
方向：buy/sell
数量或金额：qty/notional
订单类型：market/limit
有效期：time_in_force
```

### 6.5 改善 observability

建议日志中加入统一 trace 字段：

- `mcp.server`
- `mcp.tool`
- `mcp.request_id`
- `mcp.transport`
- `mcp.is_error`
- `mcp.elapsed_ms`
- `agent.id`
- `channel.id`

注意不要记录 key/secret，也不要把完整交易请求参数无条件写入日志；对 live trading 请求需要脱敏或摘要化。

### 6.6 支持 provider-specific formatter 插件

长期看，`format_known_skill_output` 不应无限膨胀。可以引入：

```rust
trait McpOutputFormatter {
    fn matches(&self, server: &str, tool: &str) -> bool;
    fn format(&self, raw: &str) -> Option<String>;
}
```

然后以模块注册：

```text
formatters/
  alpaca.rs
  okx.rs
  tradingview.rs
  generic.rs
```

这样新增 MCP server 时，不需要继续在 `agent_impl.rs` 中堆 match 分支。

## 7. 新 MCP Server 接入 Checklist

1. 配置 TOML server，敏感信息只使用 `${VAR}` 占位符。
2. 在 `.env.example` 中加入变量名和说明，不填真实值。
3. 确认 stdio/http transport 能加载环境变量和启动 server。
4. 用 `tools/list` 验证工具发现。
5. 为关键 read-only 工具直接调用一次，保存响应结构样例。
6. 为错误响应直接调用一次或构造 fixture，确认错误形状。
7. 如工具返回 JSON，先写 formatter/normalizer，再接入 WebChat。
8. 为成功、空数据、错误数据加单测。
9. 对写操作/交易操作配置 Approval Gate。
10. 重启 Gateway/Agent runtime，确认 WebChat Agent 拿到同一个 MCPManager。

## 8. 本次经验结论

这次问题不是单点 bug，而是 MCP 接入常见的三类边界同时出现：

1. **运行时链路边界**：MCPManager 初始化了，但具体 Agent runtime 未必持有。
2. **协议与业务结构边界**：MCP `content` 是协议层，里面的 JSON 才是 provider 业务层；两层错误和 envelope 需要分别处理。
3. **LLM 与工具执行边界**：LLM 可能生成内部 skill trigger 文本，系统必须兜底执行或显式拒绝，不能直接回给用户。

后续所有 MCP server 接入都应先做“直接 tool call + 响应结构确认 + formatter 单测”，再开放给 ReAct/WebChat 使用。
