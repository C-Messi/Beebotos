# BeeBotOS Agent 全局架构与交互链路

> 基于当前仓库代码阅读整理，重点覆盖 System Prompt 组装、tool use、Skill 渐进式披露、ReAct 循环，以及与 Claude Code、Codex、Hermes Agent、OpenClaw 的对比改进方向。

## 1. 总览

BeeBotOS 当前是一个以 Gateway 为入口、`beebotos_agents` 为核心运行时、Skill/MCP/Workflow/Memory 为扩展层的 Agent OS。核心链路可以概括为：

```text
用户/外部渠道
  -> Gateway Channel/WebChat/Webhook
  -> MessageProcessor: 去重、会话、多模态、工作流匹配、记忆检索
  -> LlmService / GatewayLLMInterface
  -> Agent: 意图分析、Skill 选择、Prompt 组装、ReAct/tool loop
  -> Tool/Skill/MCP/WASM/Workflow 执行
  -> Observation 回填给模型
  -> 最终回复、会话持久化、Memory 回写
```

主要代码入口：

- `apps/gateway/src/services/message_processor.rs`: 渠道消息入口，负责会话、历史、Memory、直接工作流触发。
- `apps/gateway/src/services/agent_runtime_manager.rs`: Gateway 到 Agent runtime 的 LLM 适配，保留 system/user/tool role。
- `crates/agents/src/agent_impl.rs`: Agent 主执行链路，包含 native tool ReAct、Skill 执行、MCP 执行、审批和参数补全。
- `crates/agents/src/prompt/builder.rs`: Hermes-style 动态 prompt 组装和 Skill 渐进式披露。
- `crates/agents/src/skill_matching/*`: LLM-driven 意图分析和 Skill 选择。
- `crates/agents/src/skills/*`: Skill registry、loader、WASM executor、ReAct executor、Knowledge/Code skill executor。
- `crates/agents/src/mcp/skill_bridge.rs`: 将 MCP tools 自动桥接为 BeeBotOS Skills。

## 2. 入口与会话链路

### 2.1 Gateway 消息处理

`MessageProcessor::handle_message` 的顺序是：

1. 按 `platform + message_id` 去重，避免 webhook 或 WebSocket 重复投递。
2. 通过 `SessionManager` 获取或创建渠道会话；WebChat 还会映射/校验 DB session。
3. 调用多模态处理器，拆出文本和图片。
4. 优先识别 `/workflow` 命令和自然语言 workflow 匹配，命中则不进入普通 LLM。
5. 对 "有哪些 skill/你会什么" 这类元问题走快速路径，直接读取 `SkillRegistry`。
6. 将用户消息写入会话历史和数据库。
7. 读取最近 6 轮历史并截断长消息，检索 Memory 上下文。
8. 调用 LLM/Agent，拿到回复后写回历史、数据库、渠道回复和 Memory。

这个入口偏 "多渠道业务助手"：它不只处理代码仓库，而是把 WebChat、Lark、微信、Slack、Workflow、Memory、Skill 市场都接在一起。

### 2.2 LLM 消息适配

Gateway 侧的 `GatewayLLMInterface` 将 `beebotos_agents::communication::Message` 转为 `llm::Message`：

- `metadata.role=system` 的内容会合并为单个 system message。
- `metadata.role=assistant` 保留 assistant 内容和 tool calls。
- `metadata.role=tool` 保留 tool result 和 `tool_call_id`。
- 未显式标注 role 的第一条 `Custom` 消息通常被视为 system。
- `tools_json`、`tool_choice`、`max_tokens`、`model` 可以通过 context 传给底层 `LlmService`。

这让 BeeBotOS 可以在同一套 Agent 逻辑中支持普通 chat、native function calling、降级 prompt calling。

## 3. System Prompt 如何组装

BeeBotOS 目前有两条 prompt 组装路径。

### 3.1 PromptBuilder 路径

`crates/agents/src/prompt/builder.rs` 定义了显式组件化 prompt：

```text
model_instructions
  -> soul
  -> user_profile
  -> project_memory
  -> relevant memories
  -> skills section
  -> tools section
  -> context files
```

组件含义：

- `soul`: 全局人格，类似 Hermes 的 `SOUL.md`。
- `user_profile`: 用户偏好，类似 `USER.md`。
- `project_memory`: 项目约定，类似 `MEMORY.md` 或 `AGENTS.md` 的轻量摘要。
- `memories`: Memory 系统检索出的动态上下文，目前取前 3 条。
- `skills`: Skill 按 L1/L2/L3 不同级别注入。
- `tools`: 工具定义，非 DirectAnswer/MetaQuestion 时才注入。
- `model_instructions`: Kimi/GPT/Claude 等模型特化提示。

`build_with_reasoning` 会在 `MultiStepPlanning` 时追加推理指南，要求模型分析目标、工具顺序和依赖关系。

### 3.2 Agent native ReAct 路径

`Agent::build_react_messages` 为支持 native tool calling 的模型构建 system prompt。内容包括：

- Agent 名称和描述。
- "OpenClaw-style ReAct loop" 指令：能直接答就直接答，需要工具则调用工具、观察结果、继续直到自然最终答复。
- Workspace 根目录和安全边界。
- 工具说明：`read_file`、`list_dir`、`glob`、`grep`、`web_fetch`、`web_search`、`activate_skill`，以及受策略控制的 `write_file`、`edit_file`、`exec`。
- Skill index：由 `build_skill_index_context` 从 `SkillRegistry` 读取启用技能，默认最多 80 个，每个注入 L2 摘要的前 220 字符。
- Active Skill Contexts：当模型调用 `activate_skill` 后，后续轮次会额外注入该 Skill 的 L3 全文。
- Memory：Gateway 提供的 `memory_context` 或 Agent 自己检索到的前 4 条记忆。
- 历史消息和当前用户消息。

这一路径更像 Claude Code/Codex 的工具循环：system prompt 只暴露技能索引，真正的 Skill 全文等模型决定后再激活。

### 3.3 Legacy Skill Catalog 路径

`inject_skill_catalog` 是一条兼容旧执行方式的路径，会在消息最前注入：

```text
[System Context] You have access to the following skills...
INSTRUCTION:
1. When a skill matches the user request, reply ONLY with SKILL:<id>|{"key":"value"}
2. If no skill matches, answer directly.
...
```

这条路径适合不支持 native tool calling 的模型，但风险是模型需要用文本协议输出 `SKILL:<id>|...`，稳定性弱于标准 function calling。

## 4. Tool Use 机制

### 4.1 Native ReAct tools

Agent 内建工具定义在 `builtin_react_tools`：

- Workspace 只读工具：`read_file`、`list_dir`、`glob`、`grep`。
- 受控写/执行工具：`write_file`、`edit_file`、`exec`，由 `controlled_workspace_tools_enabled` 决定是否暴露。
- Skill 上下文工具：`activate_skill`，只激活 Skill 文档，不直接执行技能。
- Web 工具：`web_fetch`、`web_search`，由 `BEEBOTOS_WEB_TOOLS_ENABLED` 控制。

`process_task_react` 的循环：

1. 组装 messages 和 tool definitions。
2. 设置 `tool_choice=auto`、`max_tokens=1600`、`tools_json`。
3. 调用 `llm.call_llm_tool_turn`。
4. 如果没有 tool call，清理模型思考痕迹并返回最终答复。
5. 如果有 tool call，执行 `execute_react_tool_call`。
6. 将 assistant tool call message 和 tool result message 塞回上下文。
7. 如果调用的是 `activate_skill`，立刻把最新 L3 Skill context 作为 system message 追加。
8. 最多跑 `max_rounds.min(10).max(1)` 轮。

### 4.2 Skill 内部工具

Skill 执行器中的通用工具在 `skills/tool_set.rs`：

- `file_read`
- `file_write`
- `file_list`
- `process_exec`
- `bash_shell`
- `web_fetch`
- `skill_call`

`process_exec` 会：

- 阻止明显危险命令，如 `rm -rf /`、`mkfs`、`curl | bash`。
- 将工作目录限制在允许的 Skill 目录下。
- 清空环境变量，只保留 `PATH`。
- 调用 `apply_sandbox` 做 Linux sandbox、rlimit、降权等限制。
- 超时后返回带诊断提示的错误。

这意味着 BeeBotOS 的 Skill 不只是 prompt 包，也可以携带脚本和受限执行环境。

### 4.3 MCP tools

MCP 集成分两层：

1. `apps/gateway/src/handlers/http/mcp.rs` 暴露 HTTP API，可列出 MCP server、列出 tools、调用 tool、手动触发 MCP -> Skill bridge。
2. `crates/agents/src/mcp/skill_bridge.rs` 将 MCP tool 注册成 Skill，ID 形如 `mcp:{server_name}/{tool_name}`。

桥接时会把 MCP JSON Schema 转成 `FunctionDef`，并把 tool name、description、参数描述、中文关键词、领域 tag 写入 `SkillManifest`。这样普通 Skill 选择器也能召回 MCP 工具。

MCP Skill 执行时，`execute_registered_skill` 会：

1. 从输入和参数中组装 arguments。
2. 读取 MCP tool schema。
3. 如果参数不完整，使用 `McpParameterExtractor` 让 LLM 依据 schema 抽取参数。
4. 若仍缺字段，生成 pending parameter form，等待用户补全。
5. 对高风险 MCP Skill 走 approval gate，确认后才执行。
6. 调用 MCP client 的 `call_tool`。
7. 将输出截断到 4000 字符以内，避免上下文爆炸。

## 5. Skill 的渐进式披露与加载

### 5.1 Skill 数据结构

`SkillManifest` 支持：

- 基本元数据：`id`、`name`、`version`、`description`、`author`、`capabilities`、`permissions`、`entry_point`。
- 函数定义：`functions`，包含参数、输出、示例。
- LLM fallback：`prompt_template`、`examples`。
- Skill Matching V2 字段：`when_to_use`、`when_not_to_use`、`activation_examples`、`activation_negative_examples`、`dependencies`。

`RegisteredSkill` 额外保存：

- `enabled`、`usage_count`、`category`、`tags`。
- `l1_index`、`l2_summary`、`l3_full_doc`。
- `lineage`，用于技能演化、版本回滚和质量追踪。

### 5.2 披露级别

`SkillDisclosureLevel` 定义：

- `L0`: 约 10 tokens，只有 skill name。
- `L1`: 约 30 tokens，name + one-liner。
- `L2`: 约 200 tokens，summary。
- `L3`: 约 2000 tokens，完整文档。

`PromptBuilder::build_skills_section` 按意图选择：

- `DirectAnswer`: 不注入技能。
- `MetaQuestion`: 注入 L1 目录。
- `SingleToolCall`: 注入 L1 可用技能。
- `MultiStepPlanning`: 注入 L2 摘要，必要时混入 L1。

`Agent::build_skill_index_context` 是运行时版本：启动时只注入 L2 摘要；模型调用 `activate_skill(skill_id)` 后，`activate_skill_context` 从 registry 拉取 L3 全文并写入 `active_skill_contexts`，后续轮次加载完整上下文。

### 5.3 Skill 选择

`LLMIntentAnalyzer` 先分析用户输入，输出 JSON：

- 是否 direct answer。
- 是否需要 skill。
- 是否需要 planning。
- planning strategy hint。
- entities、constraints、query_summary、confidence。

`SkillSelector` 的流程：

```text
query_summary
  -> SkillRegistry.search_scored 召回 Top-K
  -> LLM ranking 给每个候选打 0-10 分
  -> 分数 >= 5.0 才选择
  -> 依据分数决定披露级别
```

实现特点：

- 缓存 TTL 5 分钟，减少重复 LLM 调用。
- 候选上限默认为 5，减少 ranking prompt 噪声。
- 低召回时 fallback 到 enabled skills。
- 高分但很明确时可能只加载 L2；较不确定时加载 L3。

### 5.4 Skill 执行路径

`execute_registered_skill` 的优先级：

1. MCP Skill: 参数抽取、补全、审批、调用 MCP tool。
2. WASM Skill: 如果有 `skill.wasm`，进入 WASM sandbox，资源限制为内存 128MB、执行 30s、网络 0。
3. Code Skill: 如果 source dir 有 scripts，走 `CodeSkillExecutor` + ReAct tools。
4. Knowledge Skill: 没有脚本则走 `KnowledgeSkillExecutor`，用 SKILL.md 指令作为知识上下文。
5. Legacy LLM fallback: 用 `prompt_template`/description/capabilities 组装 system prompt。
6. Last resort: 传统 `SkillExecutor` 尝试执行 WASM entry point。

这条链路已经有 "规范化 Skill -> 沙箱代码 -> LLM fallback" 的层次，但入口上仍存在 native tools、`SKILL:` 文本协议、V2 selector、plan executor 多套路径并存的问题。

## 6. ReAct 循环

BeeBotOS 中有三类 ReAct。

### 6.1 Native tool ReAct

用于普通 chat/task：

```text
system + history + user
  -> LLM returns content + tool_calls
  -> execute tool
  -> append observation
  -> repeat
  -> final natural answer
```

它依赖模型原生 function calling，工具结果通过 role=`tool` 消息回灌。

### 6.2 Unified JSON ReAct Executor

`skills/unified_react_executor.rs` 用于投资分析、交易表单、多步自主规划等场景。它要求模型每轮输出 JSON：

```json
{
  "thought": "...",
  "action": "call_tool",
  "tool_name": "...",
  "arguments": {},
  "reasoning": "..."
}
```

或者：

```json
{
  "thought": "...",
  "action": "final_answer",
  "final_answer": "..."
}
```

循环特性：

- 默认最多 10 轮。
- 每轮构造历史，包括 thought/action/arguments/observation。
- 检测重复工具和相同参数，避免循环。
- 工具输出超过 4000 字符会截断。
- 解析失败时追加格式纠错 message，让模型重试。
- 达最大轮数后强制模型输出 final answer。

### 6.3 通用 ReActAgent 框架

`runtime/react_framework.rs` 定义更抽象的 `ReActAgent`：

- `Thought -> Action -> Observation -> Reflection`。
- `Action` 支持 ToolUse、FinalAnswer、RequestInfo、Delegate。
- Tool trait 支持 schema 和 async execute。
- 每一步写入 memory。

这更像框架雏形，目前主业务更多走 `process_task_react` 和 `UnifiedReActExecutor`。

## 7. 与 Claude Code、Codex、Hermes、OpenClaw 的对比

### 7.1 Claude Code

Claude Code 官方文档把 agent loop 描述为 `gather context -> take action -> verify results`，并强调工具调用返回的信息会继续喂给下一步决策。它还将文件操作、搜索、执行、Web、代码智能列为内建工具类别，并通过 Skills、MCP、hooks、subagents 扩展核心循环。

BeeBotOS 已具备类似骨架：上下文检索、工具执行、观察回灌、Skill/MCP、workflow、多渠道会话。但对比 Claude Code，有这些提升点：

- 增强 "verify results" 为一等公民：每个工具/Skill 执行后按任务类型自动触发验证策略，如测试、schema 校验、余额/订单二次读取、网页状态确认。
- 增加 checkpoint/rollback：Claude Code 在文件编辑前做本地快照；BeeBotOS 目前对 workspace write、Skill script、MCP side effect 缺统一可回滚记录。
- 统一权限模式：Claude Code 有 Default、Auto-accept edits、Plan mode、Auto mode。BeeBotOS 目前有 approval gate、controlled tools、sandbox、env 开关，但还缺面向用户的全局模式。
- 强化 context observability：类似 `/context` 显示 prompt、history、tools、skills、memory 的 token 占比，帮助诊断上下文污染。
- Subagent 隔离：Claude Code 文档强调 subagents 有独立上下文，完成后返回摘要。BeeBotOS 有 collaboration/spawning/queue 模块，但主交互链路尚未统一暴露为可控 delegation。

### 7.2 Codex

Codex CLI 官方文档强调它是本地终端 coding agent，可以读、改、运行选定目录内代码；Codex 文档还列出 web search、MCP、approval modes、subagents、skills 等能力。Codex Skills 文档明确采用 progressive disclosure：初始上下文只放 name、description、path，决定使用后才读取完整 `SKILL.md`，并对初始 skill list 设置约 2% context 或 8000 字符预算。

BeeBotOS 的 Skill 渐进式披露与 Codex 方向一致，但可以补强：

- 给 Skill index 明确 token/字符预算，而不是固定最多 80 个和每个 220 字符。预算应随模型 context window 动态计算。
- Skill path 应进入初始索引，方便模型知道可加载资源位置；当前更多是 registry 里的 id/summary。
- 增加显式 invocation：支持用户输入 `$skill-name` 或 `/skills` 选择，减少隐式匹配误触发。
- 技能禁用策略下沉到配置文件，类似 Codex `skills.config`，并区分 repo/user/admin/system scope。
- 把 Skill 和 Plugin 分层：Skill 是 SOP/能力，Plugin 是分发包，可携带 MCP 配置、UI metadata、多个 skills。
- 用 local review/subagent 做变更前审查：BeeBotOS 可以把关键高风险操作交给独立 reviewer agent 复核。

### 7.3 Hermes Agent

仓库内 `docs/hermes/agent-format-v1.md` 的重点是规则文档分层：

- `SOUL.md`: 全局人格和沟通规范。
- `AGENTS.md`: 项目级行为规范。
- `MEMORY.md` / `USER.md`: 记忆和偏好。
- 兼容 `CLAUDE.md`、Cursor rules。

BeeBotOS 的 `PromptBuilder` 已经吸收 Hermes 思路，但可以继续提升：

- 明确规则优先级和冲突解决：system > org/admin > project AGENTS > channel policy > user memory > transient context。
- 对 `AGENTS.md`、`CLAUDE.md`、`.cursorrules` 做统一 discovery、hash、缓存和可观测输出。
- 把 "规则" 和 "记忆" 分开存储与注入：规则应稳定且高优先级，Memory 应可召回且可遗忘。
- 支持 compact instructions：当上下文压缩时，哪些规则必须保留，哪些 memory 可摘要。
- 增加规则测试：给一组任务 prompt，检查是否正确遵守项目禁止事项和工具策略。

### 7.4 OpenClaw

仓库内 `docs/openclaw/skill-format-oclaw-v1.md` 和 `skill-composition-format-oclaw-v1.md` 强调：

- Skill 以 `SKILL.md` 为核心，目录化结构。
- description 必须描述触发条件而不是泛泛功能。
- permissions 最小化，未声明权限默认拒绝。
- gates 声明 OS、binary、env 等运行依赖，不满足时 Skill 不可见。
- 组合工作流要显式数据传递、超时、重试、熔断、审计和 replay。

BeeBotOS 已有 Skill registry、composition、workflow、sandbox，但可以补强：

- 增加 gates：Skill 加载时检查 OS、二进制、环境变量、网络能力、账户连接状态，不满足则不进入候选。
- 强制权限声明和 runtime enforcement：当前 `permissions` 字段存在，但工具级权限、网络权限和文件权限仍需统一 enforcement。
- Composition 显式 I/O：避免 "上一步结果" 这类隐式上下文，使用 JSON path 或 artifact id。
- Workflow replay：记录每个 Skill 的输入、输出摘要、耗时、错误、审批、用户确认，支持按 session/task 回放。
- 循环/递归深度限制：`skill_call` 和 composition loop 应共享最大深度、超时和成本预算。

## 8. 当前架构的主要风险点

1. 多套 Agent 路由并存：native ReAct、V2 SkillSelector、legacy `SKILL:`、P2 planning remnants、Unified JSON ReAct 同时存在，行为边界容易漂移。
2. Skill 匹配依赖 LLM，虽然灵活，但需要更强的可解释 trace、离线评测和错误回放。
3. Prompt 预算未完全中心化，Skill index、Memory、tool schema、history 各自截断，容易出现重要信息被挤掉。
4. 权限模型分散在 env、approval gate、tool sandbox、WASM limits、MCP high-risk 判断中，需要统一策略层。
5. 高风险外部动作有审批，但缺完整事务日志、幂等键和执行后验证。
6. ReAct 结果验证还不系统，很多路径满足于 "工具返回成功"。
7. Workspace 与 repo root 的概念需要更清楚，prompt 中说明 `data/workspace` 是当前工作目录，但一些工具/Skill 仍可能需要 repo 级上下文。

## 9. 建议改进路线

### P0: 统一主执行链路

- 定义单一 `AgentRun` 状态机：`ingest -> classify -> retrieve -> assemble_prompt -> decide -> act -> observe -> verify -> final -> persist`。
- 将 native ReAct、Unified JSON ReAct、Skill execution 都挂到同一 trace model。
- 明确 legacy `SKILL:` 只作为不支持 native tools 的 fallback，并加 metrics 观测。

### P1: 中心化 Prompt Budget Manager

- 统一管理 system、rules、tools、skills、memory、history、observations 的预算。
- Skill index 按模型 context window 动态限制，参考 Codex 的 "小比例预算" 思路。
- 给每次请求输出 prompt budget trace：注入了哪些规则、哪些 Skill、哪些 memory、截断了什么。

### P1: 统一权限与审批

- 引入 `CapabilityPolicy`：file read/write、process exec、network、MCP、trading、chain tx、credential access。
- Skill `permissions` 和 OpenClaw-style gates 必须在注册/执行前校验。
- 给用户暴露模式：Plan-only、Ask-before-write、Auto-edit、Full-auto-sandbox、High-risk-confirm。

### P1: Skill 质量与评测

- 每个 Skill 保存 trigger tests、negative tests、schema tests、golden outputs。
- SkillSelector 输出 activation trace：召回候选、LLM 分数、阈值、最终选择、披露级别。
- 对误触发/漏触发做反馈回写，更新 `when_to_use`、negative examples 或 selector calibration。

### P2: 验证与回放

- 建立统一 `VerificationStep`：文件变更跑测试，MCP 查询类复核字段，交易类读取订单状态，链上类查 tx receipt。
- 保存 tool trail 和 artifact，支持按 task/session replay。
- 对外部副作用加入 idempotency key、dry-run preview、post-check。

### P2: Subagent 与隔离上下文

- 将现有 collaboration/spawning/queue 能力接入主 ReAct tool。
- 子 agent 使用独立 context window，只返回摘要、patch、artifact 和 confidence。
- 适合长任务：代码审查、资料搜索、并行候选方案、回归验证。

### P2: Skill/Plugin 分发模型

- 保留 `SKILL.md` 作为能力定义。
- 引入 Plugin manifest 打包多个 Skills、MCP 依赖、UI metadata、权限/gates、版本和签名。
- Skill 市场安装时做 manifest 校验、权限提示、依赖检查和沙箱级别选择。

## 10. 目标形态

理想的 BeeBotOS Agent 链路应收敛为：

```text
Channel Event
  -> Session + Memory + Rules
  -> Intent + Risk + Capability Planning
  -> Prompt Budget Manager
  -> Tool/Skill Index with Progressive Disclosure
  -> ReAct Loop
     -> Tool/Skill/MCP call
     -> Observation
     -> Verification
     -> Policy check / Approval if needed
  -> Final Answer
  -> Trace + Memory + Replay Artifacts
```

这样 BeeBotOS 可以保留自己的优势：多渠道、MCP/Skill 市场、WASM sandbox、交易/链上/DAO 能力，同时吸收 Claude Code/Codex 在 coding agent 上已经跑通的工程经验：上下文预算、权限模式、checkpoint、subagent 隔离、可验证循环和可回放 trace。

## 11. 参考资料

- BeeBotOS 本仓库代码：`apps/gateway/src/services/message_processor.rs`、`apps/gateway/src/services/agent_runtime_manager.rs`、`crates/agents/src/agent_impl.rs`、`crates/agents/src/prompt/builder.rs`、`crates/agents/src/skills/*`、`crates/agents/src/mcp/skill_bridge.rs`。
- BeeBotOS 本仓库文档：`docs/hermes/agent-format-v1.md`、`docs/hermes/skill-format-v1.md`、`docs/openclaw/skill-format-oclaw-v1.md`、`docs/openclaw/skill-composition-format-oclaw-v1.md`。
- Claude Code docs: <https://code.claude.com/docs/en/how-claude-code-works>
- Codex CLI docs: <https://developers.openai.com/codex/cli>
- Codex Skills docs: <https://developers.openai.com/codex/skills>
