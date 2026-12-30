# 粉象 A2A 接入与使用说明

粉象购物省钱管家同时提供两种在线服务：

| 能力 | 协议 / 端点 | 鉴权 |
|---|---|---|
| 公开 MCP（9 个只读工具） | Streamable HTTP `https://api.fenxianglife.com/njia/mcp` | 免 Key 可匿名调用（每 IP 每分钟 60 次，返回精简 Markdown） |
| A2A 智能体 | JSON-RPC `https://api.fenxianglife.com/njia/open/a2a`（`message/stream` SSE） | 请求头 `X-Api-Key`（或 `Authorization: Bearer <Key>`） |
| A2A Agent Card（0.2.6） | `https://api.fenxianglife.com/njia/open/a2a/.well-known/agent.json` | 公开可读，无需 Key |
| A2A 1.0 Agent Card | `https://api.fenxianglife.com/njia/open/a2a/.well-known/agent-card.json` | 公开可读，无需 Key |

## 申请与配置 API Key

1. 打开粉象AI开放平台 `https://ai.fenxianglife.com` 自助申请 API Key。
2. 不要把 Key 写进公开仓库、插件包或聊天记录。按所用宿主选择安全配置方式：
   - 环境变量：设置 `FENXIANG_A2A_API_KEY=<你的 Key>`；
   - CLI 单次调用：`--api-key` 参数（仅限本机交互终端，注意 shell 历史记录）。
   - 说明：配置方式仅以上两种（及用户自建 stdio MCP 配置 `env` 中设置该环境变量）；若宿主插件包 manifest 显式声明了 `userConfig` 凭据字段（如 ZCode 插件包）可由宿主注入该环境变量；未声明 `userConfig` 的包（如 MiniMax 插件包）仅使用上述环境变量或 `--api-key`。

## 方式一：MCP stdio 桥（用户自行在宿主 MCP 配置中添加本脚本后可用）

> 注意：本包 manifest 未随包自动注册此 stdio MCP 桥。只有用户在自己的宿主 MCP 配置中手动添加了下方 `command`/`args`/`env` 配置后，宿主工具列表才会出现 `fenxiang_a2a_ask` 与 `fenxiang_a2a_agent_card`；未添加时请用方式二 CLI 调用。

包内脚本 `fenxiang_a2a.py mcp` 是一个标准 MCP stdio 服务器，把 A2A 智能体封装成两个 MCP 工具：

- `fenxiang_a2a_ask`：入参 `query`（必填，问题/型号/链接/淘口令）、`context_id`（可选，多轮会话上下文）；
- `fenxiang_a2a_agent_card`：无需参数、无需 Key，返回 Agent Card JSON。

MCP 配置示例（命令用 `python3`，环境变量由用户在宿主侧安全配置）：

```json
{
  "mcpServers": {
    "fenxiang-a2a": {
      "type": "stdio",
      "command": "python3",
      "args": ["<包内 fenxiang_a2a.py 的路径>", "mcp"],
      "env": { "FENXIANG_A2A_API_KEY": "<用户自己的 Key>" }
    }
  }
}
```

## 方式二：脚本 CLI 直接调用（Skill 内兜底）

```bash
# 查看 Agent Card（免 Key）
python3 fenxiang_a2a.py agent-card

# 提问（推荐 --json-stdin 传 UTF-8 JSON，避免不可信文案经 shell 展开；自动读环境变量 FENXIANG_A2A_API_KEY）
python3 fenxiang_a2a.py ask --json-stdin <<'EOF'
{"query":"iPhone 17 Pro 256G 现在买还是再等等？"}
EOF

# 多轮追问（--json-stdin 内携带服务端返回的 context_id；支持 argv 数组的宿主也可直接传 ["python3", "<脚本路径>", "ask", "<问题>", "--context-id", "<id>"]，不经 shell 拼接）
python3 fenxiang_a2a.py ask --json-stdin <<'EOF'
{"query":"那京东自营呢","context_id":"<contextId>"}
EOF
```

注意：

- A2A 由大模型生成自然语言与 Markdown 表格结论，单次请求通常 5~30 秒返回；脚本 `--timeout` 默认 120 秒、上限 120 秒（与宿主 MCP 声明超时一致），无无限重试。
- A2A 是只读咨询与导购，不下单、不支付、不查询个人订单与售后。
- 未配置 Key 时 A2A 会明确返回未配置提示（不会伪造结果）；此时请优先使用免 Key 的公开 MCP 工具完成比价与选品。

## 返回值、多轮 contextId 与失败语义

- 成功返回时：`contextId` 只返回服务端在响应中确认的标识（顶层或内嵌 message/task/status.message；多帧时以服务端最新给出的为准），若服务端未返回任何可确认的 `contextId` 则返回空字符串（不拿本地生成的随机请求 UUID 冒充服务端返回值）。CLI 有值时默认在正文后单独一行输出 `contextId: <服务端 contextId>`，加 `--json` 则输出 `{"contextId": "...", "text": "..."}`；MCP 桥接工具 `fenxiang_a2a_ask` 有值时返回末尾带 `contextId: <id>` 文本，并在 `structuredContent` 中返回 `contextId` 与 `text`。追问时将上一轮服务端确认的 `contextId` 通过 `--json-stdin` 的 `context_id`（CLI）或 `context_id`（MCP）显式传回。
- 失败语义：服务端返回 `failed`、`rejected`、`canceled` 终态、HTTP 401/403、超时截断或未到达完成终态的提前结束时，一律按错误处理（MCP `isError=true` 且不混入部分正文；CLI 向 stderr 输出原因并以退出码 1 结束），不会把失败或截断的部分正文伪装成成功答案。

离线回归自检（无网络、无需 Key）：`python3 scripts/test_fenxiang_a2a.py`，覆盖直接 Message JSON/SSE 解析、失败终态与截断拒绝、多轮 contextId 写回 `message.contextId`、CR/LF 非法 Key 拒绝且不泄露。
