# 粉象购物省钱管家 MiniMax Plugin

版本：1.1.11 ｜ 提供方：粉象生活（杭州粉象家科技有限公司）

## 能力

- **MCP（`fenxiang.mcp.json`）**：连接粉象公开 Streamable HTTP MCP `https://api.fenxianglife.com/njia/mcp`，包含 `buy_advice`、`batch_analyze`、`compare_by_name`、`recommend_goods`、`goods_search`、`history_price`、`compare_price`、`saving_plan`、`waimai_coupon` 共 9 个只读工具。免 Key 可调用，不需要 OAuth。
- **Skill（`skills/fenxiang-saving-assistant`）**：导购路由、证据纪律与表达规范，内置 `scripts/fenxiang_mcp.py` 脚本兜底。
- **A2A 接入**：A2A 端点 `https://api.fenxianglife.com/njia/open/a2a`（`X-Api-Key` 鉴权）与公开 Agent Card `https://api.fenxianglife.com/njia/open/a2a/.well-known/agent.json`。包内 `scripts/fenxiang_a2a.py` 同时是 A2A CLI 与 MCP stdio 桥（`python3 .../fenxiang_a2a.py mcp`），用户可在自己的运行环境中设置 `FENXIANG_A2A_API_KEY` （在 https://ai.fenxianglife.com 自助申请）后使用。包内不写入任何 Key 或凭据。

## 历史价摘要与价格曲线说明

- 默认免 Key 公开 MCP 提供**历史价格摘要**（历史最低价等摘要结论）；**完整历史价格曲线需开放平台正式 Key**。已配置正式 Key（`FENXIANG_MCP_API_KEY`）且用户明确要求曲线时，通过携带该 Key 的脚本或已授权 Key 的调用入口获取。

## 网络与隐私

- 默认目标地址：脚本默认兜底只向官方 `https://api.fenxianglife.com/njia/mcp` 发送 MCP 查询，向 `https://api.fenxianglife.com/njia/open/a2a` 发送 A2A 查询（A2A 脚本强制只允许 `fenxianglife.com` 受信 HTTPS 地址），并读取公开 Agent Card。
- 自定义 MCP 地址（用户显式选择的独立模式）：若用户显式设置 `FENXIANG_MCP_URL` 或 `--url` 为其他 HTTPS 地址，MCP 查询数据（去敏后的型号、购物需求、商品链接）的**实际接收方即为该自定义 HTTPS 地址对应的服务方**；凭据头（Authorization / X-Api-Key）在任何情况下只发往 `fenxianglife.com` 受信地址且跨主机重定向自动剥离，绝不随重定向外泄到非受信站点。
- 外发字段最小化：只发送去敏后的购物需求、型号与商品链接必要部分，主动剔除姓名、手机号、详细地址等无关个人信息；脚本仅在用户显式指定 `--json-file` 时由用户预先提供临时参数文件，脚本本身不写业务文件、不下单、不支付。隐私政策：https://ai.fenxianglife.com/legal/assistant-privacy
