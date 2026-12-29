# 粉象购物省钱管家 MiniMax Plugin

版本：1.1.10 ｜ 提供方：粉象生活（杭州粉象家科技有限公司）

## 能力

- **MCP（`fenxiang.mcp.json`）**：连接粉象公开 Streamable HTTP MCP `https://api.fenxianglife.com/njia/mcp`，包含 `buy_advice`、`batch_analyze`、`compare_by_name`、`recommend_goods`、`goods_search`、`history_price`、`compare_price`、`saving_plan`、`waimai_coupon` 共 9 个只读工具。免 Key 可调用，不需要 OAuth。
- **Skill（`skills/fenxiang-saving-assistant`）**：导购路由、证据纪律与表达规范，内置 `scripts/fenxiang_mcp.py` 脚本兜底。
- **A2A 接入**：A2A 端点 `https://api.fenxianglife.com/njia/open/a2a`（`X-Api-Key` 鉴权）与公开 Agent Card `https://api.fenxianglife.com/njia/open/a2a/.well-known/agent.json`。包内 `scripts/fenxiang_a2a.py` 同时是 A2A CLI 与 MCP stdio 桥（`python3 .../fenxiang_a2a.py mcp`），用户可在自己的运行环境中设置 `FENXIANG_A2A_API_KEY` （在 https://ai.fenxianglife.com 自助申请）后使用。包内不写入任何 Key 或凭据。

## 网络与隐私

- 仅请求 `https://api.fenxianglife.com`（MCP 与 A2A 查询）与读取公开说明；查询内容（商品型号、链接、预算需求）会发送到粉象服务器做只读检索。
- 不在本地写业务文件、不下单、不支付、不收集姓名手机号。隐私政策：https://ai.fenxianglife.com/legal/assistant-privacy
