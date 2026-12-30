#!/usr/bin/env python3
"""粉象 MCP Streamable HTTP 最小客户端（仅标准库）。

用法：
  python3 fenxiang_mcp.py buy_advice '{"goodsUrl":"<商品链接或分享文案>"}'
  python3 fenxiang_mcp.py compare_by_name '{"productName":"iPhone 17 Pro 256G"}'
  python3 fenxiang_mcp.py tools/list
  python3 fenxiang_mcp.py initialize        # 看服务端下发的使用说明
  python3 fenxiang_mcp.py prompts/list

环境变量：
  FENXIANG_MCP_URL          默认 https://api.fenxianglife.com/njia/mcp（仅支持 https）
  FENXIANG_MCP_CHANNEL      渠道（workbuddy、doubao 等），渠道包里已写好，一般不用设
  FENXIANG_MCP_API_KEY      粉象AI开放平台的 API Key，在 https://ai.fenxianglife.com 申请（测试 Key 免费）。
                            可以不填：不带 Key 时同一 IP 每分钟最多 60 次，只返回 Markdown 结论。
                            Key 只会发送到 fenxianglife.com 的 HTTPS 地址

TLS：严格校验证书；证书链报错时用 SSL_CERT_FILE 指定系统 CA。
"""

import argparse
import contextlib
import itertools
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import fx_client_common as fx_common

MAX_MCP_STREAM_BYTES = 16 * 1024 * 1024
DEFAULT_URL = "https://api.fenxianglife.com/njia/mcp"
# 渠道包打包时由 build.py 写入（需求 CALL-20）：WorkBuddy、豆包的包分别是 workbuddy、doubao，GitHub 的为空；
# 也可以用环境变量 FENXIANG_MCP_CHANNEL 指定。请求地址带上 ?channel=，服务端才认得出官方渠道
DEFAULT_CHANNEL = ""
SKILL_VERSION = "1.1.11"
USER_AGENT = "fenxiang-saving-assistant-skill/" + SKILL_VERSION
APPLY_URL = "https://ai.fenxianglife.com"
TOOLS = (
    "buy_advice", "batch_analyze", "compare_by_name", "recommend_goods",
    "goods_search", "history_price", "compare_price", "saving_plan", "waimai_coupon",
)
META_COMMANDS = ("tools/list", "tools_list", "list", "prompts/list", "prompts_list", "initialize")
TRUSTED_DOMAIN = "fenxianglife.com"


class McpError(RuntimeError):
    pass


def is_https_url(url):
    return fx_common.is_https_url(url)


def is_trusted_url(url):
    """API Key 只允许发往 fenxianglife.com 及其子域名的 HTTPS 地址。"""
    return fx_common.is_trusted_url(url)


class _TrustedRedirectHandler(fx_common.CredSafeRedirectHandler):
    """MCP 重定向：默认遵守公共规则，保留免密访问自定义 HTTPS 地址能力，跨主机统一剥离凭据头。"""

    def __init__(self):
        super().__init__(allow_custom_https=True)


def validate_api_key(key):
    """凭据边界校验：复用公共字符规则（供 McpClient 构造函数对直接调用者校验一次）。"""
    try:
        return fx_common.validate_api_key_chars(key)
    except fx_common.ClientKeyError as error:
        raise McpError(str(error)) from error


def _pick_matched_rpc_response(obj, req_id):
    """只接受 id 与本次请求一致且明确带 result 或 error 的响应；通知与错 ID 返回 None 表示继续等待。"""
    if not isinstance(obj, dict):
        raise McpError("JSON-RPC 响应帧不是 JSON 对象")
    if obj.get("id") != req_id:
        return None
    if "result" not in obj and "error" not in obj:
        return None
    return obj


class McpClient:
    def __init__(self, url, api_key, timeout=60):
        if not is_https_url(url):
            raise McpError("MCP 地址必须是 https 地址，当前是 %s" % url)
        if api_key and not is_trusted_url(url):
            raise McpError("为保护 API Key，只允许发往 fenxianglife.com 的 HTTPS 地址；"
                           "请改用官方地址 %s，或去掉 Key 后再访问自定义地址" % DEFAULT_URL)
        self.url = url
        self.api_key = validate_api_key(api_key)
        self.timeout = timeout
        self._opener = urllib.request.build_opener(_TrustedRedirectHandler())
        self._ids = itertools.count(1)

    def _read_sse_matching(self, response, req_id, deadline):
        """SSE 增量按事件边界读取（支持多行 data 拼接），拿到匹配当前请求 ID 的 result/error 立即结束并关闭。"""
        try:
            with contextlib.closing(fx_common.iter_lines_bounded(response, deadline, MAX_MCP_STREAM_BYTES)) as lines:
                with contextlib.closing(fx_common.iter_sse_data_events(lines)) as events:
                    for data in events:
                        if data.strip() == "[DONE]":
                            break
                        try:
                            obj = json.loads(data)
                        except ValueError as error:
                            raise McpError("SSE 业务事件 JSON 解析失败，拒绝按残缺事件流返回") from error
                        matched = _pick_matched_rpc_response(obj, req_id)
                        if matched is not None:
                            return matched
        except fx_common.StreamBudgetError as error:
            raise McpError("MCP SSE 响应超出总时间预算") from error
        except fx_common.StreamProtocolError as error:
            raise McpError(str(error)) from error
        return None

    def rpc(self, method, params=None):
        req_id = next(self._ids)
        payload = {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}}
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "User-Agent": USER_AGENT,
        }
        if self.api_key:
            headers["Authorization"] = "Bearer " + self.api_key
        request = urllib.request.Request(
            self.url,
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        timeout_s = min(max(float(self.timeout), 1.0), 300.0)
        deadline = time.monotonic() + timeout_s
        response = None
        handed_to_reader = False
        try:
            response = fx_common.open_with_deadline(self._opener.open, request, deadline)
            content_type = response.headers.get("Content-Type", "")
            if "text/event-stream" in content_type.lower():
                handed_to_reader = True
                data = self._read_sse_matching(response, req_id, deadline)
            else:
                handed_to_reader = True
                body = fx_common.read_body_bounded(response, deadline, MAX_MCP_STREAM_BYTES)
                try:
                    data = json.loads(body)
                except ValueError as error:
                    raise McpError("MCP 非流式响应不是合法 JSON") from error
                data = _pick_matched_rpc_response(data, req_id)
        except urllib.error.HTTPError as error:
            try:
                body = error.read().decode("utf-8", errors="replace")
            except Exception:
                body = ""
            raise McpError(http_error_message(error.code, body, error.headers.get("Retry-After"),
                                              bool(self.api_key))) from error
        except fx_common.StreamBudgetError as error:
            raise McpError("MCP 响应超出总时间预算（连接、响应头或正文读取超时）") from error
        except fx_common.StreamProtocolError as error:
            raise McpError(str(error)) from error
        except McpError:
            raise
        except (urllib.error.URLError, OSError) as error:
            raise McpError("connection failed: %s" % error) from error
        finally:
            if response is not None and not handed_to_reader:
                fx_common.close_bounded(response, budget=1.0)

        if data is None:
            raise McpError("未收到匹配请求 ID 的 JSON-RPC 响应（仅收到通知、响应 ID 不匹配或连接提前结束）")
        if isinstance(data, dict) and data.get("error"):
            raise McpError(json.dumps(data["error"], ensure_ascii=False))
        result = data.get("result") if isinstance(data, dict) else None
        return result if result is not None else {}

    def initialize(self):
        return self.rpc("initialize", {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "fenxiang-skill-script", "version": SKILL_VERSION},
        })

    def list_tools(self):
        result = self.rpc("tools/list")
        return result.get("tools") or []

    def list_prompts(self):
        result = self.rpc("prompts/list")
        return result.get("prompts") or []

    def call_tool(self, name, arguments):
        if name not in TOOLS:
            raise McpError("不支持的工具 %s（只允许：%s）" % (name, "、".join(TOOLS)))
        result = self.rpc("tools/call", {"name": name, "arguments": arguments})
        if result.get("isError"):
            raise McpError(_first_text(result) or "tool returned isError=true")
        text = _first_text(result)
        structured = result.get("structuredContent")
        return text, parse_text(text), structured


def http_error_message(status, body, retry_after=None, has_key=False):
    """鉴权、限流错误给出可读提示，带上服务端的 code、message 和 requestId，方便反馈。"""
    try:
        data = json.loads(body)
    except (TypeError, json.JSONDecodeError):
        data = None
    if not isinstance(data, dict):
        return "HTTP %s: %s" % (status, (body or "")[:500])
    detail = "HTTP %s，code %s：%s" % (status, data.get("code"), data.get("message"))
    if data.get("requestId"):
        detail += "（requestId %s）" % data["requestId"]
    wait = " %s 秒" % retry_after if retry_after else "一会儿"
    if status == 401:
        hint = ("API Key 无效：检查 FENXIANG_MCP_API_KEY，Key 重置后要换成新的" if has_key
                else "这个接口需要 API Key，在 %s 申请后设置 FENXIANG_MCP_API_KEY" % APPLY_URL)
    elif status == 403:
        hint = "API Key 已暂停、停用，或没有开通这项能力：到 %s 的工作台处理" % APPLY_URL
    elif status == 429:
        hint = ("调用太快或本月额度用完：等%s再试，额度用完要等下月 1 日" % wait if has_key
                else "不带 API Key 时同一 IP 每分钟最多 60 次：等%s再试，或在 %s 申请 API Key" % (wait, APPLY_URL))
    else:
        return detail
    return "%s。%s" % (hint, detail)


def _first_text(result):
    content = result.get("content") or []
    for block in content:
        if isinstance(block, dict) and block.get("type") == "text":
            return block.get("text")
    return None


def parse_text(text):
    if not text:
        return None
    try:
        data = json.loads(text)
    except (TypeError, json.JSONDecodeError):
        return None
    if isinstance(data, str):
        try:
            return json.loads(data)
        except json.JSONDecodeError:
            return data
    return data


def load_api_key(path=None):
    """读取边界统一处理首尾空白；字符校验交给 McpClient 构造函数一次完成，避免正常链路重复检查。"""
    key = os.environ.get("FENXIANG_MCP_API_KEY", "").strip()
    if not key and path:
        with open(os.path.expanduser(path), "r", encoding="utf-8") as handle:
            key = handle.read().strip()
    return key


def build_client(args):
    url = with_channel(args.url or os.environ.get("FENXIANG_MCP_URL") or DEFAULT_URL,
                       os.environ.get("FENXIANG_MCP_CHANNEL") or DEFAULT_CHANNEL)
    return McpClient(url, load_api_key(args.api_key_file), timeout=args.timeout)


def with_channel(url, channel):
    """地址里还没有 channel 时带上（渠道包的 Skill 由 build.py 写好 DEFAULT_CHANNEL）。"""
    if not channel or "channel=" in url:
        return url
    return url + ("&" if "?" in url else "?") + "channel=" + channel


configure_utf8_stdio = fx_common.configure_utf8_stdio


def load_tool_arguments(args):
    """从位置参数、--json-file（兼容 UTF-8 BOM）或 --json-stdin 读取工具参数 JSON 对象，三种方式互斥。"""
    has_file = bool(args.json_file)
    has_stdin = bool(args.json_stdin)
    if (1 if args.arguments is not None else 0) + (1 if has_file else 0) + (1 if has_stdin else 0) > 1:
        raise McpError("位置参数 JSON、--json-file 与 --json-stdin 三种传参方式只能任选一种")

    try:
        if has_file:
            with open(os.path.expanduser(args.json_file), "r", encoding="utf-8-sig") as handle:
                raw = handle.read()
        elif has_stdin:
            stream = sys.stdin
            if hasattr(stream, "buffer"):
                raw = stream.buffer.read().decode("utf-8")
            else:
                raw = stream.read()
        else:
            raw = args.arguments if args.arguments is not None else "{}"
        arguments = json.loads(raw)
    except (ValueError, OSError) as error:
        raise McpError(
            "工具参数不是合法 UTF-8 JSON（Windows PowerShell 5.1 内联 JSON 易被剥离双引号，建议改用 --json-file 或 --json-stdin）: %s"
            % type(error).__name__
        ) from error

    if not isinstance(arguments, dict):
        raise McpError("工具参数 JSON 必须是 JSON 对象（如 {\"productName\":\"iPhone 17 Pro 256G\"}）")
    return arguments


def main():
    configure_utf8_stdio()
    parser = argparse.ArgumentParser(description="粉象 MCP HTTP 客户端")
    parser.add_argument("tool", help=" / ".join(TOOLS) + " / tools/list / prompts/list / initialize")
    parser.add_argument("arguments", nargs="?", default=None, help="工具参数 JSON（默认 {}；Windows PowerShell 5.1 推荐改用 --json-file 或 --json-stdin）")
    parser.add_argument("--json-file", help="从 UTF-8 JSON 文件读取工具参数（兼容 UTF-8 BOM，避免命令行引号转义）")
    parser.add_argument("--json-stdin", action="store_true", help="从标准输入读取 UTF-8 JSON 工具参数（避免命令行引号转义）")
    parser.add_argument("--url", help="MCP 地址，默认 FENXIANG_MCP_URL 或生产地址")
    parser.add_argument("--api-key-file", help="只包含 API Key 的文件")
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--pretty", action="store_true", help="尝试格式化 JSON 输出")
    args = parser.parse_args()

    try:
        if args.tool not in TOOLS and args.tool not in META_COMMANDS:
            raise McpError("不支持的工具或命令 %s（只允许 9 个查询工具，或 %s）"
                           % (args.tool, " / ".join(META_COMMANDS)))
        client = build_client(args)
        if args.tool in ("tools/list", "tools_list", "list"):
            for tool in client.list_tools():
                print("%s\t%s" % (tool.get("name"), tool.get("title") or ""))
            return 0
        if args.tool in ("prompts/list", "prompts_list"):
            for prompt in client.list_prompts():
                print("%s\t%s" % (prompt.get("name"), prompt.get("title") or ""))
            return 0
        if args.tool == "initialize":
            result = client.initialize()
            info = result.get("serverInfo") or {}
            print("%s %s" % (info.get("name"), info.get("version")))
            print(result.get("instructions") or "")
            return 0

        arguments = load_tool_arguments(args)
        text, parsed, structured = client.call_tool(args.tool, arguments)
        if args.pretty and parsed is not None:
            print(json.dumps(parsed, ensure_ascii=False, indent=2))
        elif args.pretty and structured is not None:
            print(json.dumps(structured, ensure_ascii=False, indent=2))
        else:
            print(text if text is not None else json.dumps(structured, ensure_ascii=False))
        return 0
    except McpError as error:
        print("ERROR: %s" % error, file=sys.stderr)
        return 1
    except Exception as error:
        print("ERROR: 请求执行失败（异常类型 %s）；为防凭据泄露不回显原始异常详情" % type(error).__name__, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
