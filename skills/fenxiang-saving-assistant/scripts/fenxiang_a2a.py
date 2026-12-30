#!/usr/bin/env python3
"""粉象购物省钱管家 A2A 客户端与 MCP stdio 桥接（仅标准库）。

CLI 用法：
  python3 fenxiang_a2a.py agent-card
  python3 fenxiang_a2a.py ask "iPhone 17 Pro 256G 现在买还是再等等？"
  python3 fenxiang_a2a.py ask "再帮我对比一下京东自营" --context-id <上轮 contextId>
  python3 fenxiang_a2a.py ask "iPhone 17 256G" --json
  python3 fenxiang_a2a.py mcp        # 作为 MCP stdio 服务器运行（固定 UTF-8 二进制编解码）

环境变量：
  FENXIANG_A2A_API_KEY      粉象 API Key（请求头 X-Api-Key），在 https://ai.fenxianglife.com 申请
  FENXIANG_A2A_URL          默认 https://api.fenxianglife.com/njia/open/a2a（仅允许 fenxianglife.com 的 HTTPS）
  FENXIANG_A2A_CARD_URL     默认 https://api.fenxianglife.com/njia/open/a2a/.well-known/agent.json

安全与正确性约束：
- API Key 只发往 fenxianglife.com 子域名的 HTTPS 地址；跨域或非受信重定向一律拒绝并剥离凭据头。
- failed / rejected / canceled 终态、未完成（working/submitted 等）Task、未确认完成的 EOF/截断均抛 A2AError。
- 流式产物按 artifactId + append 语义合并（append 追加，否则替换）；任务完成与 lastChunk 分开判断。
- MCP stdio 协议帧使用 sys.stdin.buffer / sys.stdout.buffer 固定 UTF-8 编解码，不依赖系统代码页。
"""

import argparse
import contextlib
import json
import os
import queue as queue_mod
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import fx_client_common as fx_common

DEFAULT_ENDPOINT = "https://api.fenxianglife.com/njia/open/a2a"
DEFAULT_CARD_URL = "https://api.fenxianglife.com/njia/open/a2a/.well-known/agent.json"
DEFAULT_TIMEOUT = 120
MAX_TIMEOUT = 120
MAX_SSE_LINES = 20000
MAX_STDIN_LINE_BYTES = 8 * 1024 * 1024
MAX_A2A_STREAM_BYTES = fx_common.MAX_STREAM_BYTES
SKILL_VERSION = "1.1.12"
SERVER_NAME = "fenxiang-a2a"
APPLY_URL = fx_common.APPLY_URL
USER_AGENT = "fenxiang-a2a-client/" + SKILL_VERSION
FAIL_STATES = ("failed", "rejected", "canceled")


class A2AError(RuntimeError):
    pass


def ssl_context():
    cafile = os.environ.get("SSL_CERT_FILE")
    if not cafile and os.path.exists("/etc/ssl/cert.pem"):
        cafile = "/etc/ssl/cert.pem"
    return ssl.create_default_context(cafile=cafile) if cafile else ssl.create_default_context()


def is_https_url(url):
    return fx_common.is_https_url(url)


def is_trusted_url(url):
    """凭据只允许发往 fenxianglife.com 及其子域名的 HTTPS 地址（复用公共规则）。"""
    return fx_common.is_trusted_url(url)


class _TrustedRedirectHandler(fx_common.CredSafeRedirectHandler):
    """A2A 强制仅受信 HTTPS 重定向，跨主机剥离凭据头（复用公共重定向策略）。"""

    def __init__(self):
        super().__init__(allow_custom_https=False)


_OPENER = None


def http_opener():
    global _OPENER
    if _OPENER is None:
        _OPENER = urllib.request.build_opener(
            _TrustedRedirectHandler(),
            urllib.request.HTTPSHandler(context=ssl_context()),
        )
    return _OPENER


def endpoint_url():
    return os.environ.get("FENXIANG_A2A_URL", DEFAULT_ENDPOINT).strip() or DEFAULT_ENDPOINT


def card_url():
    return os.environ.get("FENXIANG_A2A_CARD_URL", DEFAULT_CARD_URL).strip() or DEFAULT_CARD_URL


def validate_api_key(key):
    """纯字符校验（首尾空白在读取边界处理）。"""
    try:
        return fx_common.validate_api_key_chars(key)
    except fx_common.ClientKeyError as error:
        raise A2AError(str(error)) from error


def resolve_api_key(explicit_key=None):
    """读取边界统一 strip 并校验一次凭据，调用方直接使用其返回值不重复校验。"""
    raw = explicit_key if explicit_key is not None else os.environ.get("FENXIANG_A2A_API_KEY", "")
    return validate_api_key(str(raw or "").strip())


def missing_key_message():
    return (
        "A2A 智能体需要 API Key（X-Api-Key）鉴权，当前未检测到有效 Key。\n"
        "获取方式：打开粉象AI开放平台 %s 自助申请 API Key。\n"
        "配置方式：设置环境变量 FENXIANG_A2A_API_KEY，或用 CLI 参数 --api-key 传入（若自行配置了 stdio MCP 桥，也可在该配置 env 中设置）。\n"
        "提示：普通购物比价、历史价、优惠券查询也可直接使用免 Key 的粉象公开 MCP（%s）。"
        % (APPLY_URL, "https://api.fenxianglife.com/njia/mcp")
    )


def part_text(parts):
    texts = []
    for part in parts or []:
        if isinstance(part, dict) and isinstance(part.get("text"), str):
            texts.append(part["text"])
        elif isinstance(part, str):
            texts.append(part)
    return "".join(texts)


def status_message_text(status):
    if not isinstance(status, dict):
        return ""
    msg = status.get("message")
    return part_text(msg.get("parts") if isinstance(msg, dict) else None).strip()


def fail_if_failed_state(state, status):
    if state in FAIL_STATES:
        detail = status_message_text(status) or "服务端未给出具体说明"
        raise A2AError("A2A 任务终态为 %s：%s" % (state, detail))


def extract_task_text(result):
    """提取 Task 的 (正文, 内嵌 contextId, 状态)，供非流式与流式 kind=task 共用。"""
    status = result.get("status") if isinstance(result.get("status"), dict) else {}
    state = status.get("state")
    nested_ctx = None
    if isinstance(result.get("message"), dict):
        nested_ctx = result["message"].get("contextId")
    if isinstance(status.get("message"), dict) and not nested_ctx:
        nested_ctx = status["message"].get("contextId")
    texts = []
    for artifact in result.get("artifacts") or []:
        if isinstance(artifact, dict):
            texts.append(part_text(artifact.get("parts")))
    joined = "".join(texts).strip()
    if not joined:
        joined = status_message_text(status)
    if not joined and isinstance(result.get("message"), dict):
        joined = part_text(result["message"].get("parts")).strip()
    return joined, nested_ctx, state


def _is_direct_message(result):
    if result.get("kind") == "message":
        return True
    return "parts" in result and "status" not in result and result.get("kind") not in ("task", "artifact-update", "status-update")


def extract_context_id(result, current=""):
    """只提取响应中服务端确认的 contextId（顶层或内嵌 task/message/status.message），无则保留已确认值或空串。"""
    if not isinstance(result, dict):
        return current or ""
    nested_task = result.get("task") if isinstance(result.get("task"), dict) else {}
    nested_msg = result.get("message") if isinstance(result.get("message"), dict) else {}
    status = result.get("status") if isinstance(result.get("status"), dict) else {}
    st_msg = status.get("message") if isinstance(status.get("message"), dict) else {}
    for cand in (result.get("contextId"), nested_task.get("contextId"), nested_msg.get("contextId"), st_msg.get("contextId")):
        if isinstance(cand, str) and cand.strip():
            return cand.strip()
    return current or ""


def parse_task_payload(payload, fallback_context_id=None):
    """解析非流式 JSON；contextId 只取服务端确认值（fallback 仅用于调用方沿用的上一轮服务端确认 ID）。"""
    if isinstance(payload, dict) and payload.get("error"):
        err = payload["error"]
        raise A2AError(str(err.get("message", err)) if isinstance(err, dict) else str(err))
    if not isinstance(payload, dict):
        raise A2AError("A2A 非流式响应格式异常")
    result = payload.get("result", payload)
    if not isinstance(result, dict):
        raise A2AError("A2A 非流式 result 格式异常")
    if result.get("error"):
        err = result["error"]
        raise A2AError(str(err.get("message", err)) if isinstance(err, dict) else str(err))

    context_id = extract_context_id(result, "")
    confirmed_fallback = str(fallback_context_id).strip() if fallback_context_id else ""
    if _is_direct_message(result):
        text = part_text(result.get("parts")).strip()
        if not text:
            raise A2AError("A2A 直接 Message 响应未包含文本 parts")
        return text, (context_id or confirmed_fallback)

    status = result.get("status") if isinstance(result.get("status"), dict) else {}
    fail_if_failed_state(status.get("state"), status)
    joined, _, state = extract_task_text(result)
    if state != "completed":
        raise A2AError("A2A 任务尚未完成（当前状态 %s），本次不返回阶段性正文作为最终结果" % (state or "unknown"))
    if not joined:
        raise A2AError("A2A 任务状态 completed，但未返回文本内容")
    return joined, (context_id or confirmed_fallback)


def fetch_agent_card(timeout=30):
    target = card_url()
    if not is_trusted_url(target):
        raise A2AError("Agent Card 地址必须是 fenxianglife.com 的 HTTPS 地址")
    timeout = min(max(float(timeout), 5), MAX_TIMEOUT)
    request = urllib.request.Request(target, headers={"Accept": "application/json", "User-Agent": USER_AGENT})
    try:
        with http_opener().open(request, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise A2AError("获取 A2A Agent Card HTTP 错误 %s" % exc.code)
    except (urllib.error.URLError, ValueError) as exc:
        raise A2AError("获取 A2A Agent Card 失败：%s" % type(exc).__name__)


def _merge_artifact(artifacts_map, artifact_id, piece, append_flag):
    key = str(artifact_id) if artifact_id else "__default__"
    if append_flag is True:
        artifacts_map[key] = artifacts_map.get(key, "") + piece
    else:
        artifacts_map[key] = piece


def _apply_sse_result(result, acc):
    if not isinstance(result, dict):
        return
    acc["context_id"] = extract_context_id(result, acc["context_id"])
    kind = result.get("kind")
    if kind == "message":
        t = part_text(result.get("parts")).strip()
        if t:
            acc["message_texts"].append(t)
        acc["task_completed"] = True
        acc["done"] = True
        return
    if kind == "task":
        status = result.get("status") if isinstance(result.get("status"), dict) else {}
        state = status.get("state")
        fail_if_failed_state(state, status)
        if state in ("input-required", "auth-required"):
            raise A2AError("A2A 任务中断需补充输入或授权（状态 %s），不返回部分产物作为最终答案" % state)
        for art in result.get("artifacts") or []:
            if isinstance(art, dict):
                _merge_artifact(acc["artifacts_map"], art.get("artifactId"), part_text(art.get("parts")), False)
        task_text, _, _ = extract_task_text(result)
        if task_text:
            acc["fallback_texts"].append(task_text)
        if state == "completed":
            acc["task_completed"] = True
        if result.get("final") is True:
            if state != "completed" and not acc["task_completed"]:
                acc["non_completed_terminal"] = state or "unknown"
            acc["done"] = True
        return
    if kind == "artifact-update":
        artifact = result.get("artifact") if isinstance(result.get("artifact"), dict) else {}
        aid = artifact.get("artifactId") or result.get("artifactId")
        append_flag = result.get("append")
        if append_flag is None:
            append_flag = artifact.get("append")
        _merge_artifact(acc["artifacts_map"], aid, part_text(artifact.get("parts")), append_flag)
        if result.get("final") is True:
            if result.get("lastChunk") is False:
                raise A2AError("产物明确未结束（lastChunk=false）却收到 final=true 冲突标志，拒绝作为成功终态")
            acc["artifact_final"] = True
            acc["done"] = True
        return
    if kind == "status-update":
        status = result.get("status") if isinstance(result.get("status"), dict) else {}
        st = status.get("state")
        fail_if_failed_state(st, status)
        if st in ("input-required", "auth-required"):
            raise A2AError("A2A 任务中断需补充输入或授权（状态 %s），不返回部分产物作为最终答案" % st)
        if st == "completed":
            acc["task_completed"] = True
            t = status_message_text(status)
            if t:
                acc["fallback_texts"].append(t)
        if result.get("final") is True:
            if st != "completed" and not acc["task_completed"]:
                acc["non_completed_terminal"] = st or "unknown"
            acc["done"] = True


def parse_sse_response(response, deadline, fallback_context_id=None):
    """按 SSE 空行边界聚合事件（多行 data 用换行拼接），本函数所在流读取器对 response 承担唯一一次关闭。"""
    acc = {
        "context_id": "", "task_completed": False, "artifact_final": False,
        "non_completed_terminal": None, "artifacts_map": {},
        "message_texts": [], "fallback_texts": [], "done": False,
    }
    events_seen = 0
    try:
        with contextlib.closing(fx_common.iter_lines_bounded(response, deadline, MAX_A2A_STREAM_BYTES)) as lines:
            with contextlib.closing(fx_common.iter_sse_data_events(lines)) as events:
                for data in events:
                    text = data.strip()
                    if not text:
                        continue
                    if text == "[DONE]":
                        break
                    events_seen += 1
                    if events_seen > MAX_SSE_LINES:
                        raise fx_common.StreamBudgetError("SSE 事件数超过上限被截断")
                    try:
                        frame = json.loads(data)
                    except ValueError as error:
                        raise A2AError("SSE 业务事件 JSON 解析失败，拒绝交付可能残缺的部分答案") from error
                    if not isinstance(frame, dict):
                        raise A2AError("SSE 业务事件不是 JSON 对象，拒绝交付可能残缺的部分答案")
                    if frame.get("error"):
                        err = frame["error"]
                        raise A2AError(str(err.get("message", err)) if isinstance(err, dict) else str(err))
                    _apply_sse_result(frame.get("result"), acc)
                    if acc["done"]:
                        break
    except fx_common.StreamBudgetError as error:
        raise A2AError("A2A 流式响应因超过总时间预算被截断，未确认完成") from error
    except fx_common.StreamProtocolError as error:
        raise A2AError("A2A 流式响应超字节上限被截断，未确认完成") from error

    if acc["non_completed_terminal"]:
        raise A2AError("A2A 流以非完成终态结束（状态 %s），订阅结束不代表任务成功，不返回部分产物" % acc["non_completed_terminal"])
    if not (acc["task_completed"] or acc["artifact_final"]):
        raise A2AError("A2A 流式响应未确认任务完成即结束（不以订阅结束、lastChunk 或单独 final 标志作为成功依据）")

    merged_text = "".join(acc["artifacts_map"].values()).strip()
    answer = "".join(acc["message_texts"]).strip() or merged_text or "".join(acc["fallback_texts"]).strip()
    if not answer:
        raise A2AError("A2A 任务完成但未返回文本内容")
    return answer, (acc["context_id"] or (str(fallback_context_id).strip() if fallback_context_id else "") or "")


def ask_a2a(query, context_id=None, api_key=None, timeout=DEFAULT_TIMEOUT, url=None):
    """调用 A2A 智能体；流式响应交给 parse_sse_response 唯一关闭，非流式交给 read_body_bounded 唯一关闭。"""
    query = (query or "").strip()
    if not query:
        raise A2AError("提问内容不能为空")
    target_url = (url or endpoint_url()).strip()
    if not is_trusted_url(target_url):
        raise A2AError("为保护 API Key，A2A 请求地址必须是 fenxianglife.com 的 HTTPS 地址（已拒绝非 HTTPS 或非受信域名）")
    timeout = min(max(float(timeout), 1), MAX_TIMEOUT)
    key = resolve_api_key(api_key)
    if not key:
        raise A2AError(missing_key_message())

    prior_confirmed_ctx = str(context_id).strip() if context_id and str(context_id).strip() else ""
    request_ctx_id = prior_confirmed_ctx or str(uuid.uuid4())
    message = {
        "kind": "message",
        "messageId": str(uuid.uuid4()),
        "contextId": request_ctx_id,
        "role": "user",
        "parts": [{"kind": "text", "text": query}],
    }
    body = json.dumps(
        {"jsonrpc": "2.0", "id": str(uuid.uuid4()), "method": "message/stream", "params": {"message": message}},
        ensure_ascii=False,
    ).encode("utf-8")
    request = urllib.request.Request(
        target_url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Accept": "text/event-stream, application/json",
            "X-Api-Key": key,
            "User-Agent": USER_AGENT,
        },
    )
    deadline = time.monotonic() + timeout
    response = None
    handed_to_reader = False
    try:
        response = fx_common.open_with_deadline(http_opener().open, request, deadline)
        content_type = response.headers.get("Content-Type", "")
        handed_to_reader = True
        if "text/event-stream" not in content_type.lower():
            raw = fx_common.read_body_bounded(response, deadline, MAX_A2A_STREAM_BYTES)
            return parse_task_payload(json.loads(raw), prior_confirmed_ctx)
        return parse_sse_response(response, deadline, prior_confirmed_ctx)
    except urllib.error.HTTPError as exc:
        if exc.code == 401 or exc.code == 403:
            raise A2AError("A2A 鉴权失败（HTTP %s）：API Key 无效或未开通 A2A 权限，请到 %s 核对。" % (exc.code, APPLY_URL))
        reason = str(getattr(exc, "reason", "") or exc)
        if "redirect to untrusted origin blocked" in reason:
            raise A2AError("A2A 重定向到非受信地址已被安全策略阻止")
        raise A2AError("A2A 请求 HTTP 错误 %s" % exc.code)
    except fx_common.StreamBudgetError as exc:
        raise A2AError("A2A 连接、响应头或正文读取超出总时间预算被截断") from exc
    except fx_common.StreamProtocolError as exc:
        raise A2AError("A2A 响应超过字节上限被截断") from exc
    except A2AError:
        raise
    except urllib.error.URLError:
        raise A2AError("A2A 网络连接失败（不输出原始底层异常以防凭据回显）")
    except ValueError:
        raise A2AError("A2A 响应 JSON 解析失败（不回显原始报文或异常详情）")
    except Exception as exc:
        raise A2AError("A2A 请求失败（异常类型 %s，未回显原始异常详情）" % type(exc).__name__)
    finally:
        if response is not None and not handed_to_reader:
            fx_common.close_bounded(response, budget=1.0)


TOOLS = [
    {
        "name": "fenxiang_a2a_ask",
        "description": (
            "调用粉象购物省钱管家 A2A 智能体（A2A 0.2.6 JSON-RPC）：适合值不值得买、多平台比价、历史价格、"
            "优惠券与省钱方案等复杂提问。需要环境变量 FENXIANG_A2A_API_KEY（https://ai.fenxianglife.com 申请）。"
            "返回结果附 contextId（structuredContent.contextId），追问时把该 contextId 作为 context_id 传回。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "用户的购物问题、商品型号、链接或淘口令原文"},
                "context_id": {"type": "string", "description": "可选多轮会话 contextId，追问时传上一轮返回的 contextId"},
            },
            "required": ["query"],
        },
    },
    {
        "name": "fenxiang_a2a_agent_card",
        "description": "获取粉象购物省钱管家 A2A Agent Card（公开可读、无需 Key），查看 A2A 端点、协议版本与技能清单。",
        "inputSchema": {"type": "object", "properties": {}},
    },
]


def call_tool(name, arguments):
    """返回 (text, is_error, structured_content)。"""
    arguments = arguments if isinstance(arguments, dict) else {}
    try:
        if name == "fenxiang_a2a_agent_card":
            raw = json.dumps(fetch_agent_card(), ensure_ascii=False, indent=2)
            return raw, False, None
        if name == "fenxiang_a2a_ask":
            text, ctx_id = ask_a2a(str(arguments.get("query", "")), arguments.get("context_id"))
            shown = text + ("\n\ncontextId: %s" % ctx_id if ctx_id else "")
            return shown, False, {"contextId": ctx_id, "text": text}
        return "未知工具：" + str(name), True, None
    except A2AError as exc:
        return str(exc), True, None
    except Exception as exc:
        return "A2A 调用异常：%s" % type(exc).__name__, True, None


def send_mcp(out_bin, out_text, payload):
    raw = json.dumps(payload, ensure_ascii=False)
    if out_bin is not None:
        out_bin.write(raw.encode("utf-8") + b"\n")
        out_bin.flush()
    else:
        out_text.write(raw + "\n")
        out_text.flush()


def _validate_rpc_params(method, msg):
    if "params" in msg and not isinstance(msg["params"], dict):
        return "params 必须是 JSON 对象"
    params = msg.get("params") if isinstance(msg.get("params"), dict) else {}
    if method == "tools/call" and "arguments" in params and not isinstance(params["arguments"], dict):
        return "arguments 必须是 JSON 对象"
    return None


def serve_mcp(stdin=None, stdout=None):
    """MCP stdio 循环：params/arguments 非对象返回 -32602 后继续读下一帧，不终止桥进程。"""
    in_stream = stdin if stdin is not None else sys.stdin
    out_stream = stdout if stdout is not None else sys.stdout
    in_bin = getattr(in_stream, "buffer", None)
    out_bin = getattr(out_stream, "buffer", None)
    in_source = in_bin if in_bin is not None else in_stream

    for line in in_source:
        raw = line.decode("utf-8", errors="replace") if isinstance(line, (bytes, bytearray)) else str(line)
        raw = raw.strip()
        if not raw:
            continue
        if len(raw.encode("utf-8")) > MAX_STDIN_LINE_BYTES:
            send_mcp(out_bin, out_stream, {
                "jsonrpc": "2.0", "id": None,
                "error": {"code": -32600, "message": "Invalid Request: 请求帧超过最大字节上限"},
            })
            continue
        try:
            msg = json.loads(raw)
        except ValueError:
            send_mcp(out_bin, out_stream, {
                "jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"},
            })
            continue
        if not isinstance(msg, dict):
            send_mcp(out_bin, out_stream, {
                "jsonrpc": "2.0", "id": None,
                "error": {"code": -32600, "message": "Invalid Request: 请求必须是 JSON 对象"},
            })
            continue
        method = msg.get("method")
        msg_id = msg.get("id")
        if method and str(method).startswith("notifications/"):
            continue
        if not method and ("result" in msg or "error" in msg):
            continue
        if msg_id is None:
            send_mcp(out_bin, out_stream, {
                "jsonrpc": "2.0", "id": None,
                "error": {"code": -32600, "message": "Invalid Request: 缺少有效 method 或 id"},
            })
            continue
        try:
            param_err = _validate_rpc_params(method, msg)
            if param_err:
                send_mcp(out_bin, out_stream, {
                    "jsonrpc": "2.0", "id": msg_id,
                    "error": {"code": -32602, "message": "Invalid params: " + param_err},
                })
                continue
            params = msg.get("params") if isinstance(msg.get("params"), dict) else {}
            if method == "initialize":
                send_mcp(out_bin, out_stream, {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "protocolVersion": params.get("protocolVersion", "2024-11-05"),
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": SERVER_NAME, "version": SKILL_VERSION},
                        "instructions": (
                            "粉象购物省钱管家 A2A 桥接：A2A 端点 https://api.fenxianglife.com/njia/open/a2a 需要 "
                            "X-Api-Key（环境变量 FENXIANG_A2A_API_KEY）。fenxiang_a2a_agent_card 无需 Key。"
                        ),
                    },
                })
            elif method == "ping":
                send_mcp(out_bin, out_stream, {"jsonrpc": "2.0", "id": msg_id, "result": {}})
            elif method == "tools/list":
                send_mcp(out_bin, out_stream, {"jsonrpc": "2.0", "id": msg_id, "result": {"tools": TOOLS}})
            elif method == "tools/call":
                arguments = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
                text, is_error, structured = call_tool(params.get("name"), arguments)
                result = {"content": [{"type": "text", "text": text}], "isError": is_error}
                if structured is not None:
                    result["structuredContent"] = structured
                send_mcp(out_bin, out_stream, {"jsonrpc": "2.0", "id": msg_id, "result": result})
            else:
                send_mcp(out_bin, out_stream, {"jsonrpc": "2.0", "id": msg_id, "error": {"code": -32601, "message": "Method not found"}})
        except Exception:
            send_mcp(out_bin, out_stream, {
                "jsonrpc": "2.0", "id": msg_id,
                "error": {"code": -32603, "message": "Internal error handling request"},
            })


def _read_ask_from_stdin():
    stream = sys.stdin
    raw = stream.buffer.read().decode("utf-8") if hasattr(stream, "buffer") else stream.read()
    try:
        data = json.loads(raw)
    except ValueError as error:
        raise A2AError("stdin 内容不是合法 UTF-8 JSON（应为 {\"query\":\"...\",\"context_id\":\"...\"}）") from error
    if not isinstance(data, dict):
        raise A2AError("stdin JSON 必须是对象 {\"query\":\"...\"}")
    query = data.get("query")
    if not isinstance(query, str) or not query.strip():
        raise A2AError("stdin JSON 缺少非空字符串 query")
    ctx = data.get("context_id")
    if ctx is not None and not isinstance(ctx, str):
        raise A2AError("stdin JSON 的 context_id 必须是字符串")
    return query, ctx


def main():
    fx_common.configure_utf8_stdio()
    parser = argparse.ArgumentParser(description="粉象购物省钱管家 A2A 客户端 / MCP stdio 桥接")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("mcp", help="以 MCP stdio 服务器方式运行")
    sub.add_parser("agent-card", help="打印公开 Agent Card JSON")
    p_ask = sub.add_parser("ask", help="向 A2A 智能体提问")
    p_ask.add_argument("query", nargs="?", default=None, help="提问文本、商品型号、链接或淘口令（Windows/防 shell 展开推荐改用 --json-stdin）")
    p_ask.add_argument("--json-stdin", action="store_true", help="从标准输入读取 UTF-8 JSON（{\"query\":\"...\",\"context_id\":\"...\"}），不经过 shell 命令拼接")
    p_ask.add_argument("--context-id", default=None, help="可选多轮会话 contextId")
    p_ask.add_argument("--api-key", default=None, help="A2A API Key（默认读 FENXIANG_A2A_API_KEY，不要写进脚本）")
    p_ask.add_argument("--url", default=None, help="A2A JSON-RPC 端点地址（仅允许 fenxianglife.com HTTPS）")
    p_ask.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="总超时秒数（1~120，默认 120）")
    p_ask.add_argument("--json", action="store_true", help="以 JSON 输出 {contextId, text}")
    args = parser.parse_args()

    if args.command == "mcp":
        serve_mcp()
        return
    try:
        if args.command == "agent-card":
            print(json.dumps(fetch_agent_card(), ensure_ascii=False, indent=2))
            return
        if args.command == "ask":
            if args.json_stdin:
                if args.query is not None:
                    raise A2AError("位置 query 与 --json-stdin 不能同时传入")
                query, stdin_ctx = _read_ask_from_stdin()
                context_id = stdin_ctx if stdin_ctx is not None else args.context_id
            else:
                query = args.query or ""
                context_id = args.context_id
            text, ctx_id = ask_a2a(query, context_id=context_id, api_key=args.api_key,
                                   timeout=args.timeout, url=args.url)
            if args.json:
                print(json.dumps({"contextId": ctx_id, "text": text}, ensure_ascii=False, indent=2))
            else:
                print(text)
                if ctx_id:
                    print("\ncontextId: %s" % ctx_id)
            return
    except A2AError as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)
    except Exception as exc:
        print("A2A 执行失败（异常类型 %s，未回显原始异常详情）" % type(exc).__name__, file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
