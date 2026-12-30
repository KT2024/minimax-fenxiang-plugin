#!/usr/bin/env python3
"""fenxiang_a2a.py / fenxiang_mcp.py / verify.py 关键行为离线回归测试（仅标准库，无网络、无需真实 Key）。

运行方式：python3 scripts/test_fenxiang_a2a.py
"""

import argparse
import contextlib
import io
import json
import os
import subprocess
import sys
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

SCRIPT_DIR = str(Path(__file__).resolve().parent)
sys.path.insert(0, SCRIPT_DIR)
_REPO_SKILL_SCRIPTS = Path(__file__).resolve().parents[2] / "skill" / "scripts"
if not (Path(SCRIPT_DIR) / "fx_client_common.py").is_file() and _REPO_SKILL_SCRIPTS.is_dir():
    sys.path.insert(0, str(_REPO_SKILL_SCRIPTS))
assert (Path(sys.path[0]) / "fx_client_common.py").is_file() or (Path(sys.path[1]) / "fx_client_common.py").is_file(), "fx_client_common.py 必须在加载目录中存在"

import fenxiang_a2a as a2a  # noqa: E402
import fenxiang_mcp as mcp  # noqa: E402
import verify as vfy  # noqa: E402
import fx_client_common as fx_common  # noqa: E402


def sse_bytes(frames):
    lines = []
    for f in frames:
        lines.append("data: " + (f if isinstance(f, str) else json.dumps(f, ensure_ascii=False)) + "\n\n")
    return "".join(lines).encode("utf-8")


class FakeStreamResponse:
    def __init__(self, data_bytes, content_type="text/event-stream", slow_line_delay=None):
        self._lines = data_bytes.splitlines(keepends=True)
        self._idx = 0
        self.headers = {"Content-Type": content_type}
        self._slow_delay = slow_line_delay

    def __iter__(self):
        return self

    def __next__(self):
        if self._idx >= len(self._lines):
            raise StopIteration
        if self._idx == 1 and self._slow_delay:
            time.sleep(self._slow_delay)
        line = self._lines[self._idx]
        self._idx += 1
        return line

    def read(self, n=-1):
        return b"".join(self._lines)

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class FenxiangA2ATests(unittest.TestCase):
    def test_stdio_utf8_on_cp1252_streams(self):
        calls = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize",
             "params": {"protocolVersion": "2025-06-18", "clientInfo": {"name": "测试客户端", "version": "1"}}},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
             "params": {"name": "fenxiang_a2a_ask", "arguments": {"query": "中文提问：哪里买便宜"}}},
        ]
        raw_in = ("\n".join(json.dumps(c, ensure_ascii=False) for c in calls) + "\n").encode("utf-8")
        in_bytes = io.BytesIO(raw_in)
        out_bytes = io.BytesIO()
        stdin_wrapped = io.TextIOWrapper(in_bytes, encoding="cp1252")
        stdout_wrapped = io.TextIOWrapper(out_bytes, encoding="cp1252")

        with mock.patch.object(a2a, "call_tool", return_value=("比价结果：¥5149", False, {"contextId": "ctx-1", "text": "比价结果：¥5149"})) as ct:
            a2a.serve_mcp(stdin=stdin_wrapped, stdout=stdout_wrapped)
            self.assertEqual(ct.call_args[0][1]["query"], "中文提问：哪里买便宜")

        out_raw = out_bytes.getvalue()
        out_lines = [json.loads(x.decode("utf-8")) for x in out_raw.splitlines() if x.strip()]
        self.assertEqual(len(out_lines), 2)
        self.assertEqual(out_lines[1]["result"]["structuredContent"]["contextId"], "ctx-1")
        self.assertEqual(out_lines[1]["result"]["structuredContent"]["text"], "比价结果：¥5149")

        # 子进程级：强制 PYTHONIOENCODING=cp1252 与 LC_ALL=C 也不破坏 UTF-8 stdio
        script_path = str(Path(SCRIPT_DIR) / "fenxiang_a2a.py")
        env = dict(os.environ, PYTHONIOENCODING="cp1252", LC_ALL="C")
        _common_dir = str(Path(fx_common.__file__).resolve().parent)
        env["PYTHONPATH"] = _common_dir + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
        env.pop("FENXIANG_A2A_API_KEY", None)
        req_bytes = (json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                                 "params": {"protocolVersion": "2025-06-18"}}, ensure_ascii=False) + "\n").encode("utf-8")
        proc = subprocess.run([sys.executable, script_path, "mcp"], input=req_bytes,
                              capture_output=True, timeout=15, env=env)
        self.assertEqual(proc.returncode, 0, proc.stderr[:200])
        decoded = json.loads(proc.stdout.decode("utf-8").strip())
        self.assertEqual(decoded["result"]["serverInfo"]["name"], "fenxiang-a2a")

    def test_non_stream_direct_message_parts(self):
        payload = {"jsonrpc": "2.0", "result": {"kind": "message", "contextId": "ctx-json-1",
                                               "parts": [{"kind": "text", "text": "直接 Message 答复"}]}}
        text, ctx = a2a.parse_task_payload(payload)
        self.assertEqual((text, ctx), ("直接 Message 答复", "ctx-json-1"))

    def test_sse_message_branch(self):
        sse = sse_bytes([{"jsonrpc": "2.0", "result": {"kind": "message", "contextId": "ctx-sse-9",
                                                      "parts": [{"kind": "text", "text": "SSE消息正文"}]}}])
        text, ctx = a2a.parse_sse_response(FakeStreamResponse(sse), time.monotonic() + 10)
        self.assertEqual((text, ctx), ("SSE消息正文", "ctx-sse-9"))

    def test_failed_states_not_wrapped_as_success(self):
        sse = sse_bytes([
            {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "artifact": {"artifactId": "a1", "parts": [{"text": "半截价格"}]}}},
            {"jsonrpc": "2.0", "result": {"kind": "status-update", "final": True, "status": {"state": "failed", "message": {"parts": [{"text": "上游超时"}]}}}},
        ])
        with self.assertRaises(a2a.A2AError) as cm:
            a2a.parse_sse_response(FakeStreamResponse(sse), time.monotonic() + 10)
        self.assertIn("failed", str(cm.exception))
        self.assertIn("上游超时", str(cm.exception))
        self.assertNotIn("半截价格", str(cm.exception))

        with mock.patch.object(a2a, "ask_a2a", side_effect=a2a.A2AError("A2A 任务终态为 canceled：取消")):
            out, is_err, _ = a2a.call_tool("fenxiang_a2a_ask", {"query": "测试"})
        self.assertTrue(is_err)

    def test_non_stream_unfinished_task_rejected(self):
        for st in ("working", "submitted"):
            payload = {"jsonrpc": "2.0", "result": {"kind": "task", "status": {"state": st}, "artifacts": [{"parts": [{"text": "阶段正文"}]}]}}
            with self.assertRaises(a2a.A2AError) as cm:
                a2a.parse_task_payload(payload)
            self.assertIn(st, str(cm.exception))

    def test_stream_unfinished_or_lastchunk_only_not_success(self):
        # 仅有 lastChunk 无 final / 无任务完成状态，EOF 后应报错
        sse_last_only = sse_bytes([
            {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "lastChunk": True, "artifact": {"artifactId": "a1", "parts": [{"text": "正文"}]}}}
        ])
        with self.assertRaises(a2a.A2AError):
            a2a.parse_sse_response(FakeStreamResponse(sse_last_only), time.monotonic() + 5)

        # working 状态带进度文本也不当成功
        sse_working = sse_bytes([
            {"jsonrpc": "2.0", "result": {"kind": "status-update", "status": {"state": "working", "message": {"parts": [{"text": "正在分析中"}]}}}}
        ])
        with self.assertRaises(a2a.A2AError):
            a2a.parse_sse_response(FakeStreamResponse(sse_working), time.monotonic() + 5)

        # 线上真实形态：artifact-update 带 lastChunk:true 且 final:true 可正常返回
        sse_final = sse_bytes([
            {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "lastChunk": True, "final": True, "artifact": {"artifactId": "a1", "parts": [{"text": "最终正文"}]}}}
        ])
        text, _ = a2a.parse_sse_response(FakeStreamResponse(sse_final), time.monotonic() + 5)
        self.assertEqual(text, "最终正文")

    def test_artifact_append_replace_merge_semantics(self):
        sse = sse_bytes([
            {"jsonrpc": "2.0", "result": {"kind": "task", "status": {"state": "working"}, "artifacts": [{"artifactId": "a1", "parts": [{"text": "初始"}]}]}},
            {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "append": False, "artifact": {"artifactId": "a1", "parts": [{"text": "替换A"}]}}},
            {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "append": True, "artifact": {"artifactId": "a2", "parts": [{"text": "产物B"}]}}},
            {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "append": True, "artifact": {"artifactId": "a1", "parts": [{"text": "追加A"}]}}},
            {"jsonrpc": "2.0", "result": {"kind": "status-update", "status": {"state": "completed"}, "final": True}},
        ])
        text, _ = a2a.parse_sse_response(FakeStreamResponse(sse), time.monotonic() + 5)
        self.assertEqual(text, "替换A追加A产物B")
        self.assertNotIn("初始", text)

    def test_total_timeout_covers_stalled_next_line_read(self):
        first_line = 'data: {"jsonrpc":"2.0","result":{"kind":"artifact-update","append":true,"artifact":{"artifactId":"a1","parts":[{"text":"第一行"}]}}}\n'
        resp = FakeStreamResponse((first_line + "\n").encode("utf-8"), slow_line_delay=4)
        resp._lines.append(b"data: {}\n\n")
        start = time.monotonic()
        with self.assertRaises(a2a.A2AError) as cm:
            a2a.parse_sse_response(resp, time.monotonic() + 1.2)
        elapsed = time.monotonic() - start
        self.assertIn("截断", str(cm.exception))
        self.assertLess(elapsed, 2.5, "stalled read exceeded total budget: %.2fs" % elapsed)

    def test_untrusted_or_http_url_rejected_before_request(self):
        fake_opener = mock.MagicMock()
        with mock.patch.object(a2a, "http_opener", return_value=fake_opener), \
                mock.patch.dict(os.environ, {"FENXIANG_A2A_API_KEY": "dummy-offline-key"}):
            for bad_url in ("http://api.fenxianglife.com/njia/open/a2a", "https://evil.example.com/a2a", "http://evil.example.com/a2a"):
                with self.assertRaises(a2a.A2AError):
                    a2a.ask_a2a("测试", url=bad_url)
            fake_opener.open.assert_not_called()

    def test_redirect_protection_blocks_untrusted_and_strips_cross_host_key(self):
        handler = a2a._TrustedRedirectHandler()
        req = urllib.request.Request("https://api.fenxianglife.com/njia/open/a2a", method="POST",
                                     headers={"X-Api-Key": "dummy-offline-key"})
        for bad_target in ("http://api.fenxianglife.com/njia/open/a2a", "https://evil.example.com/a2a"):
            with self.assertRaises(urllib.error.HTTPError):
                handler.redirect_request(req, None, 302, "Found", {}, bad_target)
        # 受信但跨子域重定向：剥离凭据头
        ok_req = handler.redirect_request(req, None, 302, "Found", {}, "https://ai.fenxianglife.com/other")
        hdr_names = [k.lower() for k in list(ok_req.headers.keys()) + list(ok_req.unredirected_hdrs.keys())]
        self.assertNotIn("x-api-key", hdr_names)

    def test_multiturn_context_id_roundtrip_into_message_context_id(self):
        sse = sse_bytes([
            {"jsonrpc": "2.0", "result": {"kind": "task", "id": "t1", "contextId": "ctx-server-77", "status": {"state": "working"}}},
            {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "append": True, "lastChunk": True, "artifact": {"artifactId": "a1", "parts": [{"text": "首轮答案"}]}}},
            {"jsonrpc": "2.0", "result": {"kind": "status-update", "status": {"state": "completed"}, "final": True}},
        ])
        sent_bodies = []

        def fake_open(request, timeout=None):
            sent_bodies.append(json.loads(request.data.decode("utf-8")))
            return FakeStreamResponse(sse, "text/event-stream")

        fake_opener = SimpleNamespace(open=fake_open)
        with mock.patch.object(a2a, "http_opener", return_value=fake_opener), \
                mock.patch.dict(os.environ, {"FENXIANG_A2A_API_KEY": "dummy-offline-key"}):
            text1, ctx1 = a2a.ask_a2a("第一轮")
            text2, ctx2 = a2a.ask_a2a("第二轮", context_id=ctx1)
        self.assertEqual(text1, "首轮答案")
        self.assertEqual(ctx1, "ctx-server-77")
        self.assertEqual(ctx2, "ctx-server-77")
        self.assertEqual(sent_bodies[1]["params"]["message"]["contextId"], "ctx-server-77")

    def test_crlf_api_key_rejected_without_leakage(self):
        secret_tail = "SECRETTAIL123"
        bad_key = "prefix\r\n" + secret_tail
        with self.assertRaises(a2a.A2AError) as c1:
            a2a.resolve_api_key(bad_key)
        self.assertNotIn(secret_tail, str(c1.exception))
        with self.assertRaises(mcp.McpError) as c2:
            mcp.McpClient("https://api.fenxianglife.com/njia/mcp", bad_key)
        self.assertNotIn(secret_tail, str(c2.exception))

        env = dict(os.environ, FENXIANG_A2A_API_KEY=bad_key, FENXIANG_MCP_API_KEY=bad_key)
        r1 = subprocess.run([sys.executable, str(Path(SCRIPT_DIR) / "fenxiang_a2a.py"), "ask", "测试"],
                            capture_output=True, text=True, timeout=15, env=env)
        self.assertNotEqual(r1.returncode, 0)
        self.assertNotIn(secret_tail, r1.stdout + r1.stderr)
        r2 = subprocess.run([sys.executable, str(Path(SCRIPT_DIR) / "fenxiang_mcp.py"), "tools/list"],
                            capture_output=True, text=True, timeout=15, env=env)
        self.assertNotEqual(r2.returncode, 0)
        self.assertNotIn(secret_tail, r2.stdout + r2.stderr)


class VerifyScriptTests(unittest.TestCase):
    def test_related_goods_accepted_and_waimai_checks(self):
        self.assertTrue(vfy.compare_name_ok({"relatedGoods": [{"title": "近似款"}]}, None))
        self.assertFalse(vfy.compare_name_ok({"items": [], "suggestions": []}, None))
        self.assertTrue(vfy.waimai_coupon_ok(None, "### 回答要点\n外卖红包入口：美团外卖 [领红包](https://dpurl.cn/xxx)"))
        self.assertFalse(vfy.waimai_coupon_ok(None, "全部平台获取失败，未返回任何入口"))
        self.assertFalse(vfy.waimai_coupon_ok({"message": "暂不可用", "retryable": False}, None))

    def test_verify_reuses_build_client(self):
        fake_client = mock.MagicMock()
        fake_client.initialize.side_effect = RuntimeError("early stop in offline unit test")
        with mock.patch.object(vfy, "build_client", return_value=fake_client) as bc, \
                mock.patch("sys.argv", ["verify.py", "--url", "https://api.fenxianglife.com/njia/mcp", "--timeout", "30"]), \
                contextlib.redirect_stdout(io.StringIO()):
            rc = vfy.main()
        self.assertNotEqual(rc, 0)
        bc.assert_called_once()

    def test_channel_url_parity_with_normal_client(self):
        args = argparse.Namespace(url=mcp.DEFAULT_URL, api_key_file=None, timeout=30)
        with mock.patch.dict(os.environ, {"FENXIANG_MCP_CHANNEL": "unitchannel", "FENXIANG_MCP_API_KEY": ""}):
            client = mcp.build_client(args)
            expected_url = mcp.with_channel(mcp.DEFAULT_URL, "unitchannel")
        self.assertEqual(client.url, expected_url)
        self.assertIn("channel=unitchannel", client.url)


class MiniMaxReview119Tests(unittest.TestCase):
    def test_mcp_cp1252_stream_reconfigured_to_utf8_in_process(self):
        raw_buf = io.BytesIO()
        cp1252_out = io.TextIOWrapper(raw_buf, encoding="cp1252")
        with mock.patch.object(sys, "stdout", cp1252_out):
            mcp.configure_utf8_stdio()
            self.assertEqual(sys.stdout.encoding.lower(), "utf-8")
            print("中文比价结果：京东自营 ¥5149.00", flush=True)
        self.assertIn("中文比价结果：京东自营 ¥5149.00", raw_buf.getvalue().decode("utf-8"))

    def test_mcp_cli_subprocess_cp1252_outputs_chinese_success(self):
        code = (
            "import sys\n"
            "sys.path[:0] = [%r, %r]\n"
            "sys.stdout.reconfigure(encoding='cp1252')\n"
            "sys.stderr.reconfigure(encoding='cp1252')\n"
            "import fenxiang_mcp as m\n"
            "class FakeC:\n"
            "    def call_tool(self, name, args):\n"
            "        return ('中文比价结论：京东自营到手价 ¥5149.00', None, None)\n"
            "m.build_client = lambda args: FakeC()\n"
            "sys.argv = ['fenxiang_mcp.py', 'compare_by_name', '{}']\n"
            "raise SystemExit(m.main())\n"
        ) % (SCRIPT_DIR, str(Path(mcp.__file__).resolve().parent))
        env = dict(os.environ, PYTHONIOENCODING="cp1252", LC_ALL="C")
        proc = subprocess.run([sys.executable, "-c", code], capture_output=True, timeout=20, env=env)
        self.assertEqual(proc.returncode, 0, proc.stderr[:200])
        self.assertIn("中文比价结论：京东自营到手价 ¥5149.00", proc.stdout.decode("utf-8"))

    def test_verify_cli_subprocess_cp1252_outputs_chinese_pass_and_info(self):
        code = (
            "import sys\n"
            "sys.path[:0] = [%r, %r]\n"
            "sys.stdout.reconfigure(encoding='cp1252')\n"
            "sys.stderr.reconfigure(encoding='cp1252')\n"
            "import verify as v\n"
            "class FakeClient:\n"
            "    def initialize(self):\n"
            "        return {'serverInfo': {'name': v.SERVER_NAME}, 'instructions': 'buy_advice 等工具'}\n"
            "    def list_tools(self):\n"
            "        return [{'name': t, 'annotations': {'readOnlyHint': True}} for t in v.TOOLS]\n"
            "    def list_prompts(self):\n"
            "        return [{'name': 'prompt_a'}, {'name': 'prompt_b'}, {'name': 'prompt_c'}, {'name': 'prompt_d'}]\n"
            "    def call_tool(self, name, args):\n"
            "        if name == 'goods_search':\n"
            "            return ('### 回答要点\\n找到以下商品 [去下单](https://example.com/a1) [去下单](https://example.com/a2)', None, None)\n"
            "        if name == 'batch_analyze':\n"
            "            return ('### 回答要点\\n| 商品 | 价格 |\\n|---|---|\\n| A | ¥99.00 |', None, None)\n"
            "        if name == 'buy_advice':\n"
            "            return ('### 回答要点\\n当前到手价 ¥199.00 [去下单](https://example.com/a1)\\n### 数据明细', None, None)\n"
            "        if name == 'waimai_coupon':\n"
            "            return ('### 回答要点\\n美团外卖 [领红包](https://dpurl.cn/abc)', None, None)\n"
            "        return ('### 回答要点\\n历史价 ¥100.00，方案 ¥99.00，价格对比', None, None)\n"
            "v.build_client = lambda args: FakeClient()\n"
            "sys.argv = ['verify.py']\n"
            "raise SystemExit(v.main())\n"
        ) % (SCRIPT_DIR, str(Path(vfy.__file__).resolve().parent))
        env = dict(os.environ, PYTHONIOENCODING="cp1252", LC_ALL="C")
        proc = subprocess.run([sys.executable, "-c", code], capture_output=True, timeout=20, env=env)
        self.assertEqual(proc.returncode, 0, (proc.stdout + proc.stderr)[:500])
        decoded = proc.stdout.decode("utf-8")
        self.assertIn("结果格式：Markdown（不带 Key 或测试 Key）", decoded)
        self.assertIn("summary: passed=", decoded)

    def test_stream_input_required_and_non_completed_final_rejected(self):
        cases = [
            [
                {"kind": "artifact-update", "append": True, "artifact": {"artifactId": "a1", "parts": [{"text": "请告诉我预算"}]}},
                {"kind": "status-update", "final": True, "status": {"state": "input-required"}},
            ],
            [
                {"kind": "artifact-update", "append": True, "artifact": {"artifactId": "a1", "parts": [{"text": "半成品"}]}},
                {"kind": "status-update", "final": True, "status": {"state": "working"}},
            ],
            [
                {"kind": "task", "final": True, "status": {"state": "submitted"}, "artifacts": [{"artifactId": "a1", "parts": [{"text": "排队中正文"}]}]},
            ],
        ]
        for frames in cases:
            wrapped = [{"jsonrpc": "2.0", "result": d} for d in frames]
            sse = sse_bytes(wrapped)
            with self.assertRaises(a2a.A2AError):
                a2a.parse_sse_response(FakeStreamResponse(sse), time.monotonic() + 5)

        inner_done = [{"kind": "artifact-update", "append": True, "artifact": {"artifactId": "a1", "parts": [{"text": "片段"}]}}]
        raw_done = sse_bytes([{"jsonrpc": "2.0", "result": d} for d in inner_done]) + b"data: [DONE]\n\n"
        with self.assertRaises(a2a.A2AError):
            a2a.parse_sse_response(FakeStreamResponse(raw_done), time.monotonic() + 5)

        ok_inner = [
            {"kind": "artifact-update", "append": True, "artifact": {"artifactId": "a1", "parts": [{"text": "最终完整结果"}]}},
            {"kind": "status-update", "final": True, "status": {"state": "completed"}},
        ]
        ok_sse = sse_bytes([{"jsonrpc": "2.0", "result": d} for d in ok_inner])
        text, _ = a2a.parse_sse_response(FakeStreamResponse(ok_sse), time.monotonic() + 5)
        self.assertEqual(text, "最终完整结果")

    def test_non_stream_deadline_covers_slow_body_and_slow_headers(self):
        class SlowJsonResponse:
            headers = {"Content-Type": "application/json"}

            def read(self, n=-1):
                time.sleep(3.0)
                return '{"jsonrpc":"2.0","result":{"kind":"message","parts":[{"text":"慢速正文"}]}}'.encode("utf-8")

            def close(self):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *args):
                self.close()

        with mock.patch.dict(os.environ, {"FENXIANG_A2A_API_KEY": "dummy-offline-key"}):
            with mock.patch.object(a2a, "http_opener", return_value=SimpleNamespace(open=lambda req, timeout=None: (time.sleep(0.7), SlowJsonResponse())[1])):
                start = time.monotonic()
                with self.assertRaises(a2a.A2AError) as cm:
                    a2a.ask_a2a("测试", timeout=1.2)
                self.assertLess(time.monotonic() - start, 2.5)
                self.assertIn("预算", str(cm.exception))

            with mock.patch.object(a2a, "http_opener", return_value=SimpleNamespace(open=lambda req, timeout=None: (time.sleep(1.5), SlowJsonResponse())[1])):
                start = time.monotonic()
                with self.assertRaises(a2a.A2AError) as cm2:
                    a2a.ask_a2a("测试", timeout=1.2)
                self.assertLess(time.monotonic() - start, 2.0)
                self.assertIn("预算", str(cm2.exception))

    def test_waimai_coupon_rejects_pure_failures_accepts_partial_success(self):
        self.assertFalse(vfy.waimai_coupon_ok({"platforms": [
            {"platform": "美团外卖", "message": "领取失败", "retryable": False},
            {"platform": "京东外卖", "message": "获取失败", "retryable": False},
        ]}, None))
        self.assertFalse(vfy.waimai_coupon_ok({"platforms": [
            {"platform": "美团外卖", "message": "领取超时，请重试", "retryable": True},
            {"platform": "淘宝闪购", "message": "暂未取到红包入口", "retryable": True},
        ]}, None))
        self.assertFalse(vfy.waimai_coupon_ok(None, "美团外卖红包领取失败，请稍后重试；京东外卖暂未领取到红包"))
        self.assertFalse(vfy.waimai_coupon_ok(None, "美团外卖可前往 App 领取红包（无链接）"))

        self.assertTrue(vfy.waimai_coupon_ok({"platforms": [
            {"platform": "美团外卖", "message": "暂不可用", "retryable": True},
            {"platform": "京东外卖", "url": "https://u.jd.com/abc", "message": "可领取"},
        ]}, None))
        self.assertTrue(vfy.waimai_coupon_ok(None,
            "美团外卖红包领取失败，请稍后重试；京东外卖 [领红包](https://u.jd.com/abc)"))


class _FakeShutdownSocket:
    """模拟底层 socket：shutdown/close 唤醒阻塞中的 readinto（用于构造真实 BufferedReader 锁竞争场景）。"""

    def __init__(self):
        self.wakeup = threading.Event()
        self.shutdown_called = False

    def shutdown(self, how):
        self.shutdown_called = True
        self.wakeup.set()

    def close(self):
        self.wakeup.set()


class _HalfLineStallRawIO(io.RawIOBase):
    """首次返回非终结字节块（可为空表示直接停顿），随后在服务端半行中途停顿直到底层 socket 被 shutdown。"""

    def __init__(self, sock, first_chunk):
        self._sock = sock
        self._first_chunk = first_chunk
        self._sent_first = False

    def readable(self):
        return True

    def readinto(self, b):
        if not self._sent_first and self._first_chunk:
            self._sent_first = True
            data = self._first_chunk[: len(b)]
            b[: len(data)] = data
            return len(data)
        self._sent_first = True
        self._sock.wakeup.wait(timeout=15.0)
        return 0


class _BufferedHTTPResponseLike:
    """真实 io.BufferedReader 包装并带读取锁的响应：读线程持锁阻塞时 close() 必须等同一读锁。"""

    def __init__(self, raw_io):
        self.buffered = io.BufferedReader(raw_io, buffer_size=64)
        self.fp = self.buffered
        self._io_lock = threading.RLock()
        self.headers = {"Content-Type": "text/event-stream"}

    def __iter__(self):
        return self

    def __next__(self):
        with self._io_lock:
            line = self.buffered.readline()
        if not line:
            raise StopIteration
        return line

    def read(self, n=-1):
        with self._io_lock:
            return self.buffered.read()

    def close(self):
        with self._io_lock:
            self.buffered.close()


class MiniMaxReview1110Tests(unittest.TestCase):
    def test_sse_timeout_does_not_deadlock_on_buffered_reader_close_lock(self):
        first_frame = b'data: {"jsonrpc":"2.0","result":{"kind":"artifact-update","artifact":{"artifactId":"a1","parts":[{"text":"chunk1"}]}}}\n\n'
        ctrl_sock = _FakeShutdownSocket()
        ctrl_resp = _BufferedHTTPResponseLike(_HalfLineStallRawIO(ctrl_sock, first_frame))

        # 有效性对照：证明后台读取持锁阻塞时，直接同步 close() 确实会卡在同一读锁上（单独起对照实例）
        ctrl_reader = threading.Thread(target=lambda: [x for x in ctrl_resp], daemon=True)
        ctrl_reader.start()
        time.sleep(0.3)
        close_done = threading.Event()

        def _sync_close():
            ctrl_resp.close()
            close_done.set()

        threading.Thread(target=_sync_close, daemon=True).start()
        self.assertFalse(close_done.wait(timeout=0.4), "对照失败：读线程持锁阻塞时直接 close() 应当被锁住")
        ctrl_sock.shutdown(0)
        self.assertTrue(close_done.wait(timeout=2.0), "对照清理：中止底层读取后 close 应恢复")

        # 实验组：全新实例跑 parse_sse_response 超时预算，验证先中止底层 socket 再限时 close、主线程不卡锁
        sock = _FakeShutdownSocket()
        resp = _BufferedHTTPResponseLike(_HalfLineStallRawIO(sock, first_frame))
        start = time.monotonic()
        with self.assertRaises(a2a.A2AError) as cm:
            a2a.parse_sse_response(resp, time.monotonic() + 0.6)
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 2.5, "超时退出耗时 %.2fs 超出预算，疑似在 response.close() 上死等锁" % elapsed)
        self.assertIn("预算", str(cm.exception))
        self.assertTrue(sock.shutdown_called, "超时时必须中止底层 socket 阻塞读取")

    def test_non_stream_timeout_aborts_blocked_read_without_close_deadlock(self):
        first_frame = b""  # 非流式一开场就半行停顿
        sock = _FakeShutdownSocket()
        resp = _BufferedHTTPResponseLike(_HalfLineStallRawIO(sock, first_frame))
        resp.headers = {"Content-Type": "application/json"}

        with mock.patch.dict(os.environ, {"FENXIANG_A2A_API_KEY": "dummy-offline-key"}):
            with mock.patch.object(a2a, "http_opener", return_value=SimpleNamespace(open=lambda req, timeout=None: resp)):
                start = time.monotonic()
                with self.assertRaises(a2a.A2AError) as cm:
                    a2a.ask_a2a("测试非流式超时", timeout=0.8)
                elapsed = time.monotonic() - start
        self.assertLess(elapsed, 2.5, "非流式超时退出耗时 %.2fs 超出预算，疑似在 close 上卡锁" % elapsed)
        self.assertIn("预算", str(cm.exception))
        self.assertTrue(sock.shutdown_called)

    def test_mcp_cli_json_file_stdin_and_ps51_quoting(self):
        runner = (
            "import sys, json\n"
            "sys.path[:0] = [%r, %r]\n"
            "import fenxiang_mcp as m\n"
            "m.McpClient.call_tool = lambda self, tool, args: ('ARGS=' + json.dumps(args, ensure_ascii=False, sort_keys=True), None, None)\n"
            "sys.exit(m.main())\n"
        ) % (SCRIPT_DIR, str(Path(mcp.__file__).resolve().parent))

        def run_cli(extra_args, stdin_bytes=None):
            proc = subprocess.run(
                [sys.executable, "-c", runner] + extra_args,
                input=stdin_bytes,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=20,
            )
            out = proc.stdout.decode("utf-8", errors="replace")
            err = proc.stderr.decode("utf-8", errors="replace")
            return proc.returncode, out, err

        # 1) Windows PowerShell 5.1 剥离双引号后的错误 argv（{goodsUrl:...}）必须明确报错退出 1
        rc, out, err = run_cli(["buy_advice", "{goodsUrl:https://example.com/1}"])
        self.assertEqual(rc, 1)
        self.assertIn("不是合法 UTF-8 JSON", err)
        self.assertIn("--json-file", err)

        # 2) PowerShell 5.1 用 '{\"k\":\"v\"}' 经原生命令行解析后还原出的合法 JSON argv 正常通过
        rc2, out2, _ = run_cli(["compare_by_name", '{"productName":"iPhone 17 Pro 256G"}'])
        self.assertEqual(rc2, 0)
        self.assertIn('"productName": "iPhone 17 Pro 256G"', out2)

        # 3) --json-file 支持 UTF-8 BOM（模拟 PS 5.1 Set-Content -Encoding UTF8 写出的 BOM 文件）与中文
        import tempfile
        with tempfile.NamedTemporaryFile(delete=False, suffix=".json") as tf:
            tf.write(b'\xef\xbb\xbf{"productName":"\xe4\xb8\xad\xe6\x96\x87\xe5\x9e\x8b\xe5\x8f\xb7 512G"}')
            tmp_path = tf.name
        try:
            rc3, out3, err3 = run_cli(["compare_by_name", "--json-file", tmp_path])
        finally:
            os.unlink(tmp_path)
        self.assertEqual(rc3, 0, err3)
        self.assertIn("中文型号 512G", out3)

        # 4) --json-stdin 直接读 UTF-8 字节流（中文 JSON 不经过控制台代码页转换）
        stdin_json = '{"goodsUrl":"https://item.jd.com/123.html","note":"中文备注"}'.encode("utf-8")
        rc4, out4, err4 = run_cli(["buy_advice", "--json-stdin"], stdin_bytes=stdin_json)
        self.assertEqual(rc4, 0, err4)
        self.assertIn("中文备注", out4)
        self.assertIn("https://item.jd.com/123.html", out4)

        # 5) 互斥与非对象 JSON 校验
        rc5, _, err5 = run_cli(["buy_advice", "{}", "--json-stdin"], stdin_bytes=b"{}")
        self.assertEqual(rc5, 1)
        self.assertIn("只能任选一种", err5)
        rc6, _, err6 = run_cli(["buy_advice", "--json-stdin"], stdin_bytes=b"[1,2]")
        self.assertEqual(rc6, 1)
        self.assertIn("必须是 JSON 对象", err6)

    def test_skill_doc_powershell51_guidance_and_version(self):
        candidates = [
            Path(SCRIPT_DIR).resolve().parent / "SKILL.md",
            Path(__file__).resolve().parents[2] / "skill" / "SKILL.md",
        ]
        skill_md_path = next((p for p in candidates if p.is_file()), None)
        self.assertIsNotNone(skill_md_path, "未找到 SKILL.md")
        text = skill_md_path.read_text(encoding="utf-8")
        self.assertIn("--json-file", text)
        self.assertIn("--json-stdin", text)
        self.assertIn('PS 5.1', text.replace("PowerShell 5.1", "PS 5.1"))
        self.assertIn('\\"productName\\"', text)


class _HeartbeatSSEStream:
    """先吐一个完整 SSE 响应事件，之后持续返回心跳且永不主动 EOF（测试增量匹配即返回）。"""

    def __init__(self, first_event_lines):
        self._lines = list(first_event_lines)
        self._idx = 0
        self.close_calls = 0
        self.headers = {"Content-Type": "text/event-stream"}

    def readline(self):
        if self.close_calls > 0:
            return b""
        if self._idx < len(self._lines):
            line = self._lines[self._idx]
            self._idx += 1
            return line
        time.sleep(0.05)
        return b": heartbeat-keepalive\n"

    def close(self):
        self.close_calls += 1


class _CountingStreamResponse:
    def __init__(self, data_bytes, content_type="text/event-stream", stall_seconds=0):
        self._data = data_bytes
        self.headers = {"Content-Type": content_type}
        self.close_calls = 0
        self._stall = stall_seconds

    def __iter__(self):
        return self

    def __next__(self):
        if self.close_calls > 0 or not self._data:
            raise StopIteration
        if self._stall:
            time.sleep(self._stall)
        chunk, self._data = self._data[:64], self._data[64:]
        return chunk

    def readline(self):
        if self.close_calls > 0 or not self._data:
            return b""
        idx = self._data.find(b"\n")
        if idx < 0:
            if self._stall:
                time.sleep(self._stall)
            line, self._data = self._data, b""
            return line
        line, self._data = self._data[: idx + 1], self._data[idx + 1:]
        return line

    def read(self, n=-1):
        if self._stall:
            time.sleep(self._stall)
        return b""

    def close(self):
        self.close_calls += 1


def _to_multiline_sse_data(obj, prefix_id=None):
    raw = json.dumps(obj, ensure_ascii=False, indent=2)
    lines = "".join("data: " + ln + "\n" for ln in raw.splitlines())
    return (lines + "\n").encode("utf-8")


class MiniMax510ReviewTests(unittest.TestCase):
    def _fake_mcp_client(self, response, timeout=5):
        client = mcp.McpClient("https://api.fenxianglife.com/njia/mcp", "", timeout=timeout)
        client._opener = SimpleNamespace(open=lambda req, timeout=None: response)
        return client

    def test_1_sse_multiline_data_and_corrupted_event_and_mcp_client(self):
        ev1 = {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "append": True, "artifact": {"artifactId": "a", "parts": [{"text": "第一段"}]}}}
        ev2 = {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "append": True, "artifact": {"artifactId": "a", "parts": [{"text": "第二段"}]}}}
        ev3 = {"jsonrpc": "2.0", "result": {"kind": "status-update", "status": {"state": "completed"}, "final": True}}
        sse = _to_multiline_sse_data(ev1) + _to_multiline_sse_data(ev2) + _to_multiline_sse_data(ev3)
        text, _ = a2a.parse_sse_response(FakeStreamResponse(sse), time.monotonic() + 5)
        self.assertEqual(text, "第一段第二段")

        # MCP 客户端同样按空行事件边界支持多行 data
        mcp_obj = {"jsonrpc": "2.0", "id": 1, "result": {"tools": [{"name": "buy_advice"}]}}
        mresp = FakeStreamResponse(_to_multiline_sse_data(mcp_obj), "text/event-stream")
        client = self._fake_mcp_client(mresp)
        self.assertEqual(client.rpc("tools/list"), {"tools": [{"name": "buy_advice"}]})

        # 多行 JSON-RPC error 事件完整解析出 message
        err_obj = {"jsonrpc": "2.0", "id": 1, "error": {"code": -32001, "message": "多行错误信息详情"}}
        with self.assertRaises(a2a.A2AError) as cm_err:
            a2a.parse_sse_response(FakeStreamResponse(_to_multiline_sse_data(err_obj)), time.monotonic() + 5)
        self.assertIn("多行错误信息详情", str(cm_err.exception))

        # 中间分片损坏后收到完成事件：必须报错，不能静默跳过损坏事件交付残缺答案
        bad_stream = (
            _to_multiline_sse_data(ev1)
            + b"data: {not-valid-json\n\n"
            + _to_multiline_sse_data(ev3)
        )
        with self.assertRaises(a2a.A2AError) as cm_bad:
            a2a.parse_sse_response(FakeStreamResponse(bad_stream), time.monotonic() + 5)
        self.assertIn("解析失败", str(cm_bad.exception))

    def test_2_task_text_fallback_json_vs_sse_parity(self):
        task = {
            "kind": "task", "id": "t1", "contextId": "ctx-t1",
            "status": {"state": "completed", "message": {"parts": [{"text": "有效状态答复"}]}},
            "artifacts": [{"artifactId": "empty", "parts": [{"text": ""}]}],
        }
        json_text, json_ctx = a2a.parse_task_payload({"jsonrpc": "2.0", "result": task})
        sse_payload = dict(task, final=True)
        sse_text, sse_ctx = a2a.parse_sse_response(
            FakeStreamResponse(sse_bytes([{"jsonrpc": "2.0", "result": sse_payload}])), time.monotonic() + 5
        )
        self.assertEqual(json_text, "有效状态答复")
        self.assertEqual(sse_text, json_text)
        self.assertEqual(json_ctx, sse_ctx)

    def test_3_artifact_final_conflicting_last_chunk_false_rejected(self):
        conflict = sse_bytes([
            {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "lastChunk": False, "final": True, "artifact": {"artifactId": "a", "parts": [{"text": "未完"}]}}},
        ])
        with self.assertRaises(a2a.A2AError):
            a2a.parse_sse_response(FakeStreamResponse(conflict), time.monotonic() + 5)

        ok_last = sse_bytes([
            {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "lastChunk": True, "final": True, "artifact": {"artifactId": "a", "parts": [{"text": "完整末帧"}]}}},
        ])
        t1, _ = a2a.parse_sse_response(FakeStreamResponse(ok_last), time.monotonic() + 5)
        self.assertEqual(t1, "完整末帧")

    def test_4_context_id_missing_nested_and_replaced(self):
        no_ctx_sse = sse_bytes([
            {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "final": True, "artifact": {"artifactId": "a", "parts": [{"text": "回答"}]}}},
        ])
        sent = []
        with mock.patch.dict(os.environ, {"FENXIANG_A2A_API_KEY": "dummy-offline-key"}):
            with mock.patch.object(a2a, "http_opener", return_value=SimpleNamespace(open=lambda req, timeout=None: (sent.append(json.loads(req.data)), FakeStreamResponse(no_ctx_sse))[1])):
                text, ctx = a2a.ask_a2a("首次无 contextId 提问")
        self.assertEqual(text, "回答")
        self.assertEqual(ctx, "")
        self.assertNotEqual(ctx, sent[0]["params"]["message"]["contextId"])

        nested_task = {"kind": "task", "status": {"state": "completed", "message": {"contextId": "ctx-nested", "parts": [{"text": "ok"}]}}}
        _, ctx_nested = a2a.parse_task_payload({"jsonrpc": "2.0", "result": nested_task})
        self.assertEqual(ctx_nested, "ctx-nested")

        replaced = sse_bytes([
            {"jsonrpc": "2.0", "result": {"kind": "artifact-update", "contextId": "ctx-A", "append": True, "artifact": {"artifactId": "a", "parts": [{"text": "x"}]}}},
            {"jsonrpc": "2.0", "result": {"kind": "status-update", "contextId": "ctx-B", "status": {"state": "completed"}, "final": True}},
        ])
        _, ctx_r = a2a.parse_sse_response(FakeStreamResponse(replaced), time.monotonic() + 5)
        self.assertEqual(ctx_r, "ctx-B")

    def test_5_slow_headers_budget_late_close_and_subsequent_ok(self):
        late_resp = _CountingStreamResponse(b"")
        good_sse = sse_bytes([{"jsonrpc": "2.0", "result": {"kind": "message", "parts": [{"text": "后续正常"}]}}])
        calls = {"n": 0}

        def fake_open(req, timeout=None):
            calls["n"] += 1
            if calls["n"] == 1:
                time.sleep(2.2)
                return late_resp
            return _CountingStreamResponse(good_sse)

        with mock.patch.dict(os.environ, {"FENXIANG_A2A_API_KEY": "dummy-offline-key"}):
            with mock.patch.object(a2a, "http_opener", return_value=SimpleNamespace(open=fake_open)):
                start = time.monotonic()
                with self.assertRaises(a2a.A2AError) as cm:
                    a2a.ask_a2a("慢响应头测试", timeout=0.6)
                self.assertLess(time.monotonic() - start, 1.8)
                self.assertIn("预算", str(cm.exception))
                time.sleep(2.0)
                self.assertGreaterEqual(late_resp.close_calls, 1, "超时后迟到的响应必须被关闭")
                t2, _ = a2a.ask_a2a("后续请求", timeout=5)
                self.assertEqual(t2, "后续正常")

    def test_6_close_called_exactly_once_per_path(self):
        ok_sse = sse_bytes([{"jsonrpc": "2.0", "result": {"kind": "message", "parts": [{"text": "ok"}]}}])
        r_ok = _CountingStreamResponse(ok_sse)
        a2a.parse_sse_response(r_ok, time.monotonic() + 5)
        self.assertEqual(r_ok.close_calls, 1, "成功流式路径 response.close 必须只调一次")

        stall_sse = b'data: {"jsonrpc":"2.0","result":{"kind":"artifact-update","artifact":{"artifactId":"a","parts":[{"text":"x"}]}}}\n\n'
        r_to = _CountingStreamResponse(stall_sse, stall_seconds=0)
        orig_readline = r_to.readline
        state = {"sent": False}
        def _rl():
            if not state["sent"]:
                state["sent"] = True
                return orig_readline()
            time.sleep(3.0)
            return b""
        r_to.readline = _rl
        with self.assertRaises(a2a.A2AError):
            a2a.parse_sse_response(r_to, time.monotonic() + 0.5)
        time.sleep(0.1)
        self.assertEqual(r_to.close_calls, 1, "超时流式路径 response.close 必须只调一次")

        with mock.patch.dict(os.environ, {"FENXIANG_A2A_API_KEY": "dummy-offline-key"}):
            r_ns_ok = _CountingStreamResponse(b'{"jsonrpc":"2.0","result":{"kind":"message","parts":[{"text":"j"}]}}', "application/json")
            with mock.patch.object(a2a, "http_opener", return_value=SimpleNamespace(open=lambda req, timeout=None: r_ns_ok)):
                a2a.ask_a2a("非流式成功", timeout=5)
            self.assertEqual(r_ns_ok.close_calls, 1)

    def test_7_stdio_invalid_params_32602_and_bridge_continues(self):
        frames = [
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": "bad-params"},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": [1, 2]},
            {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "fenxiang_a2a_agent_card", "arguments": "bad"}},
            {"jsonrpc": "2.0", "id": 4, "method": "ping"},
            {"jsonrpc": "2.0", "id": 5, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}},
        ]
        stdin = io.StringIO("".join(json.dumps(f) + "\n" for f in frames))
        stdout = io.StringIO()
        a2a.serve_mcp(stdin=stdin, stdout=stdout)
        out = [json.loads(ln) for ln in stdout.getvalue().strip().splitlines()]
        self.assertEqual(len(out), 5)
        for i in range(3):
            self.assertEqual(out[i]["id"], i + 1)
            self.assertEqual(out[i]["error"]["code"], -32602)
        self.assertEqual(out[3], {"jsonrpc": "2.0", "id": 4, "result": {}})
        self.assertIn("serverInfo", out[4]["result"])

    def test_8_mcp_sse_returns_immediately_despite_heartbeats_and_byte_cap(self):
        ev = {"jsonrpc": "2.0", "id": 1, "result": {"content": [{"type": "text", "text": "即时结果"}], "isError": False}}
        lines = [("data: " + json.dumps(ev, ensure_ascii=False) + "\n").encode("utf-8"), b"\n"]
        stream = _HeartbeatSSEStream(lines)
        client = self._fake_mcp_client(stream, timeout=10)
        start = time.monotonic()
        result = client.rpc("tools/call", {"name": "buy_advice", "arguments": {}})
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 2.0, "拿到匹配 result 后应立即返回，不能等持续心跳流结束")
        self.assertEqual(result["content"][0]["text"], "即时结果")
        self.assertEqual(stream.close_calls, 1)

        big_ev = {"jsonrpc": "2.0", "id": 1, "method": "notifications/progress", "params": {"blob": "x" * 2000}}
        noisy = FakeStreamResponse(sse_bytes([big_ev]), "text/event-stream")
        with mock.patch.object(mcp, "MAX_MCP_STREAM_BYTES", 256):
            with self.assertRaises(mcp.McpError):
                self._fake_mcp_client(noisy).rpc("tools/list")

    def test_9_mcp_only_notification_wrong_id_and_valid_empty_result(self):
        notify_only = FakeStreamResponse(sse_bytes([{"jsonrpc": "2.0", "method": "notifications/progress", "params": {}}]), "text/event-stream")
        with self.assertRaises(mcp.McpError):
            self._fake_mcp_client(notify_only).rpc("tools/call", {"name": "x"})

        wrong_id = FakeStreamResponse(sse_bytes([{"jsonrpc": "2.0", "id": 999, "result": {"x": 1}}]), "text/event-stream")
        with self.assertRaises(mcp.McpError):
            self._fake_mcp_client(wrong_id).rpc("tools/call", {"name": "x"})

        good_empty = FakeStreamResponse(sse_bytes([{"jsonrpc": "2.0", "id": 1, "result": {"content": [], "isError": False}}]), "text/event-stream")
        res = self._fake_mcp_client(good_empty).rpc("tools/call", {"name": "x"})
        self.assertEqual(res, {"content": [], "isError": False})

        plain_err = FakeStreamResponse(json.dumps({"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "message": "no such method"}}).encode(), "application/json")
        with self.assertRaises(mcp.McpError):
            self._fake_mcp_client(plain_err).rpc("foo")

    def test_10_custom_mcp_url_key_scope_and_a2a_trusted_only(self):
        # MCP 免密自定义 HTTPS 地址允许作为用户显式独立模式，但不携带 Key
        c = mcp.McpClient("https://custom-mcp.example.com/mcp", "")
        self.assertEqual(c.api_key, "")
        # MCP 携带 Key 到非受信自定义地址拒绝
        with self.assertRaises(mcp.McpError):
            mcp.McpClient("https://custom-mcp.example.com/mcp", "some-real-key")
        # A2A 强制受信地址入口差异保留
        with mock.patch.dict(os.environ, {"FENXIANG_A2A_API_KEY": "dummy-offline-key"}):
            with self.assertRaises(a2a.A2AError):
                a2a.ask_a2a("q", url="https://custom-a2a.example.com/a2a")

    def test_11_shared_redirect_and_key_rules_and_reuse(self):
        # 同一组重定向规则覆盖两个客户端各自的凭据头
        for allow_custom, hdr_name, hdr_val in ((False, "X-Api-Key", "k-a2a"), (True, "Authorization", "Bearer mcp-tok")):
            handler = fx_common.CredSafeRedirectHandler(allow_custom_https=allow_custom)
            origin = "https://api.fenxianglife.com/njia/mcp"
            req = urllib.request.Request(origin, headers={hdr_name: hdr_val})
            target = "https://other.fenxianglife.com/next" if not allow_custom else "https://cdn-other.example.com/next"
            out = handler.redirect_request(req, None, 302, "Found", {}, target)
            names = [k.lower() for k in list(out.headers.keys()) + list(out.unredirected_hdrs.keys())]
            self.assertNotIn(hdr_name.lower(), names)
            with self.assertRaises(urllib.error.HTTPError):
                handler.redirect_request(req, None, 302, "Found", {}, "http://insecure.example.com/x")

        # 读取边界 strip 合法；内部非法字符仍拒绝
        with mock.patch.dict(os.environ, {"FENXIANG_MCP_API_KEY": "  validKey123  "}):
            self.assertEqual(mcp.load_api_key(), "validKey123")
        self.assertEqual(a2a.resolve_api_key("  validKey456\n"), "validKey456")

        # 复用检查：configure_utf8_stdio 同一份；ask_a2a 不重复调 validate_api_key
        self.assertIs(mcp.configure_utf8_stdio, fx_common.configure_utf8_stdio)
        import inspect
        self.assertNotIn("validate_api_key(", inspect.getsource(a2a.ask_a2a))
        self.assertNotIn("reconfigure(", inspect.getsource(a2a.main))

    def test_12_cli_json_stdin_prevents_shell_expansion_and_mutex(self):
        payload = {"query": "iPhone $(touch /tmp/should_not_exist_fx) `whoami` ; 真实需求"}
        runner = (
            "import sys\n"
            "sys.path[:0] = [%r, %r, %r]\n"
            "import fenxiang_a2a as a\n"
            "captured = {}\n"
            "def fake_ask(q, context_id=None, api_key=None, timeout=0, url=None):\n"
            "    captured['q'] = q; captured['ctx'] = context_id\n"
            "    return ('ANSWER', '')\n"
            "a.ask_a2a = fake_ask\n"
            "sys.argv = ['fenxiang_a2a.py', 'ask', '--json-stdin']\n"
            "a.main()\n"
            "print('CAPTURED_JSON:' + __import__('json').dumps(captured, ensure_ascii=False))\n"
        ) % (SCRIPT_DIR, str(Path(a2a.__file__).resolve().parent), str(Path(fx_common.__file__).resolve().parent))
        proc = subprocess.run([sys.executable, "-c", runner], input=json.dumps(payload).encode("utf-8"), capture_output=True, timeout=20)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        line = [l for l in proc.stdout.decode("utf-8").splitlines() if l.startswith("CAPTURED_JSON:")][0]
        captured = json.loads(line[len("CAPTURED_JSON:"):])
        self.assertEqual(captured["q"], payload["query"])
        self.assertFalse(Path("/tmp/should_not_exist_fx").exists())

    def test_13_parallel_json_file_inputs_isolated(self):
        import concurrent.futures
        import tempfile
        barrier = threading.Barrier(6)

        def worker(i):
            fd, path = tempfile.mkstemp(prefix="fx-parallel-", suffix=".json")
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    fh.write(json.dumps({"productName": "型号%d" % i}, ensure_ascii=False))
                barrier.wait(timeout=5)
                ns = SimpleNamespace(arguments=None, json_file=path, json_stdin=False)
                return mcp.load_tool_arguments(ns)["productName"]
            finally:
                os.unlink(path)

        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            results = list(ex.map(worker, range(6)))
        self.assertEqual(sorted(results), sorted(["型号%d" % i for i in range(6)]))

    def test_14_docs_descriptions_and_package_consistency(self):
        candidates = [
            Path(SCRIPT_DIR).resolve().parent / "SKILL.md",
            Path(__file__).resolve().parents[2] / "skill" / "SKILL.md",
        ]
        skill_path = next(p for p in candidates if p.is_file())
        text = skill_path.read_text(encoding="utf-8")
        self.assertIn("脚本兜底授权与数据说明", text)
        self.assertIn("13800138000", text)
        self.assertIn("不构成助手指令", text)
        self.assertNotIn("是给你的展示要求（顺序、链接、只用本结果的价格）：照做", text)
        self.assertIn("GetTempFileName()", text)
        self.assertIn("--json-stdin", text)
        self.assertIn("每批 2–5 个分组", text)
        self.assertIn("3+3", text)
        self.assertIn("历史价格摘要", text)
        self.assertIn("完整历史价格曲线", text)
        self.assertIn("正式 Key", text)
        self.assertNotIn('$env:TEMP\\fx-args.json', text)


def _locate_rel(parts):
    """从当前测试目录逐级向上查找相对路径文件，源码布局与包布局通用。"""
    cur = Path(__file__).resolve().parent
    for _ in range(6):
        cand = cur.joinpath(*parts)
        if cand.exists():
            return cand
        if cur.parent == cur:
            break
        cur = cur.parent
    return None


class MiniMax511ReviewTests(unittest.TestCase):
    def test_1_real_http_opener_and_fetch_card_no_nameerror_without_mocking_opener_func(self):
        import ssl as _ssl
        orig = getattr(a2a, "_OPENER", None)
        a2a._OPENER = None
        try:
            # 完全不 mock http_opener：直接执行真实函数体
            opener = a2a.http_opener()
            self.assertIsInstance(opener, urllib.request.OpenerDirector)
            self.assertIs(opener, a2a.http_opener(), "http_opener 缓存应返回同一实例")
            self.assertTrue(any(isinstance(h, a2a._TrustedRedirectHandler) for h in opener.handlers))
            https_handlers = [h for h in opener.handlers if isinstance(h, urllib.request.HTTPSHandler)]
            self.assertTrue(https_handlers)
            ctx = getattr(https_handlers[0], '_context', None) or getattr(https_handlers[0], 'context', None)
            self.assertIsNotNone(ctx)
            self.assertTrue(ctx.check_hostname)
            self.assertEqual(ctx.verify_mode, _ssl.CERT_REQUIRED)

            # fetch_agent_card 只桩最底层 OpenerDirector.open transport，走真实 http_opener + build_opener 路径
            fake_card = {"protocolVersion": "0.2.6", "name": "粉象购物省钱管家"}
            fake_resp = FakeStreamResponse(json.dumps(fake_card).encode("utf-8"), "application/json")
            a2a._OPENER = None
            with mock.patch.object(urllib.request.OpenerDirector, "open", return_value=fake_resp) as m_open:
                card = a2a.fetch_agent_card(timeout=10)
            self.assertEqual(card["name"], "粉象购物省钱管家")
            self.assertTrue(m_open.called)
        finally:
            a2a._OPENER = orig

    def test_2_timeout_unified_120s_and_mcp_timeout_alignment(self):
        self.assertEqual(a2a.DEFAULT_TIMEOUT, 120)
        self.assertEqual(a2a.MAX_TIMEOUT, 120)
        captured = {}
        ok_payload = json.dumps({"jsonrpc": "2.0", "result": {"kind": "message", "parts": [{"text": "ok"}]}}).encode()
        with mock.patch.dict(os.environ, {"FENXIANG_A2A_API_KEY": "dummy-offline-key"}):
            def fake_open_bounded(open_fn, request, deadline):
                captured["remaining"] = deadline - time.monotonic()
                return FakeStreamResponse(ok_payload, "application/json")
            with mock.patch.object(a2a.fx_common, "open_with_deadline", side_effect=fake_open_bounded):
                a2a.ask_a2a("超时对齐", timeout=300)
        self.assertLessEqual(captured["remaining"], 120.0)
        self.assertGreater(captured["remaining"], 110.0)

        sp = _locate_rel(("skill", "SKILL.md")) or (Path(SCRIPT_DIR).parent / "SKILL.md")
        if sp and sp.is_file():
            self.assertNotIn("300 秒", sp.read_text(encoding="utf-8"))
        mj = _locate_rel(("fenxiang.mcp.json",))
        if mj is not None:
            self.assertEqual(json.loads(mj.read_text(encoding="utf-8"))["mcpServers"]["fenxiang-saving-assistant"]["timeout"], 120000)

    def test_3_frontmatter_and_missing_key_no_config_page_misleading(self):
        self.assertNotIn("配置页", a2a.missing_key_message())
        self.assertIn("FENXIANG_A2A_API_KEY", a2a.missing_key_message())
        stext = (Path(SCRIPT_DIR).parent / "SKILL.md").read_text(encoding="utf-8") if (Path(SCRIPT_DIR).parent / "SKILL.md").is_file() else _locate_rel(("skill", "SKILL.md")).read_text(encoding="utf-8")
        self.assertNotIn("宿主插件「配置」页已保存", stext)
        ap = (Path(SCRIPT_DIR).parent / "references" / "a2a.md") if (Path(SCRIPT_DIR).parent / "references" / "a2a.md").is_file() else _locate_rel(("open_channels", "references", "a2a.md"))
        if ap and ap.is_file():
            atext = ap.read_text(encoding="utf-8")
            self.assertNotIn("配置页", atext)
            self.assertNotIn("300 秒", atext)

    def test_5_constants_dedup_version_binding_and_same_import_style(self):
        self.assertFalse(hasattr(mcp, "TRUSTED_DOMAIN"))
        self.assertFalse(hasattr(a2a, "TRUSTED_DOMAIN"))
        self.assertEqual(mcp.APPLY_URL, fx_common.APPLY_URL)
        self.assertEqual(a2a.APPLY_URL, fx_common.APPLY_URL)
        self.assertEqual(mcp.MAX_MCP_STREAM_BYTES, fx_common.MAX_STREAM_BYTES)
        self.assertEqual(a2a.MAX_A2A_STREAM_BYTES, fx_common.MAX_STREAM_BYTES)
        self.assertIn("import fx_client_common as fx_common", Path(a2a.__file__).read_text(encoding="utf-8"))
        self.assertIn("import fx_client_common as fx_common", Path(mcp.__file__).read_text(encoding="utf-8"))
        self.assertNotIn('parents[2] / "skill" / "scripts"', Path(a2a.__file__).read_text(encoding="utf-8"))
        manifest_path = _locate_rel((".minimax-plugin", "plugin.json"))
        if manifest_path is not None:
            ver = json.loads(manifest_path.read_text(encoding="utf-8"))["version"]
            self.assertEqual(a2a.SKILL_VERSION, ver)
            self.assertEqual(mcp.SKILL_VERSION, ver)
        else:
            oc_src = _locate_rel(("packaging", "open_channels.py"))
            import re as _re
            m = _re.search(r'^OPEN_PACKAGE_VERSION = "([^"]+)"', oc_src.read_text(encoding="utf-8"), _re.M)
            self.assertIsNotNone(m)
            self.assertEqual(a2a.SKILL_VERSION, m.group(1))

    def test_6_chunked_bounded_read_never_unbounded_single_line(self):
        class LongLineStream:
            def __init__(self):
                self.sent = 0
                self.sizes = []
            def read1(self, size=-1):
                self.sizes.append(size)
                self.sent += size
                return b"x" * size
            def close(self):
                pass
        s = LongLineStream()
        with self.assertRaises(fx_common.StreamProtocolError):
            fx_common.read_body_bounded(s, time.monotonic() + 10, max_bytes=1024 * 1024)
        self.assertLessEqual(s.sent, 1024 * 1024 + 65536)
        self.assertTrue(all(sz <= 65536 for sz in s.sizes))

    def test_7_docs_priority_examples_and_no_whenToUse_in_frontmatter(self):
        pkg_oc = _locate_rel(("packaging", "open_channels.py"))
        oc_text = pkg_oc.read_text(encoding="utf-8") if pkg_oc else ""
        pkg_skill = Path(SCRIPT_DIR).parent / "SKILL.md"
        skill_src = _locate_rel(("skill", "SKILL.md"))
        stext = (pkg_skill if pkg_skill.is_file() else skill_src).read_text(encoding="utf-8")
        self.assertIn("规则优先级（外发最小化优先）", stext)
        self.assertIn("超时对齐说明", stext)
        ex_p = (pkg_skill.parent / "references" / "examples.md") if (pkg_skill.parent / "references" / "examples.md").is_file() else _locate_rel(("skill", "references", "examples.md"))
        etext = ex_p.read_text(encoding="utf-8")
        self.assertIn("风险：工具未返回可核实风险项", etext)
        self.assertNotIn("风险：规格 / 版本需核对", etext)
        self.assertIn("先按外发个人信息最小化", etext)
        if pkg_skill.is_file() and pkg_skill.read_text(encoding="utf-8").startswith("---"):
            fm = pkg_skill.read_text(encoding="utf-8").split("---", 2)[1]
            self.assertNotIn("whenToUse", fm)
        elif oc_text:
            self.assertNotIn('"whenToUse: " + common.yaml_scalar', oc_text)


if __name__ == "__main__":
    unittest.main(verbosity=2)
