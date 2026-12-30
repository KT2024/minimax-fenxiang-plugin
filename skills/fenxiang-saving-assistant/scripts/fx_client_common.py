#!/usr/bin/env python3
"""粉象 Skill 脚本共享的协议与边界工具（仅标准库）。

统一收敛：受信 HTTPS 判断、跨主机剥离凭据的重定向策略、API Key 字符校验、UTF-8 标准流配置、
受总时间预算与字节上限约束的流读取与单次关闭清理、以及按 SSE 空行边界聚合多行 data 的事件解析。
"""
import contextlib
import queue as queue_mod
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

TRUSTED_DOMAIN = "fenxianglife.com"
APPLY_URL = "https://ai.fenxianglife.com"
MAX_STREAM_BYTES = 16 * 1024 * 1024
DEFAULT_MAX_STREAM_BYTES = MAX_STREAM_BYTES
READ_CHUNK_BYTES = 65536


class StreamBudgetError(RuntimeError):
    """超过总时间预算。"""


class StreamProtocolError(RuntimeError):
    """超出响应字节上限或流协议非法。"""


class ClientKeyError(ValueError):
    """API Key 字符不合法。"""


def hostname_of(url):
    return (urllib.parse.urlparse(url or "").hostname or "").lower().rstrip(".")


def is_https_url(url):
    return urllib.parse.urlparse(url or "").scheme == "https"


def is_trusted_url(url):
    host = hostname_of(url)
    return is_https_url(url) and (host == TRUSTED_DOMAIN or host.endswith("." + TRUSTED_DOMAIN))


def validate_api_key_chars(key):
    """纯字符校验（首尾空白由 env/文件读取边界处理，不在此处 strip）。"""
    if not key:
        return ""
    value = str(key)
    if any(ch.isspace() or not (33 <= ord(ch) <= 126) for ch in value):
        raise ClientKeyError("API Key 含非法字符（不允许空白、换行、控制或非 ASCII 字符）；为安全起见不回显 Key 内容")
    return value


def configure_utf8_stdio():
    """CLI 入口固定 stdout/stderr 为 UTF-8（协议帧走 .buffer 二进制写入，不受影响）。"""
    for name in ("stdout", "stderr"):
        stream = getattr(sys, name, None)
        if stream is not None and hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8")
            except Exception:
                pass


class CredSafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    """统一重定向规则：跨主机剥离 Authorization 与 X-Api-Key；非自定义模式下只允许受信 HTTPS。"""

    def __init__(self, allow_custom_https=True):
        self.allow_custom_https = allow_custom_https
        super().__init__()

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        allowed = is_https_url(newurl) if self.allow_custom_https else is_trusted_url(newurl)
        if not allowed:
            raise urllib.error.HTTPError(newurl, code, "redirect to untrusted origin blocked", headers, fp)
        new_req = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new_req is not None and hostname_of(newurl) != hostname_of(req.full_url):
            for hdr in list(new_req.headers.keys()) + list(new_req.unredirected_hdrs.keys()):
                if hdr.lower() in ("authorization", "x-api-key"):
                    new_req.headers.pop(hdr, None)
                    new_req.unredirected_hdrs.pop(hdr, None)
        return new_req


def find_underlying_socket(response):
    cur = response
    seen = set()
    for _ in range(10):
        if cur is None or id(cur) in seen:
            return None
        seen.add(id(cur))
        if isinstance(cur, socket.socket) or (hasattr(cur, "shutdown") and hasattr(cur, "close")):
            return cur
        nxt = None
        for attr in ("_sock", "raw", "fp"):
            cand = getattr(cur, attr, None)
            if cand is not None and cand is not cur:
                nxt = cand
                break
        cur = nxt
    return None


def abort_blocking_io(response):
    """中止底层 socket 阻塞读（shutdown + close socket，不获取上层读锁）。"""
    sock = find_underlying_socket(response)
    if sock is None:
        return
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except Exception:
        pass
    try:
        sock.close()
    except Exception:
        pass


def close_bounded(response, threads=(), budget=1.0):
    """response.close 只在此守护线程调用一次，主线程仅在预算内限时 join。"""
    limit = min(2.0, max(0.05, float(budget)))
    close_deadline = time.monotonic() + limit

    def _do_close():
        try:
            response.close()
        except Exception:
            pass

    closer = threading.Thread(target=_do_close, daemon=True)
    closer.start()
    for th in list(threads) + [closer]:
        remaining = close_deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            th.join(timeout=remaining)
        except Exception:
            pass


def open_with_deadline(opener_open, request, deadline):
    """连接建立与响应头读取纳入总预算；超时后迟到的响应由工作线程发现并负责关闭。"""
    q = queue_mod.Queue(maxsize=1)
    expired = threading.Event()

    def _worker():
        try:
            resp = opener_open(request, timeout=max(0.05, deadline - time.monotonic()))
        except Exception as exc:
            if not expired.is_set():
                try:
                    q.put(exc, timeout=5)
                except Exception:
                    pass
            return
        if expired.is_set():
            close_bounded(resp, budget=0.5)
            return
        try:
            q.put(resp, timeout=5)
        except Exception:
            close_bounded(resp, budget=0.5)

    threading.Thread(target=_worker, daemon=True).start()
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        expired.set()
        raise StreamBudgetError("连接与响应头读取前已超出总时间预算")
    try:
        item = q.get(timeout=remaining)
    except queue_mod.Empty:
        expired.set()
        raise StreamBudgetError("连接或响应头读取超出总时间预算")
    if isinstance(item, BaseException):
        raise item
    if time.monotonic() > deadline:
        expired.set()
        close_bounded(item, budget=0.5)
        raise StreamBudgetError("响应头返回时已超出总时间预算")
    return item


def _read_raw_chunks(response, chunk_size=READ_CHUNK_BYTES):
    """单次最多读 chunk_size 的有界块：优先 read1（SSE 不凑满块阻塞）或 readline(size)，绝不无界整行入内存。"""
    if hasattr(response, "read1"):
        while True:
            chunk = response.read1(chunk_size)
            if not chunk:
                break
            yield chunk[:chunk_size] if len(chunk) > chunk_size else chunk
        return
    if hasattr(response, "readline"):
        while True:
            try:
                line = response.readline(chunk_size)
            except TypeError:
                line = response.readline()
            if not line:
                break
            for i in range(0, len(line), chunk_size):
                yield line[i:i + chunk_size]
        return
    if hasattr(response, "__iter__"):
        for line in response:
            for i in range(0, len(line), chunk_size):
                yield line[i:i + chunk_size]
        return
    while True:
        chunk = response.read(chunk_size)
        if not chunk:
            break
        yield chunk


def iter_lines_bounded(response, deadline, max_bytes=DEFAULT_MAX_STREAM_BYTES):
    """有界逐行读取（生成器）：底层按块读取并在累计字节超 max_bytes 时立即抛错，退出时单次关闭。"""
    q = queue_mod.Queue(maxsize=256)

    def _reader():
        produced_bytes = 0
        try:
            for chunk in _read_raw_chunks(response):
                produced_bytes += len(chunk) if isinstance(chunk, (bytes, bytearray)) else len(str(chunk).encode("utf-8"))
                try:
                    q.put(chunk, timeout=5)
                except queue_mod.Full:
                    break
                if produced_bytes > max_bytes:
                    break
        except Exception:
            pass
        finally:
            try:
                q.put(None, timeout=1)
            except Exception:
                pass

    reader = threading.Thread(target=_reader, daemon=True)
    reader.start()
    total_bytes = 0
    pending = ""
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise StreamBudgetError("响应读取超出总时间预算")
            try:
                raw = q.get(timeout=max(0.05, remaining))
            except queue_mod.Empty:
                raise StreamBudgetError("响应读取超出总时间预算")
            if raw is None:
                if pending:
                    yield pending
                break
            total_bytes += len(raw) if isinstance(raw, (bytes, bytearray)) else len(str(raw).encode("utf-8"))
            if total_bytes > max_bytes:
                raise StreamProtocolError("响应累计字节超过上限")
            pending += raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
            while "\n" in pending:
                line, pending = pending.split("\n", 1)
                yield line + "\n"
    finally:
        if reader.is_alive():
            abort_blocking_io(response)
        close_bounded(response, threads=(reader,), budget=1.0)


def read_body_bounded(response, deadline, max_bytes=DEFAULT_MAX_STREAM_BYTES):
    with contextlib.closing(iter_lines_bounded(response, deadline, max_bytes)) as lines:
        return "".join(lines)


def iter_sse_data_events(lines):
    """按 SSE 规范聚合事件：空行 dispatch，多行 data 用 \\n 拼接，忽略 : 心跳注释与非 data 字段，EOF flush。"""
    data_lines = []
    for line in lines:
        raw = line.rstrip("\r\n")
        if raw == "":
            if data_lines:
                yield "\n".join(data_lines)
                data_lines = []
            continue
        if raw.startswith(":"):
            continue
        if raw.startswith("data:"):
            value = raw[5:]
            if value.startswith(" "):
                value = value[1:]
            data_lines.append(value)
    if data_lines:
        yield "\n".join(data_lines)
