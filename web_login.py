# -*- coding: utf-8 -*-
"""网页登录导入：开一个 Chrome 窗口打开官方网页版，用户扫码/短信登录后，
用 CDP 从 sessionStorage 里读回 vssToken / sdToken，写进本程序。

不依赖第三方库（exe 里的 Python 没有 websocket 模块），自己实现最小 WebSocket 客户端。
"""
import base64
import json
import os
import random
import shutil
import socket
import struct
import subprocess
import tempfile
import threading
import time
import urllib.request

import token_store

WEB_URL = "https://video.komect.com/ydkj/"
CHROME_CANDIDATES = [
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe"),
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
]


def find_browser():
    for p in CHROME_CANDIDATES:
        if p and os.path.isfile(p):
            return p
    return None


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class MiniWS(object):
    """最小 WebSocket 客户端：只支持文本帧 + ping/pong。"""

    def __init__(self, url, timeout=20):
        assert url.startswith("ws://"), url
        rest = url[5:]
        hostport, _, path = rest.partition("/")
        path = "/" + path
        host, _, port = hostport.partition(":")
        self.sock = socket.create_connection((host, int(port or 80)), timeout=timeout)
        self.sock.settimeout(timeout)
        key = base64.b64encode(bytes(random.getrandbits(8) for _ in range(16))).decode()
        req = (
            "GET %s HTTP/1.1\r\n"
            "Host: %s\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            "Sec-WebSocket-Key: %s\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n" % (path, hostport, key)
        )
        self.sock.sendall(req.encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise RuntimeError("WebSocket 握手失败：连接被关闭")
            buf += chunk
        head, _, self.buf = buf.partition(b"\r\n\r\n")
        if b" 101 " not in head.split(b"\r\n")[0]:
            raise RuntimeError("WebSocket 握手失败：%s" % head.split(b"\r\n")[0].decode("latin1"))
        self._id = 0

    def _send_frame(self, opcode, payload):
        mask = bytes(random.getrandbits(8) for _ in range(4))
        n = len(payload)
        if n < 126:
            header = struct.pack("!BB", 0x80 | opcode, 0x80 | n)
        elif n < 65536:
            header = struct.pack("!BBH", 0x80 | opcode, 0x80 | 126, n)
        else:
            header = struct.pack("!BBQ", 0x80 | opcode, 0x80 | 127, n)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(header + mask + masked)

    def _recv_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise RuntimeError("WebSocket 连接已断开")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def recv_text(self):
        while True:
            b1, b2 = self._recv_exact(2)
            opcode = b1 & 0x0F
            masked = b2 & 0x80
            n = b2 & 0x7F
            if n == 126:
                n = struct.unpack("!H", self._recv_exact(2))[0]
            elif n == 127:
                n = struct.unpack("!Q", self._recv_exact(8))[0]
            if n > 16 * 1024 * 1024:
                raise RuntimeError("WebSocket 单帧过大: %d" % n)
            mask = self._recv_exact(4) if masked else None
            payload = self._recv_exact(n)
            if mask:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            if opcode == 0x9:  # ping
                self._send_frame(0xA, payload)
                continue
            if opcode == 0xA:  # pong
                continue
            if opcode == 0x8:  # close
                raise RuntimeError("WebSocket 被关闭")
            if opcode in (0x1, 0x2):
                return payload.decode("utf-8", "replace")

    def call(self, method, params=None, timeout=20):
        self._id += 1
        mid = self._id
        self._send_frame(0x1, json.dumps({"id": mid, "method": method, "params": params or {}}).encode())
        deadline = time.time() + timeout
        while True:
            remain = deadline - time.time()
            if remain <= 0:
                raise RuntimeError("CDP 超时: %s" % method)
            try:
                self.sock.settimeout(max(0.05, remain))
            except OSError:
                pass
            msg = json.loads(self.recv_text())
            if msg.get("id") == mid:
                return msg

    def close(self):
        try:
            self._send_frame(0x8, b"")
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass


def _http_json(port, path, timeout=3):
    url = "http://127.0.0.1:%d%s" % (port, path)
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


READ_JS = (
    "JSON.stringify({t:sessionStorage.getItem('token'),"
    "s:sessionStorage.getItem('sdToken'),"
    "p:sessionStorage.getItem('phone'),"
    "h:sessionStorage.getItem('hjqToken')})"
)


def import_tokens(timeout=600, on_log=None, keep_open=False):
    """打开浏览器让用户登录，成功后返回 {token, sd_token, phone, hjq_token}。

    返回 dict 或 {"error": "..."}。on_log(msg) 用于写界面日志。
    """
    log = on_log or (lambda *a: None)
    exe = find_browser()
    if not exe:
        return {"error": "没找到 Chrome/Edge，请先安装 Chrome"}
    port = _free_port()
    try:
        tmp_root = os.path.join(str(token_store.APP_DIR), "weblogin_tmp")
        os.makedirs(tmp_root, exist_ok=True)
    except Exception:
        tmp_root = None
    prof = tempfile.mkdtemp(prefix="_aijia_weblogin_", dir=tmp_root)
    args = [
        exe,
        "--remote-debugging-port=%d" % port,
        "--remote-allow-origins=*",
        "--user-data-dir=" + prof,
        "--no-first-run",
        "--no-default-browser-check",
        "--window-size=1200,900",
        WEB_URL,
    ]
    log("打开登录窗口：%s" % WEB_URL)
    proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    ws = None
    try:
        page = None
        deadline = time.time() + 40
        while time.time() < deadline:
            if proc.poll() is not None:
                return {"error": "浏览器启动失败（可能被其他窗口拦截），请手动打开 %s 登录" % WEB_URL}
            try:
                tabs = _http_json(port, "/json/list")
            except Exception:
                tabs = []
            for t in tabs:
                if t.get("type") == "page" and "komect.com" in (t.get("url") or ""):
                    page = t
                    break
            if page:
                break
            time.sleep(0.5)
        if not page:
            return {"error": "没能连上浏览器调试端口，请重试"}
        ws = MiniWS(page["webSocketDebuggerUrl"], timeout=30)
        ws.call("Runtime.enable")
        log("窗口已打开，请在浏览器里扫码或短信登录（最多等 %d 分钟）" % (timeout // 60))
        deadline = time.time() + timeout
        while time.time() < deadline:
            if proc.poll() is not None:
                return {"error": "检测到浏览器窗口已关闭，登录导入已中止，请重新点击「网页导入」"}
            try:
                r = ws.call("Runtime.evaluate", {"expression": READ_JS, "returnByValue": True}, timeout=15)
                raw = (r.get("result") or {}).get("result", {}).get("value")
                data = json.loads(raw) if raw else {}
            except Exception as exc:
                if proc.poll() is not None:
                    return {"error": "检测到浏览器窗口已关闭，登录导入已中止，请重新点击「网页导入」"}
                if "WebSocket" in str(exc) or "CDP 超时" in str(exc):
                    return {"error": "浏览器调试连接已断开，请重新点击「网页导入」"}
                data = {}
            if data.get("t") and data.get("s"):
                log("已读到登录凭证，正在导入")
                return {
                    "token": data["t"],
                    "sd_token": data["s"],
                    "phone": data.get("p") or "",
                    "hjq_token": data.get("h") or "",
                }
            time.sleep(2)
        return {"error": "等太久了，没读到登录凭证（登录成功后请别关浏览器窗口）"}
    finally:
        try:
            if ws:
                ws.close()
        except Exception:
            pass
        if not keep_open:
            try:
                proc.terminate()
            except Exception:
                pass
            try:
                proc.wait(timeout=3)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
                try:
                    proc.wait(timeout=2)
                except Exception:
                    pass
            shutil.rmtree(prof, ignore_errors=True)
