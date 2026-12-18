# -*- coding: utf-8 -*-
"""移动云盘（中国移动云盘 / yun.139.com）客户端 —— 新个人云盘 API。

参考 Alist 139 驱动与网页版接口逆向实现：
- 签名：cal_sign(body, ts, rand)（mcloud-sign 头）
- 鉴权：Authorization: Basic base64("pc:account:authToken")
- 路由：user/route/qryRoutePolicy 获取 personal 网关（.../hcy）
- 接口：/file/list、/file/getDownloadUrl、/file/create、/file/getUploadUrl、
        /file/complete、/file/update、/file/batchMove、/file/batchCopy、
        /recyclebin/batchTrash、/user/sms/getSmsCode、/thirdlogin

安全约定：全部请求强制直连（禁用系统代理），避免本地代理劫持。
"""
import base64
import hashlib
import json
import logging
import random
import re
import string
import threading
import time
import urllib.parse

import requests
from requests.adapters import HTTPAdapter, Retry

try:
    from Crypto.Cipher import AES
    from Crypto.Cipher import PKCS1_v1_5
    from Crypto.PublicKey import RSA
except ImportError:
    from Cryptodome.Cipher import AES  # pycryptodomex

log = logging.getLogger("yun139")

DEFAULT_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")

HOST_PORTAL = "https://yun.139.com"
HOST_USER = "https://user-njs.yun.139.com"
HOST_AAS_REFRESH = "https://aas.caiyun.feixin.10086.cn:443/tellin/authTokenRefresh.do"

DEV_INFO = "||9|7.14.0|chrome|126.0.0.0|||windows 10||zh-CN|||"
CLIENT_INFO = "||13|7.14.0|chrome|126.0.0.0|||windows 10||zh-CN|||dW5kZWZpbmVk||"

# 列目录翻页硬上限（每页 200 项 → 最多 4 万项），防止服务端异常时无限翻页
MAX_LIST_PAGES = 200


def _sorted_json_string(obj) -> str:
    """与网页版 thirdlogin 一致的递归键排序 JSON 序列化。"""
    if obj is None:
        return "null"
    if isinstance(obj, str):
        try:
            parsed = json.loads(obj)
            if isinstance(parsed, (dict, list)):
                return _sorted_json_string(parsed)
        except (ValueError, TypeError):
            pass
        return json.dumps(obj, ensure_ascii=False)
    if isinstance(obj, bool):
        return "true" if obj else "false"
    if isinstance(obj, (int, float)):
        return str(obj)
    if isinstance(obj, list):
        return "[" + ",".join(_sorted_json_string(i) for i in obj) + "]"
    if isinstance(obj, dict):
        keys = sorted(obj.keys())
        return "{" + ",".join(
            json.dumps(k, ensure_ascii=False) + ":" + _sorted_json_string(obj[k]) for k in keys
        ) + "}"
    return json.dumps(obj, ensure_ascii=False)


def _pkcs7_unpad(data: bytes) -> bytes:
    if not data:
        return data
    pad = data[-1]
    if 1 <= pad <= 16:
        return data[:-pad]
    return data


class Yun139Error(Exception):
    def __init__(self, code, message, http_status=None):
        self.code = code
        self.message = message
        self.http_status = http_status
        super().__init__(f"[{code}] {message}")


class TokenExpiredError(Yun139Error):
    """登录态失效，需要重新登录。"""


def sanitize_log_text(text: str) -> str:
    """日志脱敏：去掉 URL query（含 session/sign/token 等）并掩码 11 位大陆手机号。"""
    s = str(text or "")
    s = re.sub(r"(https?://[^\s?#]+)\?[^\s'\"<>)]*", r"\1?...", s)
    s = re.sub(
        r"(?<!\d)(1[3-9]\d{9})(?!\d)",
        lambda m: m.group(1)[:3] + "****" + m.group(1)[-4:],
        s,
    )
    return s


def _md5_hex(s: str) -> str:
    return hashlib.md5(s.encode("utf-8")).hexdigest()


def encode_uri_component(s: str) -> str:
    res = urllib.parse.quote(s, safe="")
    for k, v in (("%21", "!"), ("%27", "'"), ("%28", "("), ("%29", ")"), ("%2A", "*"), ("%7E", "~")):
        res = res.replace(k, v)
    return res


def cal_sign(body: str, ts: str, rand_str: str) -> str:
    """移动云盘 mcloud-sign 算法（与网页版一致）。"""
    body = encode_uri_component(body)
    body = "".join(sorted(body))
    body_b64 = base64.b64encode(body.encode("utf-8")).decode("utf-8")
    res = _md5_hex(body_b64) + _md5_hex(f"{ts}:{rand_str}")
    return _md5_hex(res).upper()


def build_authorization(account: str, auth_token: str) -> str:
    """生成 Authorization 值：base64("pc:account:authToken")。"""
    return base64.b64encode(f"pc:{account}:{auth_token}".encode()).decode()


def parse_web_cookie(raw: str) -> dict:
    """从浏览器 Cookie 解析登录态（网页登录后的兜底登录方式）。

    支持粘贴：
      - 整行 document.cookie
      - 仅 auth_token 的值
      - 已拼好的 "pc:手机号:token"
    返回 {authorization, account, user_domain_id, router_info}
    """
    text = (raw or "").strip()
    if not text:
        raise Yun139Error("AUTH", "内容为空，请先复制浏览器 Cookie")
    text = text.replace("\r", "").replace("\n", ";")
    if text.startswith("pc:") and text.count(":") >= 2:
        account = text.split(":")[1]
        return {"authorization": base64.b64encode(text.encode()).decode(),
                "account": account, "user_domain_id": None, "router_info": []}

    pairs = {}
    for part in text.split(";"):
        if "=" in part:
            k, v = part.split("=", 1)
            pairs[k.strip()] = urllib.parse.unquote(v.strip())

    token = pairs.get("auth_token") or ""
    if not token and "|" in text and "RCS" in text:
        token = text                      # 只粘贴了 token 值
    if not token:
        raise Yun139Error("AUTH", "未找到 auth_token：请确认复制的是「登录之后」的整行 Cookie")

    account = ""
    acct_enc = pairs.get("ORCHES-I-ACCOUNT-ENCRYPT") or ""
    if acct_enc:
        try:
            account = base64.b64decode(acct_enc).decode()
        except Exception:
            account = ""
    if not account:
        raise Yun139Error("AUTH", "未找到账号信息（ORCHES-I-ACCOUNT-ENCRYPT），请复制完整 Cookie")

    return {"authorization": build_authorization(account, token), "account": account,
            "user_domain_id": pairs.get("ud_id") or None, "router_info": []}


def parse_authorization(authorization_b64: str):
    """解析 authorization，返回 (account, token, expire_ms|None)。"""
    try:
        raw = base64.b64decode(authorization_b64).decode()
    except Exception as exc:
        raise Yun139Error("AUTH", f"Authorization 解析失败: {exc}")
    splits = raw.split(":")
    if len(splits) < 3:
        raise Yun139Error("AUTH", "Authorization 格式无效")
    account = splits[1]
    token = splits[2]
    expire_ms = None
    parts = token.split("|")
    if len(parts) >= 4:
        try:
            expire_ms = int(parts[3])
        except ValueError:
            pass
    return account, token, expire_ms


class Yun139Client:
    """移动云盘新个人云盘客户端（线程安全）。"""

    kind = "139"
    display_name = "移动云盘"
    supports_part_resume = True
    LOGIN_KEY2 = bytes.fromhex("7150714477323633586746674c337538")  # 第三层 AES-128-ECB

    @staticmethod
    def part_size_for(size: int) -> int:
        if size > 30 * 1024 ** 3:
            return 512 * 1024 * 1024
        return 100 * 1024 * 1024

    def __init__(self, authorization_b64: str, user_domain_id=None, on_token_refreshed=None):
        self._auth_lock = threading.RLock()
        self._refresh_lock = threading.Lock()
        self._host_lock = threading.Lock()
        self._tls = threading.local()
        self.on_token_refreshed = on_token_refreshed
        self.authorization = authorization_b64  # 不含 "Basic " 前缀
        self.account, self.auth_token, self.expire_ms = parse_authorization(authorization_b64)
        self.user_domain_id = user_domain_id
        self._personal_host = None
        self._tls.session = self._build_session()

    def _build_session(self) -> requests.Session:
        sess = requests.Session()
        sess.trust_env = False  # 强制直连：代理免疫
        retry = Retry(total=2, connect=2, read=2, backoff_factor=0.4,
                      status_forcelist=(429, 500, 502, 503, 504),
                      allowed_methods=frozenset(["GET", "PUT", "POST"]))
        adapter = HTTPAdapter(max_retries=retry, pool_connections=16, pool_maxsize=32)
        sess.mount("https://", adapter)
        sess.mount("http://", adapter)
        sess.headers["User-Agent"] = DEFAULT_UA
        return sess

    def _get_session(self) -> requests.Session:
        """返回当前线程独立的 requests.Session（线程局部，避免并发共享 Session）。"""
        if not hasattr(self, "_tls"):
            self._tls = threading.local()
        sess = getattr(self._tls, "session", None)
        if sess is None:
            sess = self._build_session()
            self._tls.session = sess
        return sess

    @property
    def _session(self) -> requests.Session:
        return self._get_session()

    @_session.setter
    def _session(self, sess):
        if not hasattr(self, "_tls"):
            self._tls = threading.local()
        self._tls.session = sess

    # ---------------- 基础请求 ----------------

    @staticmethod
    def _now_ts() -> str:
        return time.strftime("%Y-%m-%d %H:%M:%S")

    def _headers(self, body_str: str) -> dict:
        ts = self._now_ts()
        rand_str = "".join(random.choices(string.ascii_letters + string.digits, k=16))
        sign = cal_sign(body_str, ts, rand_str)
        with self._auth_lock:
            authorization = self.authorization
        return {
            "Accept": "application/json, text/plain, */*",
            "Authorization": "Basic " + authorization,
            "Caller": "web",
            "Cms-Device": "default",
            "Mcloud-Channel": "1000101",
            "Mcloud-Client": "10701",
            "Mcloud-Route": "001",
            "Mcloud-Sign": f"{ts},{rand_str},{sign}",
            "Mcloud-Version": "7.14.0",
            "x-DeviceInfo": DEV_INFO,
            "x-huawei-channelSrc": "10000034",
            "x-inner-ntwk": "2",
            "x-m4c-caller": "PC",
            "x-m4c-src": "10002",
            "x-SvcType": "1",
            "X-Yun-Api-Version": "v1",
            "X-Yun-App-Channel": "10000034",
            "X-Yun-Channel-Source": "10000034",
            "X-Yun-Client-Info": CLIENT_INFO,
            "X-Yun-Module-Type": "100",
            "X-Yun-Svc-Type": "1",
            "Origin": "https://yun.139.com",
            "Referer": "https://yun.139.com/w/",
            "Content-Type": "application/json;charset=UTF-8",
        }

    # 默认超时：(连接, 读取)。必须分开给且不能过长——这些请求可能跑在 WinFsp
    # 派发线程上，单请求拖太久会把整个盘符变成「无响应」。
    DEFAULT_TIMEOUT = (6, 20)

    def apply_authorization(self, authorization_b64: str, user_domain_id=None):
        """原地替换当前客户端登录态（重新扫码/续期后，挂载盘与直传引擎共享同一实例即刻生效）。"""
        with self._auth_lock:
            self.authorization = authorization_b64
            self.account, self.auth_token, self.expire_ms = parse_authorization(authorization_b64)
            if user_domain_id is not None:
                self.user_domain_id = user_domain_id

    def personal_post(self, pathname: str, payload: dict, timeout=DEFAULT_TIMEOUT) -> dict:
        """新个人盘网关 POST（遇 HTTP 401 自动尝试续期替换一次再重试）。"""
        host = self._ensure_personal_host()
        body_str = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        url = host + pathname
        sess = self._get_session()
        resp = sess.post(url, headers=self._headers(body_str),
                         data=body_str.encode("utf-8"), timeout=timeout)
        if resp.status_code == 401:
            try:
                self.refresh_token()
                resp = sess.post(url, headers=self._headers(body_str),
                                 data=body_str.encode("utf-8"), timeout=timeout)
            except Exception as exc:
                log.warning("401 自动续期失败: %s", type(exc).__name__)
        return self._parse_json(resp)

    def user_post(self, pathname: str, payload: dict, timeout=DEFAULT_TIMEOUT) -> dict:
        """用户网关 POST（遇 HTTP 401 自动尝试续期替换一次再重试）。"""
        body_str = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        url = HOST_USER + "/user" + pathname
        sess = self._get_session()
        resp = sess.post(url, headers=self._headers(body_str),
                         data=body_str.encode("utf-8"), timeout=timeout)
        if resp.status_code == 401:
            try:
                self.refresh_token()
                resp = sess.post(url, headers=self._headers(body_str),
                                 data=body_str.encode("utf-8"), timeout=timeout)
            except Exception as exc:
                log.warning("401 自动续期失败: %s", type(exc).__name__)
        return self._parse_json(resp)

    @staticmethod
    def _parse_json(resp: requests.Response) -> dict:
        if resp.status_code == 401:
            raise TokenExpiredError("401", "登录态已失效，请重新登录", 401)
        try:
            data = resp.json()
        except ValueError:
            try:
                resp_len = len(resp.content or b"")
            except Exception:
                resp_len = 0
            raise Yun139Error(
                "HTTP", f"响应非 JSON（HTTP {resp.status_code}，响应长度 {resp_len} 字节）",
                resp.status_code,
            )
        return data

    def _check(self, res: dict, context: str) -> dict:
        code = str(res.get("code", res.get("success")))
        if code not in ("0000", "True"):
            msg = res.get("message") or res.get("msg") or str(res)[:200]
            raise Yun139Error(code, f"{context}失败: {msg}")
        return res.get("data") or {}

    # ---------------- 路由与 token ----------------

    def _ensure_personal_host(self) -> str:
        with self._auth_lock:
            if self._personal_host:
                return self._personal_host
        # 网络请求与解析放到锁外；用 _host_lock 做单飞，避免并发重复查询，也不阻塞 token 读写
        with self._host_lock:
            with self._auth_lock:
                if self._personal_host:
                    return self._personal_host
            data = self.user_post("/route/qryRoutePolicy", {
                "userInfo": {"userDomainId": self.user_domain_id or ""},
                "modAddrType": 1,
            })
            d = self._check(data, "qryRoutePolicy")
            host = None
            for item in d.get("routePolicyList", []):
                if item.get("modName") == "personal" and item.get("httpsUrl"):
                    host = item["httpsUrl"].rstrip("/")
                    if not host.endswith("/hcy"):
                        host += "/hcy"
                    break
            if not host:
                # 兜底默认网关
                host = "https://personal-kd-njs.yun.139.com/hcy"
            with self._auth_lock:
                if not self._personal_host:
                    self._personal_host = host
                result = self._personal_host
            log.info("personal host: %s", result)
            return result

    def set_router_info(self, router_list) -> bool:
        """直接用登录响应里的 routerInfo 设置 personal 网关。"""
        try:
            for item in router_list or []:
                if item.get("modName") == "personal" and item.get("httpsUrl"):
                    url = item["httpsUrl"].rstrip("/")
                    if not url.endswith("/hcy"):
                        url += "/hcy"
                    with self._auth_lock:
                        self._personal_host = url
                    log.info("personal host (from login): %s", url)
                    return True
        except Exception:
            pass
        return False

    def refresh_token(self):
        """用旧 token 换新 token（caiyun AAS XML 接口）；网络与回调在 _auth_lock 外执行。"""
        with self._refresh_lock:
            with self._auth_lock:
                old_token = self.auth_token
                account = self.account
            body = (f"<root><token>{old_token}</token>"
                    f"<account>{account}</account>"
                    f"<clienttype>656</clienttype></root>")
            resp = self._get_session().post(
                HOST_AAS_REFRESH, data=body,
                headers={"Content-Type": "application/xml"},
                timeout=20,
            )
            m = re.search(r"<token>([^<]+)</token>", resp.text)
            if not m:
                raise Yun139Error("REFRESH", "token 刷新失败（响应无 token）")
            new_token = m.group(1)
            new_auth = build_authorization(account, new_token)
            with self._auth_lock:
                self.auth_token = new_token
                self.authorization = new_auth
                _, _, self.expire_ms = parse_authorization(new_auth)
                cb = self.on_token_refreshed
                cb_account = self.account
            if callable(cb):
                try:
                    cb(cb_account, new_auth)
                except Exception as cb_exc:
                    log.warning("on_token_refreshed callback err: %s", cb_exc)
            return new_auth

    def token_days_left(self):
        if not self.expire_ms:
            return None
        return (self.expire_ms - int(time.time() * 1000)) / 86400000.0

    # ---------------- 文件接口 ----------------

    def list_dir(self, parent_file_id="/", deadline=None, sink=None):
        """列目录（自动翻页）。返回 items 列表。

        翻页有硬上限 + 游标重复保护：服务端异常时不会无限翻页把派发线程占死。
        ``deadline``：总时限，到了就返回已取到的部分（大文件夹不至于整目录消失）。
        ``sink``：每翻完一页把当前结果同步进去，供调用方在超时后取回部分内容。
        """
        started = time.time()
        items = []
        cursor = ""
        seen = set()
        for _ in range(MAX_LIST_PAGES):
            if deadline is not None and time.time() - started > deadline:
                log.warning("列目录达时限 %.0fs，返回已取到的 %d 项（parent=%s）",
                            deadline, len(items), parent_file_id)
                break
            data = self.personal_post("/file/list", {
                "imageThumbnailStyleList": ["Small", "Large"],
                "orderBy": "updated_at",
                "orderDirection": "DESC",
                "pageInfo": {"pageCursor": cursor, "pageSize": 200},
                "parentFileId": parent_file_id,
            })
            d = self._check(data, "list")
            items.extend(d.get("items", []))
            if sink is not None:
                sink[:] = items
            cursor = d.get("nextPageCursor") or ""
            if not cursor or cursor in seen:
                return items
            seen.add(cursor)
        log.warning("list_dir 翻页达到上限 %d 页，已截断（parent=%s, 已取 %d 项）",
                    MAX_LIST_PAGES, parent_file_id, len(items))
        return items

    def get_file_info(self, file_id: str) -> dict:
        """取单个文件信息（用 list 父目录匹配）。list item 含 size/type 等。"""
        raise NotImplementedError

    def get_download_url(self, file_id: str) -> str:
        data = self.personal_post("/file/getDownloadUrl", {"fileId": file_id})
        d = self._check(data, "getDownloadUrl")
        return d.get("cdnUrl") or d.get("url") or ""

    def create_folder(self, parent_file_id: str, name: str) -> str:
        data = self.personal_post("/file/create", {
            "parentFileId": parent_file_id,
            "name": name,
            "description": "",
            "type": "folder",
            "fileRenameMode": "force_rename",
        })
        d = self._check(data, "createFolder")
        return d.get("fileId")

    def create_upload_task(self, parent_file_id: str, name: str, size: int,
                           hashes: dict, part_infos: list):
        """创建上传任务（hashes={"sha256","md5","sha1"}，本网盘用 sha256）。

        返回 (data, exist)。exist=True 表示秒传成功。
        """
        sha256_upper = (hashes or {}).get("sha256") or ""
        data = self.personal_post("/file/create", {
            "contentHash": sha256_upper,
            "contentHashAlgorithm": "SHA256",
            "contentType": "application/octet-stream",
            "parallelUpload": False,
            "partInfos": part_infos[:100],
            "size": size,
            "parentFileId": parent_file_id,
            "name": name,
            "type": "file",
            "fileRenameMode": "auto_rename",
        })
        d = self._check(data, "createUpload")
        return d, bool(d.get("exist"))

    def get_upload_urls(self, file_id: str, upload_id: str, part_infos: list) -> list:
        data = self.personal_post("/file/getUploadUrl", {
            "fileId": file_id,
            "uploadId": upload_id,
            "partInfos": part_infos,
            "commonAccountInfo": {"account": self.account, "accountType": 1},
        })
        d = self._check(data, "getUploadUrl")
        return d.get("partInfos", [])

    def complete_upload(self, file_id: str, upload_id: str, hashes: dict, etags: dict | None = None):
        sha256_upper = (hashes or {}).get("sha256") or ""
        data = self.personal_post("/file/complete", {
            "contentHash": sha256_upper,
            "contentHashAlgorithm": "SHA256",
            "fileId": file_id,
            "uploadId": upload_id,
        })
        self._check(data, "completeUpload")

    def rename(self, file_id: str, new_name: str):
        data = self.personal_post("/file/update", {
            "fileId": file_id, "name": new_name, "description": "",
        })
        self._check(data, "rename")

    def batch_move(self, file_ids, to_parent_file_id: str):
        data = self.personal_post("/file/batchMove", {
            "fileIds": list(file_ids), "toParentFileId": to_parent_file_id,
        })
        self._check(data, "move")

    def batch_copy(self, file_ids, to_parent_file_id: str):
        data = self.personal_post("/file/batchCopy", {
            "fileIds": list(file_ids), "toParentFileId": to_parent_file_id,
        })
        self._check(data, "copy")

    def trash(self, file_ids):
        data = self.personal_post("/recyclebin/batchTrash", {"fileIds": list(file_ids)})
        self._check(data, "trash")

    def quota(self) -> dict:
        """容量信息（totalSize/freeSize，字节）。失败返回 {}。

        移动云盘 `/disk/quota/detail` 返回的 diskSize / freeDiskSize 单位是 **MB**
        （34.3 TB → 35,934,208），以前原样当字节用，挂载盘显示的容量就小了 100 万倍。
        """
        try:
            data = self.user_post("/disk/quota/detail", {})
            d = self._check(data, "quota")
            if d.get("diskSize"):
                mb = 1024 * 1024
                return {"totalSize": int(d["diskSize"]) * mb,
                        "freeSize": int(d.get("freeDiskSize") or 0) * mb}
            if "totalSize" in d or "freeSize" in d:
                return {"totalSize": int(d.get("totalSize") or 0),
                        "freeSize": int(d.get("freeSize") or 0)}
            return d
        except Exception as exc:
            log.warning("quota failed: %s", exc)
            return {}

    # ---------------- 下载 ----------------

    def download_range(self, url: str, start: int, length: int, timeout=60) -> bytes:
        """按 Range 下载文件片段（网络抖动自动重试；200 响应流式取片；任何出口关闭 resp）。"""
        last = None
        for attempt in range(3):
            if attempt:
                time.sleep(min(4, 2 ** attempt))
            resp = None
            try:
                headers = {"Range": f"bytes={start}-{start + length - 1}"}
                resp = self._get_session().get(url, headers=headers, timeout=timeout, stream=True)
                if resp.status_code not in (200, 206):
                    last = Yun139Error("DL", f"下载失败 HTTP {resp.status_code}", resp.status_code)
                    if resp.status_code >= 500 or resp.status_code == 429:
                        continue  # 5xx/限流：退避重试（finally 统一 close）
                    raise last
                if resp.status_code == 200:
                    # 服务器不支持 Range：流式跳过 start 字节、只取 length 字节
                    need_skip, need = start, length
                    buf = bytearray()
                    for chunk in resp.iter_content(chunk_size=512 * 1024):
                        if need <= 0:
                            break
                        if need_skip:
                            if len(chunk) <= need_skip:
                                need_skip -= len(chunk)
                                continue
                            chunk = chunk[need_skip:]
                            need_skip = 0
                        take = chunk[:need]
                        buf.extend(take)
                        need -= len(take)
                    return bytes(buf)
                return resp.content
            except requests.RequestException as exc:
                last = exc
            finally:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass
        raise last if last else Yun139Error("DL", "下载失败")

    # ---------------- 登录（网页版加密通道，协议已实测验证） ----------------

    LOGIN_AES_KEY = b"UqEZkrjCKfa02pP6jntzFmkzOz86zHUC"  # 外层 AES-256-CBC（固定）
    UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
          "(KHTML, like Gecko) Chrome/155.0.0.0 Safari/537.36")
    QRC_PENDING = ("200059541", "9999")   # 等待扫码
    QRC_SCANNED = ("200059548",)          # 已扫码待确认
    QRC_WAIT_CONFIRM = ("200059549",)     # 已取消
    QRC_EXPIRED = ("200059542",)          # 已过期

    @staticmethod
    def _mk_login_headers(body_str: str, skey: str = "", cool: bool = True):
        """完全对齐网页版 thirdlogin 请求头（已实测验证）。"""
        did = getattr(Yun139Client, "_did", None) or "".join(
            random.choices("0123456789abcdef", k=32))
        Yun139Client._did = did
        dev = f"||9|7.18.1|chrome|155.0.0.0|{did}||windows 10||zh-CN|||"
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        rand_str = "".join(random.choices(string.ascii_letters + string.digits, k=16))
        sign = cal_sign(body_str, ts, rand_str)
        hh = {
            "Accept": "application/json, text/plain, */*", "Caller": "web",
            "Cms-Device": "default",
            "Mcloud-Channel": "1000101", "Mcloud-Client": "10701",
            "Mcloud-Route": "001", "Mcloud-Sign": f"{ts},{rand_str},{sign}",
            "Mcloud-Version": "7.18.1",
            "x-DeviceInfo": dev,
            "x-huawei-channelsrc": "10000034", "x-inner-ntwk": "2",
            "x-m4c-caller": "PC", "x-m4c-src": "10002",
            "x-SvcType": "1", "X-Yun-Api-Version": "v1",
            "X-Yun-App-Channel": "10000034", "X-Yun-Channel-Source": "10000034",
            "X-Yun-Client-Info": f"||9|7.18.1|chrome|155.0.0.0|{did}||windows 10||zh-CN|||dW5kZWZpbmVk||",
            "X-Yun-Module-Type": "100", "X-Yun-Svc-Type": "1",
            "INNER-HCY-ROUTER-HTTPS": "1", "mcloud-skey": skey,
            "User-Agent": Yun139Client.UA,
        }
        if cool:
            hh["hcy-cool-flag"] = "1"
        return hh

    @classmethod
    def get_mcloud_skey(cls, session) -> str:
        """getRsaPublicKey -> 生成 16 位 AES key -> RSA 加密 = mcloud-skey。"""
        did = getattr(cls, "_did", None) or "".join(random.choices("0123456789abcdef", k=32))
        cls._did = did
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        rand_str = "".join(random.choices(string.ascii_letters + string.digits, k=16))
        body = {"clientCode": "10701", "type": 1}
        bs = json.dumps(body, separators=(",", ":"))
        sign = cal_sign(bs, ts, rand_str)
        headers = {
            "Accept": "application/json, text/plain, */*", "Caller": "web",
            "Cms-Device": "default",
            "Mcloud-Channel": "1000101", "Mcloud-Client": "10701",
            "Mcloud-Route": "001", "Mcloud-Sign": f"{ts},{rand_str},{sign}",
            "Mcloud-Version": "7.18.1",
            "x-DeviceInfo": f"||9|7.18.1|chrome|155.0.0.0|{did}||windows 10||zh-CN|||",
            "x-huawei-channelsrc": "10000034", "x-inner-ntwk": "2",
            "x-m4c-caller": "PC", "x-m4c-src": "10002",
            "x-SvcType": "1", "X-Yun-Api-Version": "v1",
            "X-Yun-App-Channel": "10000034", "X-Yun-Channel-Source": "10000034",
            "X-Yun-Client-Info": f"||9|7.18.1|chrome|155.0.0.0|{did}||windows 10||zh-CN|||dW5kZWZpbmVk||",
            "X-Yun-Module-Type": "100", "X-Yun-Svc-Type": "1",
            "INNER-HCY-ROUTER-HTTPS": "1",
            "Content-Type": "application/json;charset=UTF-8",
            "User-Agent": cls.UA,
        }
        r = session.post("https://yun.139.com/orchestration/auth-rebuild/key/v1.0/getRsaPublicKey",
                         headers=headers, data=bs.encode(), timeout=20,
                         proxies={"http": None, "https": None})
        pub = r.json()["data"]["publicKey"]
        aes_key = "".join(random.choices(string.ascii_letters + string.digits, k=16))
        rsa_key = RSA.import_key(base64.b64decode(pub))
        skey = base64.b64encode(PKCS1_v1_5.new(rsa_key).encrypt(aes_key.encode())).decode()
        return skey

    @classmethod
    def _enc_login_body(cls, text: str) -> str:
        iv = random.randbytes(16)
        pad = 16 - len(text) % 16
        data = text.encode("utf-8") + bytes([pad]) * pad
        ct = AES.new(cls.LOGIN_AES_KEY, AES.MODE_CBC, iv).encrypt(data)
        return base64.b64encode(iv + ct).decode()

    @classmethod
    def _dec_login_body(cls, b64: str) -> bytes:
        raw = base64.b64decode(b64.strip())
        plain = AES.new(cls.LOGIN_AES_KEY, AES.MODE_CBC, raw[:16]).decrypt(raw[16:])
        pad = plain[-1]
        if 1 <= pad <= 16:
            plain = plain[:-pad]
        return plain

    @classmethod
    def _dec_layer2(cls, data_hex: str) -> dict:
        """登录响应第二层：hex -> AES-128-ECB(KEY2) -> JSON。"""
        raw = bytes.fromhex(data_hex)
        plain = AES.new(cls.LOGIN_KEY2, AES.MODE_ECB).decrypt(raw)
        pad = plain[-1]
        if 1 <= pad <= 16:
            plain = plain[:-pad]
        return json.loads(plain.decode("utf-8", "replace"))

    def _login_post(self, pathname: str, body: dict, skey: str = "", timeout=20) -> dict:
        """登录通道 POST（body 响应均 AES 加密）。"""
        body_str = json.dumps(body, separators=(",", ":"), ensure_ascii=False)
        headers = self._mk_login_headers(body_str, skey=skey, cool=True)
        headers["Content-Type"] = "application/json;charset=UTF-8"
        headers["Origin"] = "https://yun.139.com"
        headers["Referer"] = "https://yun.139.com/"
        resp = self._session.post(HOST_USER + "/user" + pathname,
                                  headers=headers,
                                  data=self._enc_login_body(body_str).encode(),
                                  timeout=timeout,
                                  proxies={"http": None, "https": None})
        if resp.status_code != 200:
            try:
                resp_len = len(resp.content or b"")
            except Exception:
                resp_len = 0
            raise Yun139Error(
                "LOGIN", f"HTTP {resp.status_code}（响应长度 {resp_len} 字节）", resp.status_code
            )
        try:
            txt = resp.text.strip()
            if txt.startswith("{"):
                return json.loads(txt)
            plain = self._dec_login_body(txt).decode("utf-8", "replace")
            return json.loads(plain)
        except json.JSONDecodeError:
            try:
                resp_len = len(resp.content or b"")
            except Exception:
                resp_len = 0
            raise Yun139Error(
                "LOGIN", f"登录响应非 JSON（HTTP {resp.status_code}，响应长度 {resp_len} 字节）",
                resp.status_code,
            )
        except Exception as exc:
            raise Yun139Error("LOGIN", f"登录响应解密失败: {exc}")

    # ---- 短信验证码登录 ----

    def sms_send_code(self, msisdn: str) -> dict:
        """发送短信验证码。返回 data（含 remainGetTimes 等）。"""
        rnd = "".join(random.choices(string.ascii_letters + string.digits, k=16))
        skey = self.get_mcloud_skey(self._session)
        res = self._login_post("/sms/getSmsCode", {"account": msisdn, "random": rnd}, skey=skey)
        if not res.get("success"):
            raise Yun139Error(str(res.get("code")), res.get("message") or "发送验证码失败")
        return res.get("data") or {}

    def sms_login(self, msisdn: str, sms_code: str) -> dict:
        """短信验证码登录。返回 {authorization, account, user_domain_id, router_info}。"""
        skey = self.get_mcloud_skey(self._session)
        body = {"account": msisdn, "dycPwd": sms_code, "type": 0,
                "autoLogin": True, "ifOpenAccount": "1", "verType": 1}
        return self._finish_login(body, skey)

    # ---- 二维码扫码登录 ----

    @staticmethod
    def make_qrc_session() -> str:
        return "".join(random.choices(string.ascii_letters + string.digits, k=16))

    @staticmethod
    def qrc_login_url(session_id: str, device_id: str = "") -> str:
        if device_id:
            return f"https://yun.139.com/w/#/qrcLogin?sID={session_id}&dID={device_id}&cType=9"
        return f"https://yun.139.com/w/#/qrcLogin?sID={session_id}&cType=9"

    def poll_qrc_login(self, session_id: str, device_id: str = "") -> dict:
        """轮询二维码登录状态（APP 协议 body，已实测验证）。

        返回 {"status": "waiting"|"scanned"|"confirmed"|"expired"|"canceled"}；
        confirmed 时额外带 authorization / account / user_domain_id / router_info。
        """
        secinfo = hashlib.sha1(("fetion.com.cn:" + session_id).encode()).hexdigest().upper()
        body = {
            "msisdn": "", "random": "", "dycpwd": session_id, "cpid": 292,
            "clienttype": 670, "version": "mCloud_4.3.0_536", "pintype": 21,
            "secinfo": secinfo, "loginMode": "0", "extInfo": {},
        }
        try:
            skey = self.get_mcloud_skey(self._session)
            res = self._login_post("/thirdlogin", body, skey=skey)
        except Yun139Error as exc:
            log.warning("poll thirdlogin: %s", exc)
            return {"status": "waiting"}
        if res.get("success"):
            raw = res.get("data")
            if isinstance(raw, str) and raw:
                try:
                    data = self._dec_layer2(raw)
                except Exception as exc:
                    log.warning("layer2 decrypt fail: %s", exc)
                    return {"status": "waiting"}
            elif isinstance(raw, dict):
                data = raw
            else:
                data = {}
            token = data.get("token") or ""
            account = data.get("account") or ""
            udid = data.get("userDomainId") or ""
            router = data.get("routerInfo") or []
            if not token:
                return {"status": "waiting"}
            auth = self._compose_auth(account, token)
            return {"status": "confirmed", "authorization": auth, "account": account,
                    "user_domain_id": udid, "router_info": router,
                    "token": token, "raw": data}
        code = str(res.get("code", ""))
        if code in self.QRC_SCANNED:
            return {"status": "scanned"}
        if code in self.QRC_EXPIRED:
            return {"status": "expired"}
        if code in self.QRC_WAIT_CONFIRM:
            return {"status": "canceled"}
        # 9999 / 200059541 / 其他 → 等待中
        return {"status": "waiting", "code": code}

    @staticmethod
    def _compose_auth(account: str, token: str) -> str:
        """把返回的 token 组装成网盘 API 需要的 authorization。"""
        if not token:
            raise Yun139Error("LOGIN", "登录成功但未返回 token")
        return build_authorization(account, token)

    def _finish_login(self, body: dict, skey: str = "") -> dict:
        res = self._login_post("/thirdlogin", body, skey=skey)
        if res.get("success"):
            raw = res.get("data")
            if isinstance(raw, str) and raw:
                try:
                    data = self._dec_layer2(raw)
                except Exception:
                    data = {}
            elif isinstance(raw, dict):
                data = raw
            else:
                data = {}
            token = data.get("token") or ""
            account = data.get("account") or body.get("account") or ""
            return {"authorization": self._compose_auth(account, token),
                    "account": account,
                    "user_domain_id": data.get("userDomainId") or "",
                    "router_info": data.get("routerInfo") or []}
        code = str(res.get("code", ""))
        msg = res.get("message") or "登录失败"
        raise Yun139Error(code, msg)
