# -*- coding: utf-8 -*-
"""移动云盘直传引擎（不走 WinFsp 挂载盘，支持崩溃本地缓存与重启自动续传）。

直接通过中国移动云盘个人 `/hcy` PC 客户端 HTTP 通道执行：
- 崩溃防丢与断点续传：
  * 任务入队即写持久化账本（`direct_upload_journal.json` / `direct_download_journal.json`）；
  * 监控备份视频封装后原子移入本地暂存缓存目录 `pending_uploads/`，上传过程中绝不删除；
  * 每传完一个分片立即原子落盘 `parts_done`，软件崩溃或断电重启后自动恢复：
    - 监控录像直接从本地缓存继续上传，无需重新拉流/转封装；
    - 大文件直接从上次已完成分片断点续传，不重传已完成分片；
    - 仅在云端确认 `complete_upload` 拿到 `fileId` 后才清理本地暂存缓存；
  * 未完成的直传下载（`.downloading`）同样持久化，重启后自动通过 HTTP `Range` 续传。
- 统一双通道传输看板（TransferBoard）：区分「手动上传/下载 (normal)」与「监控自动备份 (backup)」。
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import queue
import re
import shutil
import threading
import time
from collections import OrderedDict, deque
from typing import Callable, Optional

import requests

from yun139_client import TokenExpiredError, Yun139Client, Yun139Error

log = logging.getLogger("direct_transfer")

UPLOAD_PART_SIZE = 100 * 1024 * 1024        # <= 30GB 文件用 100MB 分片
UPLOAD_PART_SIZE_HUGE = 512 * 1024 * 1024   # > 30GB 文件用 512MB 分片
DOWNLOAD_CHUNK_SIZE = 512 * 1024            # 512KB 流式下载块
SPEED_WINDOW = 5.0
MAX_BOARD_ROWS = 500
JOURNAL_MAX_ENTRIES = 2000
STATS_DAILY_KEEP_DAYS = 180
RETRY_QUEUE_MAX = 1000


class TransferPaused(Exception):
    """任务被用户暂停（保留本地缓存与续传账本）。"""


class TransferCancelled(Exception):
    """任务被用户主动取消。"""


class _UploadRateLimiter:
    """线程安全的全局共享上传令牌桶限速器（多分片/多后台上传线程共享同一配额）。

    采用真实连续令牌桶（而非按单次 read 设独立 deadline），彻底消除 Windows
    15.6ms 定时器粒度在 8KB 小块读取下导致限速暴跌至 0.5 MB/s 的严重偏差：
    - ``set_limit_mbs(mb_per_sec)``：设置全局上传上限（MB/s，按 1024*1024 字节/秒，与界面显示一致），``<= 0`` 表示不限速；
    - ``acquire(nbytes, check_interrupt)``：按真实经过时间连续补充令牌；单次 sleep 步长不超过 0.1s，
      并在每个步长前调用 ``check_interrupt``，保证暂停/取消可即时响应且多并发误差控制在 ±2% 以内。
    """

    def __init__(self, limit_mbs: float = 0.0):
        self._lock = threading.Lock()
        self._rate_bps = 0.0
        self._tokens = 0.0
        self._last_ts = time.monotonic()
        self.set_limit_mbs(limit_mbs)

    def set_limit_mbs(self, mb_per_sec: float):
        try:
            val = float(mb_per_sec or 0.0)
        except (TypeError, ValueError):
            val = 0.0
        rate = max(0.0, val) * 1024.0 * 1024.0
        with self._lock:
            self._rate_bps = rate
            self._last_ts = time.monotonic()
            self._tokens = 0.0

    @property
    def limit_mbs(self) -> float:
        with self._lock:
            return self._rate_bps / (1024.0 * 1024.0)

    def acquire(self, nbytes: int, check_interrupt: Optional[Callable[[], None]] = None):
        n = float(int(nbytes or 0))
        if n <= 0:
            return
        with self._lock:
            rate = self._rate_bps
            if rate <= 0:
                return
            now = time.monotonic()
            elapsed = max(0.0, now - self._last_ts)
            self._last_ts = now
            # 平滑窗口约 0.05s（下限 32KB）：至少覆盖 3 个 Windows 15.6ms 时钟滴答，高限速（如 50~100 MB/s）不截顶且不产生明显突发冲峰
            burst = max(32768.0, rate * 0.05)
            # 注意：若先前已被多并发透支（self._tokens < 0），按真实经过时间回补而不丢弃债务
            self._tokens = min(burst, self._tokens + elapsed * rate)
            self._tokens -= n
            deficit = -self._tokens
            if deficit <= 0.0:
                return
            deadline = now + (deficit / rate)
        while True:
            if check_interrupt is not None:
                check_interrupt()
            with self._lock:
                if self._rate_bps <= 0:
                    return
            remain = deadline - time.monotonic()
            if remain <= 0:
                return
            time.sleep(min(0.1, remain))


class _FileSlice:
    """分片流式读取器：按小块喂给 requests.put，并即时响应暂停/取消与全局限速。"""

    def __init__(
        self,
        fh,
        remaining: int,
        on_bytes: Optional[Callable[[int], None]] = None,
        limiter: Optional[_UploadRateLimiter] = None,
        check_interrupt: Optional[Callable[[], None]] = None,
    ):
        self.fh = fh
        self.remaining = int(remaining)
        self.on_bytes = on_bytes
        self.limiter = limiter
        self.check_interrupt = check_interrupt
        self._pending_exc: Optional[Exception] = None

    def read(self, size: int = -1) -> bytes:
        if self._pending_exc is not None:
            exc, self._pending_exc = self._pending_exc, None
            raise exc
        if self.remaining <= 0:
            return b""
        n = self.remaining if (size is None or size < 0) else min(size, self.remaining)
        data = self.fh.read(n)
        self.remaining -= len(data)
        if self.limiter is not None and data:
            self.limiter.acquire(len(data), check_interrupt=self.check_interrupt)
        if self.on_bytes is not None and data:
            try:
                self.on_bytes(len(data))
            except Exception as exc:
                self._pending_exc = exc
        return data


def _norm_cloud_path(path: str) -> str:
    p = (path or "/").replace("\\", "/").strip()
    while "//" in p:
        p = p.replace("//", "/")
    if not p.startswith("/"):
        p = "/" + p
    if len(p) > 1 and p.endswith("/"):
        p = p[:-1]
    return p


_WIN_RESERVED_NAMES = {"CON", "PRN", "AUX", "NUL"} | {f"COM{i}" for i in range(1, 10)} | {
    f"LPT{i}" for i in range(1, 10)
}


def _safe_download_name(name: str) -> str:
    """净化云端文件名，阻止路径穿越与 Windows 非法/保留文件名。"""
    if not isinstance(name, str):
        name = str(name or "")
    raw = name.replace("\\", "/")
    base = raw.rsplit("/", 1)[-1]
    if base in ("", ".", ".."):
        raise ValueError(f"非法下载文件名: {name!r}")
    cleaned = "".join(
        "_" if (ch in '<>:"/\\|?*' or ord(ch) < 32) else ch
        for ch in base
    )
    cleaned = cleaned.rstrip(" .")
    if cleaned in ("", ".", ".."):
        raise ValueError(f"非法下载文件名: {name!r}")
    stem = cleaned.split(".", 1)[0].upper()
    if stem in _WIN_RESERVED_NAMES:
        cleaned = "_" + cleaned
    return cleaned


def _safe_join_under(base_dir: str, name: str) -> str:
    """在 base_dir 下安全拼接单层文件名；越界/穿越一律抛 ValueError。"""
    safe_name = _safe_download_name(name)
    base_abs = os.path.abspath(base_dir)
    final_path = os.path.abspath(os.path.join(base_abs, safe_name))
    try:
        common = os.path.commonpath([base_abs, final_path])
    except ValueError:
        raise ValueError(f"下载路径越界: {name!r}")
    if common != base_abs or final_path == base_abs:
        raise ValueError(f"下载路径越界: {name!r}")
    return final_path


def _safe_file_component(text: str, fallback: str = "item") -> str:
    """净化单个文件名组成部分（保留中文/空格语义，非法字符替换为下划线）。"""
    s = str(text or "").strip()
    s = "".join(
        "_" if (ch in '<>:"/\\|?*' or ord(ch) < 32) else ch
        for ch in s
    )
    s = s.strip(" .")
    if not s:
        s = fallback
    return s


_CAM_ORPHAN_RE = re.compile(
    r"^cam__(?P<dev>.+?)__(?P<day>\d{4}-\d{2}-\d{2})__(?P<span_name>\d{4,6}-\d{4,6})__(?P<mac>.+?)_(?P<a>\d+)_(?P<b>\d+)\.mp4$"
)
_FAILED_ORPHAN_RE = re.compile(
    r"^(?P<day>\d{4}-\d{2}-\d{2})_(?P<dev>.+?)_(?P<span_name>\d{4,6}-\d{4,6})__(?P<mac>.+?)_(?P<a>\d+)_(?P<b>\d+)\.mp4$"
)
_BK_ORPHAN_RE = re.compile(
    r"^bk_(?P<mac>.+?)_(?P<a>\d+)_(?P<b>\d+)\.mp4$"
)
_GENERIC_ORPHAN_RE = re.compile(
    r"^.+?__(?P<mac>.+?)_(?P<a>\d+)_(?P<b>\d+)\.mp4$"
)


class _OrphanMatch:
    """兼容 re.Match 的轻量对象（供 _ORPHAN_RE 统一两种缓存文件名格式）。"""

    def __init__(self, kind: str, groups: dict, raw: str):
        self.kind = kind
        self._groups = dict(groups)
        self._raw = str(raw)

    def group(self, name=None, default=None):
        if name is None or name == 0:
            return self._raw
        if isinstance(name, int):
            keys = ["dev", "day", "span_name", "mac", "a", "b"]
            return self._groups.get(keys[name - 1], default)
        return self._groups.get(name, default)

    def groupdict(self):
        return dict(self._groups)

    def groups(self):
        keys = ["dev", "day", "span_name", "mac", "a", "b"]
        return tuple(self._groups.get(k) for k in keys)


class _OrphanMatcher:
    """兼容 pending_uploads 旧格式、新可读失败命名格式与 bk_* 旧文件名。"""

    def match(self, filename: str):
        fn = str(filename or "")
        m = _CAM_ORPHAN_RE.match(fn)
        if m:
            return _OrphanMatch("cam", m.groupdict(), fn)
        m = _FAILED_ORPHAN_RE.match(fn)
        if m:
            return _OrphanMatch("failed", m.groupdict(), fn)
        m = _BK_ORPHAN_RE.match(fn)
        if m:
            g = m.groupdict()
            try:
                a = int(g.get("a") or 0)
            except (TypeError, ValueError):
                a = 0
            if a > 0:
                try:
                    b = int(g.get("b") or (a + 1800))
                except (TypeError, ValueError):
                    b = a + 1800
                g["day"] = time.strftime("%Y-%m-%d", time.localtime(a))
                g["span_name"] = time.strftime("%H%M", time.localtime(a)) + "-" + time.strftime(
                    "%H%M", time.localtime(b if b > a else a + 1800)
                )
            else:
                g["day"] = time.strftime("%Y-%m-%d")
                g["span_name"] = "0000-0000"
            g.setdefault("dev", "摄像头")
            return _OrphanMatch("bk", g, fn)
        m = _GENERIC_ORPHAN_RE.match(fn)
        if m:
            g = m.groupdict()
            try:
                a = int(g.get("a") or 0)
                b = int(g.get("b") or 0)
            except (TypeError, ValueError):
                a = b = 0
            if a > 0:
                g["day"] = time.strftime("%Y-%m-%d", time.localtime(a))
                g["span_name"] = time.strftime("%H%M", time.localtime(a)) + "-" + time.strftime(
                    "%H%M", time.localtime(b if b > a else a + 1800)
                )
            else:
                g["day"] = time.strftime("%Y-%m-%d")
                g["span_name"] = "0000-0000"
            g.setdefault("dev", "摄像头")
            return _OrphanMatch("failed", g, fn)
        return None

    def __getattr__(self, name):
        # 保留类似 re.Pattern 的常用访问
        if name == "pattern":
            return "cam__...__YYYY-MM-DD__HHMM-HHMM__MAC_start_end.mp4"
        raise AttributeError(name)


def _parse_orphan_name(filename: str, fallback_ts: float = 0.0):
    m = _ORPHAN_RE.match(filename)
    if not m:
        return None
    g = m.groupdict()
    kind = m.kind
    try:
        a = int(g.get("a") or 0)
        b = int(g.get("b") or 0)
    except (TypeError, ValueError):
        return None
    if kind == "bk" and (a <= 0 or b <= 0):
        ft = float(fallback_ts or time.time())
        a = int(ft) - 1800
        b = int(ft)
        g["a"], g["b"] = str(a), str(b)
        g["day"] = time.strftime("%Y-%m-%d", time.localtime(ft))
        g["span_name"] = time.strftime("%H%M", time.localtime(a)) + "-" + time.strftime(
            "%H%M", time.localtime(b)
        )
    if a <= 0 and fallback_ts:
        a = int(fallback_ts)
        g["a"] = str(a)
    if not g.get("day"):
        ts = a if a > 0 else time.time()
        g["day"] = time.strftime("%Y-%m-%d", time.localtime(ts))
    if not g.get("span_name"):
        ts = a if a > 0 else time.time()
        g["span_name"] = time.strftime("%H%M", time.localtime(ts)) + "-" + time.strftime(
            "%H%M", time.localtime(b if b > 0 else ts + 1800)
        )
    if not g.get("dev"):
        g["dev"] = "摄像头"
    g["a"], g["b"] = str(a), str(b)
    return g


_ORPHAN_RE = _OrphanMatcher()


def _split_cloud_path(path: str) -> list[str]:
    p = _norm_cloud_path(path)
    if p == "/":
        return []
    return [seg for seg in p.strip("/").split("/") if seg]


def _compute_file_hashes(local_path: str, check_interrupt: Optional[Callable[[], None]] = None) -> dict:
    """计算文件 SHA256（移动云盘秒传与校验所需）。"""
    sha = hashlib.sha256()
    with open(local_path, "rb") as f:
        while True:
            if check_interrupt:
                check_interrupt()
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            sha.update(chunk)
    return {"sha256": sha.hexdigest().upper()}


class CloudPathResolver:
    """云端目录路径 ↔ fileId 缓存与原子建目录器（带容量上限 LRU 淘汰）。"""

    DIR_CACHE_MAX = 500
    PATH_ID_MAX = 5000

    def __init__(self, client: Yun139Client, ttl: float = 30.0):
        self.client = client
        self.ttl = ttl
        self._lock = threading.RLock()
        self._dir_cache: dict[str, tuple[float, list[dict]]] = {}
        self._path_id: OrderedDict[str, str] = OrderedDict([("/", "/")])

    def invalidate(self, parent_id: Optional[str] = None, cloud_path: Optional[str] = None):
        with self._lock:
            if parent_id is None and cloud_path is None:
                self._dir_cache.clear()
                self._path_id = OrderedDict([("/", "/")])
                return
            if parent_id:
                self._dir_cache.pop(parent_id, None)
            if cloud_path:
                norm = _norm_cloud_path(cloud_path)
                for k in list(self._path_id.keys()):
                    if k == norm or k.startswith(norm.rstrip("/") + "/"):
                        self._path_id.pop(k, None)

    def _put_dir_cache_locked(self, parent_id: str, items: list[dict]):
        now = time.time()
        self._dir_cache[parent_id] = (now, list(items))
        while len(self._dir_cache) > self.DIR_CACHE_MAX:
            oldest = min(self._dir_cache, key=lambda k: self._dir_cache[k][0])
            self._dir_cache.pop(oldest, None)

    def _put_path_id_locked(self, path: str, file_id: str):
        self._path_id[path] = file_id
        self._path_id.move_to_end(path)
        while len(self._path_id) > self.PATH_ID_MAX:
            oldest = next(iter(self._path_id))
            if oldest == "/":
                self._path_id.move_to_end(oldest)
                if len(self._path_id) <= 1:
                    break
                oldest = next(iter(self._path_id))
            self._path_id.pop(oldest, None)

    def list_dir(self, parent_id: str = "/", force: bool = False) -> list[dict]:
        now = time.time()
        with self._lock:
            cached = self._dir_cache.get(parent_id)
            if not force and cached and now - cached[0] < self.ttl:
                self._dir_cache[parent_id] = (now, cached[1])
                return list(cached[1])
        items = self.client.list_dir(parent_id)
        with self._lock:
            self._put_dir_cache_locked(parent_id, items)
        return list(items)

    def resolve_folder(self, cloud_path: str, create: bool = False) -> Optional[str]:
        norm = _norm_cloud_path(cloud_path)
        if norm == "/":
            return "/"
        with self._lock:
            cached_id = self._path_id.get(norm)
            if cached_id:
                self._path_id.move_to_end(norm)
                return cached_id

        cur_id = "/"
        cur_path = ""
        for seg in _split_cloud_path(norm):
            cur_path = f"{cur_path}/{seg}"
            with self._lock:
                hit = self._path_id.get(cur_path)
                if hit:
                    self._path_id.move_to_end(cur_path)
            if hit:
                cur_id = hit
                continue

            with self._lock:
                hit = self._path_id.get(cur_path)
                if hit:
                    self._path_id.move_to_end(cur_path)
                    cur_id = hit
                    continue
                items = self.list_dir(cur_id, force=False)
                found = next(
                    (it for it in items if it.get("type") == "folder" and it.get("name") == seg),
                    None,
                )
                if found is None and create:
                    items = self.list_dir(cur_id, force=True)
                    found = next(
                        (it for it in items if it.get("type") == "folder" and it.get("name") == seg),
                        None,
                    )
                if found is not None:
                    cur_id = found["fileId"]
                    self._put_path_id_locked(cur_path, cur_id)
                    continue
                if not create:
                    return None
                new_id = self.client.create_folder(cur_id, seg)
                if not new_id:
                    raise Yun139Error("MKDIR", f"创建目录失败: {cur_path}")
                self._dir_cache.pop(cur_id, None)
                cur_id = new_id
                self._put_path_id_locked(cur_path, cur_id)
        return cur_id


class DirectUploadJournal:
    """直传上传持久化断点账本（入队即落盘 + 每分片原子落盘，崩溃不丢进度）。"""

    def __init__(self, path: str):
        self.path = path
        self._lock = threading.RLock()
        self.tasks: dict[str, dict] = {}
        self._load()

    def _load(self):
        if not os.path.isfile(self.path):
            return
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                data = json.load(f)
            dropped = 0
            for t in data.get("tasks") or []:
                k = t.get("key")
                lp = t.get("local_path") or ""
                if k and lp and os.path.isfile(lp):
                    self.tasks[k] = t
                else:
                    dropped += 1
            if dropped:
                log.info("上传续传账本清理 %d 条本地文件已不存在的记录", dropped)
            self._trim_locked()
            if dropped:
                self._flush_locked()
        except Exception as exc:
            log.warning("加载直传续传账本失败: %s", exc)

    def _trim_locked(self):
        """账本安全上限：超限时优先清理本地缓存已不存在的孤儿条目，绝不删除仍有有效本地待传缓存的未完成断点。"""
        if len(self.tasks) <= JOURNAL_MAX_ENTRIES:
            return
        ordered = sorted(
            self.tasks.items(),
            key=lambda kv: (float((kv[1] or {}).get("updated") or 0.0), float((kv[1] or {}).get("created") or 0.0), str(kv[0])),
        )
        # 超限时先清理全部孤儿条目，再按安全上限裁剪；仍有有效本地缓存的断点不删
        for k, t in ordered:
            lp = str((t or {}).get("local_path") or "")
            if not lp or not os.path.isfile(lp):
                self.tasks.pop(k, None)
        if len(self.tasks) > JOURNAL_MAX_ENTRIES:
            log.warning(
                "上传续传账本仍有 %d 条有效本地缓存断点（超过软上限 %d），保留待传缓存不予删除",
                len(self.tasks), JOURNAL_MAX_ENTRIES,
            )

    def _flush_locked(self):
        try:
            self._trim_locked()
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"tasks": list(self.tasks.values())}, f, ensure_ascii=False, indent=1)
                f.flush()
                try:
                    os.fsync(f.fileno())
                except OSError:
                    pass
            os.replace(tmp, self.path)
        except OSError as exc:
            log.warning("保存直传续传账本失败: %s", exc)

    def flush(self):
        with self._lock:
            self._flush_locked()

    @staticmethod
    def make_key(account: str, cloud_path: str, local_path: str) -> str:
        return f"{account or '*'}|{_norm_cloud_path(cloud_path)}|{os.path.abspath(local_path)}"

    def register_intent(
        self,
        key: str,
        account: str,
        local_path: str,
        cloud_dir: str,
        cloud_name: str,
        size: int,
        parent_id: str = "",
        scope: str = "normal",
        overwrite_mode: str = "auto_rename",
        delete_local_on_success: bool = False,
        backup_meta: Optional[dict] = None,
    ) -> dict:
        """入队或本地暂存完成瞬间立即登记意图并 fsync 落盘。"""
        norm_dir = _norm_cloud_path(cloud_dir)
        cloud_path = f"/{cloud_name}" if norm_dir == "/" else f"{norm_dir}/{cloud_name}"
        with self._lock:
            existing = self.tasks.get(key)
            if existing and existing.get("size") == int(size):
                # 已有同任务记录：保留已有 sha256/file_id/upload_id/parts_done，仅更新元数据
                existing["account"] = account or existing.get("account") or ""
                existing["local_path"] = os.path.abspath(local_path)
                existing["cloud_dir"] = norm_dir
                existing["cloud_name"] = cloud_name
                existing["cloud_path"] = cloud_path
                if parent_id:
                    existing["parent_id"] = parent_id
                existing["overwrite_mode"] = overwrite_mode
                existing["delete_local_on_success"] = bool(delete_local_on_success)
                if backup_meta:
                    existing["backup_meta"] = dict(backup_meta)
                existing["updated"] = time.time()
                self._flush_locked()
                return dict(existing)

            rec = {
                "key": key,
                "account": account or "",
                "local_path": os.path.abspath(local_path),
                "cloud_dir": norm_dir,
                "cloud_name": cloud_name,
                "cloud_path": cloud_path,
                "parent_id": parent_id or "",
                "size": int(size),
                "sha256": "",
                "file_id": "",
                "upload_id": "",
                "part_size": 0,
                "parts_done": [],
                "scope": scope,
                "overwrite_mode": overwrite_mode,
                "delete_local_on_success": bool(delete_local_on_success),
                "backup_meta": dict(backup_meta) if backup_meta else None,
                "created": time.time(),
                "updated": time.time(),
            }
            self.tasks[key] = rec
            self._flush_locked()
            return dict(rec)

    def update_hash(self, key: str, sha256: str):
        with self._lock:
            t = self.tasks.get(key)
            if t and t.get("sha256") != sha256:
                t["sha256"] = sha256
                t["updated"] = time.time()
                self._flush_locked()

    def update_local_path(self, key: str, new_local_path: str):
        """原子更新续传账本的 local_path，完整保留 file_id/upload_id/parts_done/sha256 断点进度。"""
        if not key or not new_local_path:
            return False
        with self._lock:
            t = self.tasks.get(key)
            if not t:
                return False
            t["local_path"] = os.path.abspath(new_local_path)
            t["updated"] = time.time()
            self._flush_locked()
            return True

    def update_backup_meta(self, key: str, backup_meta: Optional[dict]):
        with self._lock:
            t = self.tasks.get(key)
            if t is None:
                return
            t["backup_meta"] = dict(backup_meta) if backup_meta else None
            t["updated"] = time.time()
            self._flush_locked()

    def get_resumable(self, key: str, size: int, sha256: str) -> Optional[dict]:
        with self._lock:
            t = self.tasks.get(key)
            if (
                t
                and t.get("size") == int(size)
                and t.get("sha256") == sha256
                and t.get("file_id")
                and t.get("upload_id")
            ):
                return dict(t)
        return None

    def mark_started(
        self,
        key: str,
        account: str,
        parent_id: str,
        sha256: str,
        file_id: str,
        upload_id: str,
        part_size: int,
    ):
        with self._lock:
            t = self.tasks.get(key)
            if not t:
                return
            t["account"] = account
            t["parent_id"] = parent_id
            t["sha256"] = sha256
            t["file_id"] = file_id
            t["upload_id"] = upload_id
            t["part_size"] = int(part_size)
            t["parts_done"] = []
            t["updated"] = time.time()
            self._flush_locked()

    def mark_part_done(self, key: str, part_number: int):
        """每完成一个分片立即 fsync 落盘（单分片 100MB，落盘开销可忽略且崩溃零丢分片）。"""
        with self._lock:
            t = self.tasks.get(key)
            if not t:
                return
            parts = t.setdefault("parts_done", [])
            if part_number not in parts:
                parts.append(part_number)
                t["updated"] = time.time()
                self._flush_locked()

    def finish(self, key: str):
        with self._lock:
            if self.tasks.pop(key, None) is not None:
                self._flush_locked()

    def pending_tasks(self, scope: Optional[str] = None) -> list[dict]:
        with self._lock:
            out = []
            for t in self.tasks.values():
                if scope and t.get("scope") != scope:
                    continue
                if os.path.isfile(t.get("local_path") or ""):
                    out.append(dict(t))
            out.sort(key=lambda x: x.get("created") or 0)
            return out

    def cache_summary(self) -> dict:
        """汇总本地待续传缓存统计。"""
        tasks = self.pending_tasks()
        total_bytes = 0
        backup_cnt = 0
        normal_cnt = 0
        for t in tasks:
            try:
                total_bytes += os.path.getsize(t["local_path"])
            except OSError:
                total_bytes += int(t.get("size") or 0)
            if t.get("scope") == "backup":
                backup_cnt += 1
            else:
                normal_cnt += 1
        return {
            "count": len(tasks),
            "backup_count": backup_cnt,
            "normal_count": normal_cnt,
            "bytes": total_bytes,
        }


class DirectDownloadJournal:
    """直传下载断点账本：软件崩溃后可从 `.downloading` 继续 HTTP Range 下载。"""

    def __init__(self, path: str):
        self.path = path
        self._lock = threading.RLock()
        self.tasks: dict[str, dict] = {}
        self._load()

    def _load(self):
        if not os.path.isfile(self.path):
            return
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                data = json.load(f)
            for t in data.get("tasks") or []:
                k = t.get("key")
                if k:
                    self.tasks[k] = t
        except Exception as exc:
            log.warning("加载下载续传账本失败: %s", exc)

    def _flush_locked(self):
        try:
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"tasks": list(self.tasks.values())}, f, ensure_ascii=False, indent=1)
            os.replace(tmp, self.path)
        except OSError as exc:
            log.warning("保存下载续传账本失败: %s", exc)

    @staticmethod
    def make_key(file_id: str, local_dir: str, name: str) -> str:
        return f"{file_id}|{os.path.abspath(os.path.join(local_dir, name))}"

    def register(self, file_id: str, name: str, size: int, local_dir: str, cloud_path: str, account: str) -> str:
        k = self.make_key(file_id, local_dir, name)
        with self._lock:
            self.tasks[k] = {
                "key": k,
                "file_id": file_id,
                "name": name,
                "size": int(size or 0),
                "local_dir": os.path.abspath(local_dir),
                "cloud_path": cloud_path,
                "account": account or "",
                "created": time.time(),
            }
            self._flush_locked()
        return k

    def finish(self, key: str):
        with self._lock:
            if self.tasks.pop(key, None) is not None:
                self._flush_locked()

    def pending_tasks(self) -> list[dict]:
        with self._lock:
            return [dict(t) for t in self.tasks.values()]


class MonthlyStats:
    """分通道实时累计流量统计（月度/今日/最近180天daily持久化 + 本次运行内存统计）。

    通道划分：
    - 移动云盘直传上行：up / cloud_up（监控直传 + 手动上传）
    - 移动云盘直传下行：down / cloud_down（云盘文件下载）
    - 移动爱家拉流下行：ydkj_down（摄像头 HLS 云回放拉流）
    """

    DAILY_KEEP_DAYS = STATS_DAILY_KEEP_DAYS

    def __init__(self, path: str):
        self.path = path
        self._lock = threading.Lock()
        self._data = {
            "month": time.strftime("%Y-%m"),
            "up": 0,
            "down": 0,
            "ydkj_down": 0,
            "day": time.strftime("%Y-%m-%d"),
            "today_up": 0,
            "today_down": 0,
            "today_ydkj_down": 0,
            "daily": {},
        }
        self._session = {"up": 0, "down": 0, "ydkj_down": 0}
        self._last_save = 0.0
        self._load()

    def _trim_daily_locked(self):
        daily = self._data.get("daily")
        if not isinstance(daily, dict):
            self._data["daily"] = {}
            return
        if len(daily) > self.DAILY_KEEP_DAYS:
            keep_keys = sorted(str(k) for k in daily.keys())[-self.DAILY_KEEP_DAYS:]
            keep_set = set(keep_keys)
            self._data["daily"] = {k: v for k, v in daily.items() if str(k) in keep_set}

    def _load(self):
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                d = json.load(f)
            if not isinstance(d, dict):
                return
            cur_m = time.strftime("%Y-%m")
            cur_d = time.strftime("%Y-%m-%d")
            if d.get("month") == cur_m:
                self._data["up"] = int(d.get("up") or 0)
                self._data["down"] = int(d.get("down") or 0)
                self._data["ydkj_down"] = int(d.get("ydkj_down") or 0)
            if d.get("day") == cur_d:
                self._data["today_up"] = int(d.get("today_up") or 0)
                self._data["today_down"] = int(d.get("today_down") or 0)
                self._data["today_ydkj_down"] = int(d.get("today_ydkj_down") or 0)
            raw_daily = d.get("daily")
            if isinstance(raw_daily, dict):
                clean_daily = {}
                for dk, dv in raw_daily.items():
                    if not isinstance(dk, str) or len(dk) != 10:
                        continue
                    if isinstance(dv, dict):
                        clean_daily[dk] = {
                            "up": int(dv.get("up") or 0),
                            "down": int(dv.get("down") or 0),
                            "ydkj_down": int(dv.get("ydkj_down") or 0),
                        }
                self._data["daily"] = clean_daily
            self._trim_daily_locked()
        except Exception:
            pass

    def _rollover_locked(self):
        cur_m = time.strftime("%Y-%m")
        if self._data.get("month") != cur_m:
            self._data["month"] = cur_m
            self._data["up"] = 0
            self._data["down"] = 0
            self._data["ydkj_down"] = 0
        cur_d = time.strftime("%Y-%m-%d")
        if self._data.get("day") != cur_d:
            self._data["day"] = cur_d
            self._data["today_up"] = 0
            self._data["today_down"] = 0
            self._data["today_ydkj_down"] = 0
        self._trim_daily_locked()

    def add(self, direction: str, nbytes: int, force_save: bool = False):
        if nbytes <= 0:
            return
        nb = int(nbytes)
        with self._lock:
            self._rollover_locked()
            if direction == "上传":
                mkey, dkey, skey, daily_key = "up", "today_up", "up", "up"
            elif direction == "爱家拉流":
                mkey, dkey, skey, daily_key = "ydkj_down", "today_ydkj_down", "ydkj_down", "ydkj_down"
            else:
                mkey, dkey, skey, daily_key = "down", "today_down", "down", "down"
            self._data[mkey] = int(self._data.get(mkey, 0)) + nb
            self._data[dkey] = int(self._data.get(dkey, 0)) + nb
            self._session[skey] = int(self._session.get(skey, 0)) + nb
            daily = self._data.setdefault("daily", {})
            cur_d = str(self._data.get("day") or time.strftime("%Y-%m-%d"))
            day_rec = daily.get(cur_d)
            if not isinstance(day_rec, dict):
                day_rec = {"up": 0, "down": 0, "ydkj_down": 0}
                daily[cur_d] = day_rec
            day_rec[daily_key] = int(self._data.get(dkey, 0))
            self._trim_daily_locked()
            now = time.time()
            if force_save or now - self._last_save >= 5.0:
                self._save_locked()

    def _save_locked(self):
        try:
            self._trim_daily_locked()
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self._data, f, ensure_ascii=False)
            os.replace(tmp, self.path)
            self._last_save = time.time()
        except OSError:
            pass

    def flush(self):
        with self._lock:
            self._save_locked()

    def snapshot(self) -> dict:
        with self._lock:
            self._rollover_locked()
            out = dict(self._data)
            out["session_up"] = self._session["up"]
            out["session_down"] = self._session["down"]
            out["session_ydkj_down"] = self._session["ydkj_down"]
            return out


# 兼容任务与外部调用别名
TransferStats = MonthlyStats


class TransferBoard:
    """统一双通道传输看板（手动上传/下载 normal + 监控自动备份 backup + 移动爱家拉流实时流量）。"""

    def __init__(self, stats: MonthlyStats):
        self.stats = stats
        self._lock = threading.RLock()
        self._seq = 0
        self._tasks: dict[int, dict] = {}
        self._samples_up: deque[tuple[float, int]] = deque()
        self._samples_down: deque[tuple[float, int]] = deque()
        self._samples_ydkj_down: deque[tuple[float, int]] = deque()
        # 最近 60 秒滚动流量历史：(cloud_up_bps, cloud_down_bps, ydkj_down_bps)
        self._history: deque[tuple[float, float, float]] = deque([(0.0, 0.0, 0.0)] * 60, maxlen=60)

    def begin(
        self,
        direction: str,
        name: str,
        total: int,
        cloud_path: str = "",
        local_path: str = "",
        scope: str = "normal",
        state: str = "queued",
        account: str = "",
        journal_key: str = "",
        note: str = "",
    ) -> int:
        with self._lock:
            self._seq += 1
            tid = self._seq
            now = time.time()
            self._tasks[tid] = {
                "id": tid,
                "direction": direction,
                "name": name,
                "cloud_path": cloud_path,
                "local_path": local_path,
                "account": account,
                "scope": scope,
                "journal_key": journal_key,
                "total": int(total or 0),
                "done": 0,
                "state": state,
                "note": note,
                "error": "",
                "created": now,
                "updated": now,
                "samples": deque([(now, 0)], maxlen=40),
                "pause_flag": False,
                "cancel_flag": False,
            }
            self._trim_locked()
            return tid

    def _trim_locked(self):
        if len(self._tasks) <= MAX_BOARD_ROWS:
            return
        finished = [
            tid
            for tid, t in self._tasks.items()
            if t["state"] in ("done", "failed", "cancelled")
        ]
        finished.sort(key=lambda i: self._tasks[i]["updated"])
        for tid in finished[: len(self._tasks) - MAX_BOARD_ROWS]:
            self._tasks.pop(tid, None)

    def get_task(self, tid: int) -> Optional[dict]:
        with self._lock:
            t = self._tasks.get(tid)
            return dict(t) if t else None

    def set_total(self, tid: int, total: int):
        with self._lock:
            t = self._tasks.get(tid)
            if t:
                t["total"] = int(total or 0)
                t["updated"] = time.time()

    def set_local_path(self, tid: int, local_path: str):
        with self._lock:
            t = self._tasks.get(tid)
            if t:
                t["local_path"] = str(local_path or "")
                t["updated"] = time.time()

    def set_state(self, tid: int, state: str, note: str = ""):
        with self._lock:
            t = self._tasks.get(tid)
            if t:
                t["state"] = state
                if note:
                    t["note"] = note
                t["updated"] = time.time()
                if state in ("done", "failed", "cancelled"):
                    self._trim_locked()

    def set_done(self, tid: int, done: int, delta_bytes: int = 0):
        now = time.time()
        direction = ""
        with self._lock:
            t = self._tasks.get(tid)
            if not t:
                return
            prev = t["done"]
            new_done = max(0, int(done))
            inc = delta_bytes if delta_bytes > 0 else max(0, new_done - prev)
            t["done"] = new_done
            t["updated"] = now
            t["samples"].append((now, new_done))
            direction = t["direction"]
            if inc > 0:
                q = self._samples_up if direction == "上传" else self._samples_down
                q.append((now, inc))
                cutoff = now - SPEED_WINDOW
                while q and q[0][0] < cutoff:
                    q.popleft()
        if inc > 0:
            self.stats.add(direction, inc)

    def finish(self, tid: int, ok: bool, error: str = "", note: str = ""):
        with self._lock:
            t = self._tasks.get(tid)
            if not t:
                return
            if ok:
                t["state"] = "done"
                if t["total"] > 0:
                    t["done"] = t["total"]
                t["error"] = ""
                if note:
                    t["note"] = note
            else:
                if t.get("cancel_flag"):
                    t["state"] = "cancelled"
                elif t.get("pause_flag"):
                    t["state"] = "paused"
                else:
                    t["state"] = "failed"
                t["error"] = str(error or "")[:240]
            t["updated"] = time.time()
            self._trim_locked()
        self.stats.flush()

    def request_pause(self, tid: int) -> bool:
        with self._lock:
            t = self._tasks.get(tid)
            if not t or t["state"] not in ("queued", "active"):
                return False
            t["pause_flag"] = True
            if t["state"] == "queued":
                t["state"] = "paused"
            t["updated"] = time.time()
            return True

    def request_pause_preserve(self, tid: int) -> bool:
        """将任意未完成任务转为暂停并保留断点/缓存（用于监控备份防丢保护）。"""
        with self._lock:
            t = self._tasks.get(tid)
            if not t or t["state"] in ("done", "cancelled"):
                return False
            t["cancel_flag"] = False
            t["pause_flag"] = True
            t["state"] = "paused"
            t["error"] = ""
            t["note"] = "已暂停（保留本地缓存与断点）"
            t["updated"] = time.time()
            return True

    def has_active_tasks(self) -> bool:
        """是否存在排队/进行中的传输任务（用于云电脑防休眠判定）。"""
        with self._lock:
            return any(t["state"] in ("queued", "active") for t in self._tasks.values())

    def request_resume(self, tid: int) -> bool:
        with self._lock:
            t = self._tasks.get(tid)
            if not t or t["state"] not in ("paused", "failed"):
                return False
            t["pause_flag"] = False
            t["cancel_flag"] = False
            t["error"] = ""
            t["state"] = "queued"
            t["updated"] = time.time()
            return True

    def request_cancel(self, tid: int) -> bool:
        with self._lock:
            t = self._tasks.get(tid)
            if not t or t["state"] in ("done", "cancelled"):
                return False
            t["cancel_flag"] = True
            t["pause_flag"] = False
            if t["state"] in ("queued", "paused", "failed"):
                t["state"] = "cancelled"
            t["updated"] = time.time()
            self._trim_locked()
            return True

    def is_paused(self, tid: int) -> bool:
        with self._lock:
            t = self._tasks.get(tid)
            return bool(t and t.get("pause_flag"))

    def is_cancelled(self, tid: int) -> bool:
        with self._lock:
            t = self._tasks.get(tid)
            return bool(t and t.get("cancel_flag"))

    def clear_done(self, scope: Optional[str] = None) -> int:
        with self._lock:
            drop = [
                tid
                for tid, t in self._tasks.items()
                if t["state"] in ("done", "cancelled")
                and (scope is None or t["scope"] == scope)
            ]
            for tid in drop:
                self._tasks.pop(tid, None)
            return len(drop)

    def record_ydkj_down(self, nbytes: int):
        """上报移动爱家摄像头拉流（ffmpeg HLS 下载）实时下行字节数。"""
        if nbytes <= 0:
            return
        nb = int(nbytes)
        now = time.time()
        cutoff = now - SPEED_WINDOW
        with self._lock:
            self._samples_ydkj_down.append((now, nb))
            while self._samples_ydkj_down and self._samples_ydkj_down[0][0] < cutoff:
                self._samples_ydkj_down.popleft()
        self.stats.add("爱家拉流", nb)

    def channel_speeds(self) -> dict:
        """返回分通道实时速度（字节/秒）：移动云盘上行/下行 + 移动爱家拉流下行。"""
        now = time.time()
        cutoff = now - SPEED_WINDOW
        with self._lock:
            while self._samples_up and self._samples_up[0][0] < cutoff:
                self._samples_up.popleft()
            while self._samples_down and self._samples_down[0][0] < cutoff:
                self._samples_down.popleft()
            while self._samples_ydkj_down and self._samples_ydkj_down[0][0] < cutoff:
                self._samples_ydkj_down.popleft()
            up_b = sum(b for _, b in self._samples_up)
            down_b = sum(b for _, b in self._samples_down)
            ydkj_b = sum(b for _, b in self._samples_ydkj_down)
        cu = up_b / SPEED_WINDOW
        cd = down_b / SPEED_WINDOW
        yd = ydkj_b / SPEED_WINDOW
        return {
            "cloud_up": cu,
            "cloud_down": cd,
            "ydkj_down": yd,
            "total_up": cu,
            "total_down": cd + yd,
        }

    def sample_traffic_tick(self) -> dict:
        """每秒采样一次并写入 60s 滚动波形历史，返回完整实时流量实况快照。"""
        sp = self.channel_speeds()
        with self._lock:
            self._history.append((sp["cloud_up"], sp["cloud_down"], sp["ydkj_down"]))
            hist = list(self._history)
        return {
            "speeds": sp,
            "stats": self.stats.snapshot(),
            "history": hist,
        }

    def global_speeds(self) -> tuple[float, float]:
        sp = self.channel_speeds()
        return sp["cloud_up"], sp["cloud_down"]

    def snapshot(self, scope: Optional[str] = None) -> list[dict]:
        now = time.time()
        rows = []
        with self._lock:
            for t in self._tasks.values():
                if scope and t["scope"] != scope:
                    continue
                speed = 0.0
                if t["state"] == "active":
                    samples = list(t["samples"])
                    if len(samples) >= 2:
                        t_end, b_end = samples[-1]
                        base_ts, base_b = samples[0]
                        for ts, val in reversed(samples[:-1]):
                            if t_end - ts >= 1.5:
                                base_ts, base_b = ts, val
                                break
                        dt = max(0.2, now - base_ts)
                        if now - t_end <= 6.0:
                            speed = max(0.0, (b_end - base_b) / dt)
                total = t["total"]
                done = min(t["done"], total) if total > 0 else t["done"]
                pct = (done * 100.0 / total) if total > 0 else (100.0 if t["state"] == "done" else 0.0)
                eta = ((total - done) / speed) if (speed > 0 and total > done) else 0.0
                rows.append(
                    {
                        "id": t["id"],
                        "direction": t["direction"],
                        "name": t["name"],
                        "cloud_path": t["cloud_path"],
                        "local_path": t["local_path"],
                        "account": t["account"],
                        "scope": t["scope"],
                        "total": total,
                        "done": done,
                        "percent": round(pct, 1),
                        "speed": speed,
                        "eta": eta,
                        "state": t["state"],
                        "note": t["note"],
                        "error": t["error"],
                        "journal_key": t.get("journal_key") or "",
                        "created": t["created"],
                        "updated": t.get("updated") or t["created"],
                    }
                )
        def _sort_key(r: dict):
            st = r["state"]
            if st == "active":
                return (0, r["id"])
            if st == "failed":
                return (1, -r["id"])
            if st in ("queued", "paused"):
                return (2, r["id"])
            return (3, -r["id"])

        rows.sort(key=_sort_key)
        return rows


class DirectTransferEngine:
    """移动云盘直传上传/下载引擎（无需挂载盘，全链路崩溃断点续传）。"""

    # 兼容旧测试与原有调用：支持 cam__ / 可读失败文件名 / bk_* 三种缓存命名
    _ORPHAN_RE = _ORPHAN_RE

    def __init__(
        self,
        data_dir: str,
        board: TransferBoard,
        client_getter: Callable[[Optional[str]], Optional[Yun139Client]],
        max_workers: int = 2,
        log_cb: Optional[Callable[[str], None]] = None,
        on_backup_recovered_done: Optional[Callable[[dict, dict], None]] = None,
        on_backup_upload_failed: Optional[Callable[[dict, str, str], None]] = None,
    ):
        self.data_dir = data_dir
        self.board = board
        self.client_getter = client_getter
        self.log_cb = log_cb or (lambda msg: log.info("%s", msg))
        self.on_backup_recovered_done = on_backup_recovered_done
        self.on_backup_upload_failed = on_backup_upload_failed
        self.on_cloud_auth_lost: Optional[Callable[[str], None]] = None

        self.staging_dir = os.path.join(data_dir, "pending_uploads")
        self.failed_dir = os.path.join(data_dir, "failed_uploads")
        os.makedirs(self.staging_dir, exist_ok=True)
        os.makedirs(self.failed_dir, exist_ok=True)
        self.journal = DirectUploadJournal(os.path.join(data_dir, "direct_upload_journal.json"))
        self.dl_journal = DirectDownloadJournal(os.path.join(data_dir, "direct_download_journal.json"))

        self._resolvers_lock = threading.RLock()
        self._resolvers: dict[str, CloudPathResolver] = {}

        self._q: queue.Queue = queue.Queue()
        self._paused_jobs: dict[int, dict] = {}
        self._failed_jobs: dict[int, dict] = {}
        self._scheduled_backup_jobs: deque[dict] = deque()
        self._retry_backup_jobs: list[tuple[float, dict]] = []  # (next_retry_ts, job)
        self._deferred_deletes: set[str] = set()  # 偶发文件锁占用时延后自动补删，防缓存堆积
        self._jobs_lock = threading.RLock()
        self._active_jkeys: set[str] = set()
        self._running_jkeys: set[str] = set()
        self._purged_tids: set[int] = set()
        self._rate_limiter = _UploadRateLimiter(0.0)
        self.upload_limit_mbs = 0.0
        self.backup_upload_gate: Optional[Callable[[], tuple[bool, str]]] = None
        self.is_backup_done: Optional[Callable[[str], bool]] = None
        self._force_backup_upload = False
        self._stop = False
        self._workers: list[threading.Thread] = []
        self._workers_lock = threading.RLock()
        self._workers_cv = threading.Condition()
        self._active_jobs = 0
        self.max_workers = max(1, min(4, int(max_workers)))
        self._max_workers = self.max_workers
        self._start_workers(self.max_workers)

    def set_max_workers(self, n: int):
        """运行时动态调整上传/下载工作并发上限（1-4）；通过并发闸门安全增减，不丢失账本与任务。"""
        try:
            val = int(n)
        except (TypeError, ValueError):
            val = 1
        val = max(1, min(4, val))
        with self._workers_lock:
            self.max_workers = val
            self._max_workers = val
        self._start_workers(val)
        with self._workers_cv:
            self._workers_cv.notify_all()
        return self.max_workers

    def set_upload_limit_mbs(self, mb_per_sec: float):
        """动态设置全局上传限速（MB/s），<=0 表示不限速；所有上传线程共享同一令牌桶。"""
        try:
            val = max(0.0, float(mb_per_sec or 0.0))
        except (TypeError, ValueError):
            val = 0.0
        self.upload_limit_mbs = val
        self._rate_limiter.set_limit_mbs(val)

    def _start_workers(self, count: Optional[int] = None):
        target = self.max_workers if count is None else max(1, min(4, int(count)))
        with self._workers_lock:
            self._workers = [th for th in self._workers if th.is_alive()]
            while len(self._workers) < target and not self._stop:
                idx = len(self._workers)
                th = threading.Thread(
                    target=self._worker_loop,
                    args=(idx,),
                    daemon=True,
                    name=f"direct-xfer-{idx}",
                )
                th.start()
                self._workers.append(th)

    def stop(self):
        self._stop = True
        with self._workers_cv:
            self._workers_cv.notify_all()
        try:
            self.journal.flush()
            self.board.stats.flush()
        except Exception:
            pass
        with self._workers_lock:
            workers = list(self._workers)
            self._workers = []
        for _ in workers:
            try:
                self._q.put_nowait(None)
            except Exception:
                pass
        for th in workers:
            try:
                th.join(timeout=2.0)
            except Exception:
                pass

    def get_resolver(self, client: Yun139Client) -> CloudPathResolver:
        acc = getattr(client, "account", "") or str(id(client))
        with self._resolvers_lock:
            res = self._resolvers.get(acc)
            if res is None or res.client is not client:
                res = CloudPathResolver(client)
                self._resolvers[acc] = res
            return res

    def _get_client(self, account: Optional[str] = None) -> Yun139Client:
        client = self.client_getter(account)
        if client is None and account:
            client = self.client_getter(None)
        if client is None:
            raise Yun139Error("NO_ACCOUNT", "尚未登录移动云盘账号，请先在「账号与日志」登录")
        return client

    def _check_tid(self, tid: Optional[int], external_check: Optional[Callable[[], None]] = None):
        if external_check:
            external_check()
        if tid is not None:
            if self.board.is_cancelled(tid):
                raise TransferCancelled("任务已取消")
            if self.board.is_paused(tid):
                raise TransferPaused("任务已暂停")

    def cache_summary(self) -> dict:
        """返回当前本地待上传缓存的文件数与总字节数（pending_uploads + failed_uploads）。"""
        info = self.journal.cache_summary()
        staged_files = 0
        staged_bytes = 0
        failed_files = 0
        failed_bytes = 0
        for directory, is_failed in ((self.staging_dir, False), (self.failed_dir, True)):
            try:
                for fn in os.listdir(directory):
                    fp = os.path.join(directory, fn)
                    if os.path.isfile(fp):
                        sz = os.path.getsize(fp)
                        if is_failed:
                            failed_files += 1
                            failed_bytes += sz
                        else:
                            staged_files += 1
                            staged_bytes += sz
            except OSError:
                pass
        info["staged_files"] = staged_files + failed_files
        info["staged_bytes"] = staged_bytes + failed_bytes
        info["pending_files"] = staged_files
        info["pending_bytes"] = staged_bytes
        info["failed_files"] = failed_files
        info["failed_bytes"] = failed_bytes
        return info

    def _build_failed_filename(self, backup_meta: dict, old_path: str) -> str:
        """生成直观可读且 Windows 安全的失败待补文件名。"""
        meta = dict(backup_meta or {})
        if not meta:
            pm = _parse_orphan_name(os.path.basename(str(old_path or "")), time.time())
            if pm:
                meta = {
                    "mac": pm.get("mac"),
                    "start": int(pm.get("a") or 0),
                    "end": int(pm.get("b") or 0),
                    "name": pm.get("dev"),
                    "day": pm.get("day"),
                }
        try:
            a = int(meta.get("start") or 0)
            b = int(meta.get("end") or 0)
        except (TypeError, ValueError):
            a = b = 0
        if a > 0:
            day = str(meta.get("day") or "") or time.strftime("%Y-%m-%d", time.localtime(a))
            span = time.strftime("%H%M", time.localtime(a)) + "-" + time.strftime(
                "%H%M", time.localtime(b if b > 0 else a + 1800)
            )
        else:
            day = str(meta.get("day") or "") or time.strftime("%Y-%m-%d", time.localtime())
            span = time.strftime("%H%M", time.localtime()) + "-" + time.strftime(
                "%H%M", time.localtime(time.time() + 1800)
            )
        name = _safe_file_component(meta.get("name") or meta.get("device") or "摄像头", "camera")
        mac = _safe_file_component(meta.get("mac") or "dev", "dev")
        raw = f"{day}_{name}_{span}__{mac}_{max(0, a)}_{max(0, b)}.mp4"
        try:
            safe = _safe_download_name(raw)
        except ValueError:
            safe = f"{day}_{name}_{span}__{mac}.mp4"
        if not safe.lower().endswith(".mp4"):
            safe += ".mp4"
        if len(safe) > 180:
            stem, ext = os.path.splitext(safe)
            safe = stem[:176] + ext
        return safe

    def _move_backup_to_failed(self, old_path: str, backup_meta: dict) -> str:
        """将失败监控 MP4 从 pending_uploads 原子移动到 failed_uploads（跨卷回退 shutil.move）。"""
        old_abs = os.path.abspath(str(old_path or ""))
        if not old_abs or not os.path.isfile(old_abs):
            return old_abs

        def _inside(path: str, parent: str) -> bool:
            try:
                return os.path.commonpath([os.path.abspath(path), os.path.abspath(parent)]) == os.path.abspath(parent)
            except ValueError:
                return False

        if _inside(old_abs, self.failed_dir):
            return old_abs
        try:
            os.makedirs(self.failed_dir, exist_ok=True)
        except OSError:
            return old_abs
        base = self._build_failed_filename(backup_meta, old_abs)
        dst = os.path.join(self.failed_dir, base)
        if os.path.abspath(dst) != old_abs and os.path.exists(dst):
            stem, ext = os.path.splitext(base)
            i = 2
            while os.path.exists(os.path.join(self.failed_dir, f"{stem}_{i}{ext}")):
                i += 1
            dst = os.path.join(self.failed_dir, f"{stem}_{i}{ext}")
        try:
            try:
                os.replace(old_abs, dst)
            except OSError:
                shutil.move(old_abs, dst)
            return os.path.abspath(dst)
        except Exception as exc:
            log.warning("移动失败缓存到 failed_uploads 失败，保留原路径: %s", exc)
            return old_abs

    def pending_cache_bytes(self) -> int:
        """统计 pending_uploads 与 failed_uploads 两目录的文件总字节数。"""
        total = 0
        for directory in (self.staging_dir, self.failed_dir):
            try:
                for fn in os.listdir(directory):
                    fp = os.path.join(directory, fn)
                    if os.path.isfile(fp):
                        try:
                            total += os.path.getsize(fp)
                        except OSError:
                            pass
            except OSError:
                pass
        return total

    def get_failed_folder_stats(self) -> dict:
        files = 0
        total = 0
        try:
            for fn in os.listdir(self.failed_dir):
                fp = os.path.join(self.failed_dir, fn)
                if os.path.isfile(fp):
                    try:
                        total += os.path.getsize(fp)
                        files += 1
                    except OSError:
                        pass
        except OSError:
            pass
        return {"path": self.failed_dir, "file_count": files, "total_bytes": total}

    def retry_all_failed_backups(self, mac: str = "") -> int:
        """把所有失败/等待退避的备份上传任务立即重新投递上传；可按 MAC 过滤。"""
        target_mac = str(mac or "").strip()
        candidates: dict[int, dict] = {}
        try:
            journal_map = {t.get("key"): t for t in self.journal.pending_tasks()}
        except Exception:
            journal_map = {}
        try:
            board_rows = self.board.snapshot(scope="backup")
        except Exception:
            board_rows = []
        with self._jobs_lock:
            for tid, job in list(self._failed_jobs.items()):
                if job.get("kind") == "upload" and job.get("scope") == "backup":
                    candidates[tid] = job
            for _ts, job in list(self._retry_backup_jobs):
                if job.get("kind") == "upload" and job.get("scope") == "backup":
                    candidates.setdefault(job.get("tid"), job)
            # 兜底：内存失败队列丢失（例如刚重启/UI 跨线程场景）时从 board + journal 重建任务
            for row in board_rows:
                tid = row.get("id")
                if tid in candidates or row.get("state") != "failed":
                    continue
                jt = journal_map.get(row.get("journal_key") or "")
                if not jt:
                    continue
                lp = row.get("local_path") or jt.get("local_path") or ""
                if not lp or not os.path.isfile(lp):
                    continue
                candidates[tid] = {
                    "kind": "upload",
                    "tid": tid,
                    "jkey": row.get("journal_key") or jt.get("key") or "",
                    "local_path": lp,
                    "cloud_dir_path": jt.get("cloud_dir") or "/",
                    "cloud_name": jt.get("cloud_name") or os.path.basename(lp),
                    "parent_id": jt.get("parent_id") or None,
                    "account": jt.get("account") or None,
                    "overwrite_mode": jt.get("overwrite_mode") or "skip_if_larger",
                    "scope": "backup",
                    "delete_local_on_success": bool(jt.get("delete_local_on_success", True)),
                    "backup_meta": dict(jt.get("backup_meta") or {}),
                }
            if not candidates:
                return 0
            triggered = []
            for tid, job in candidates.items():
                bm = job.get("backup_meta") or {}
                jmac = str(bm.get("mac") or "")
                task = self.board.get_task(tid) or {}
                tmac = str((task.get("name") or ""))
                if target_mac and jmac != target_mac and target_mac not in tmac and target_mac not in str(job.get("local_path") or ""):
                    continue
                if task and task.get("state") != "failed":
                    continue
                if self._is_job_queued_or_running(tid, job.get("jkey") or ""):
                    continue
                local_path = job.get("local_path") or ""
                if not local_path or not os.path.isfile(local_path):
                    continue
                self._failed_jobs.pop(tid, None)
                self._retry_backup_jobs = [
                    (ts_r, rj) for ts_r, rj in self._retry_backup_jobs if rj.get("tid") != tid
                ]
                self.board.request_resume(tid)
                self.board.set_state(tid, "queued", note="手动一键重传失败缓存")
                job["retry_n"] = 0
                if job.get("jkey"):
                    self._active_jkeys.add(job["jkey"])
                self._q.put(job)
                triggered.append(tid)
            return len(triggered)

    # ---------------- 崩溃重启自动恢复 ----------------

    def recover_pending_tasks(self, default_cloud_root: str = "/摄像头回放") -> dict:
        """软件启动时调用：自动恢复 pending_uploads 与 failed_uploads 中的未完成上传及下载任务。"""
        # 1) 认领 pending_uploads / failed_uploads 中因极端断电未写入账本的孤儿监控视频
        known_locals = {os.path.abspath(t.get("local_path") or "") for t in self.journal.pending_tasks()}
        adopted = 0
        try:
            now_ts = time.time()
            for scan_dir, in_failed_dir in ((self.staging_dir, False), (self.failed_dir, True)):
                try:
                    names = sorted(os.listdir(scan_dir))
                except OSError:
                    continue
                for fn in names:
                    fp = os.path.abspath(os.path.join(scan_dir, fn))
                    if not os.path.isfile(fp) or fp in known_locals:
                        continue
                    try:
                        sz = os.path.getsize(fp)
                        mtime = os.path.getmtime(fp)
                    except OSError:
                        continue
                    parsed = _parse_orphan_name(fn, mtime)
                    if not parsed:
                        # 超过 1 小时且不在账本中的非合法残留临时文件，直接清理防缓存堆积
                        if not in_failed_dir:
                            try:
                                if now_ts - mtime > 3600:
                                    self._safe_remove(fp)
                            except OSError:
                                pass
                        continue
                    if sz <= 0:
                        continue
                    if sz < 32 * 1024 and not in_failed_dir:
                        # pending_uploads 中小于 32KB 的损坏残片直接丢弃，防止永久卡死缓存；
                        # failed_uploads 是已明确标记失败待补目录，不因体积直接丢弃，全部认领待核对。
                        self._safe_remove(fp)
                        continue
                    job_key = f"{parsed.get('mac')}|{parsed.get('a')}|{parsed.get('b')}"
                    if self.is_backup_done and self.is_backup_done(job_key):
                        # 已落云记账（仅因上次删文件瞬间锁冲突残留），直接删除不重复上传
                        self._safe_remove(fp)
                        continue
                    dev = parsed.get("dev") or "摄像头"
                    day = parsed.get("day") or time.strftime("%Y-%m-%d", time.localtime(mtime))
                    cname = f"{parsed.get('span_name')}.mp4"
                    cdir = f"{_norm_cloud_path(default_cloud_root)}/{dev}/{day}"
                    cpath = f"{cdir}/{cname}"
                    jkey = self.journal.make_key("", cpath, fp)
                    self.journal.register_intent(
                        key=jkey,
                        account="",
                        local_path=fp,
                        cloud_dir=cdir,
                        cloud_name=cname,
                        size=sz,
                        scope="backup",
                        overwrite_mode="skip_if_larger",
                        delete_local_on_success=True,
                        backup_meta={
                            "job_key": job_key,
                            "mac": parsed.get("mac"),
                            "start": int(parsed.get("a") or 0),
                            "end": int(parsed.get("b") or 0),
                            "name": dev,
                            "dur": max(0, int(parsed.get("b") or 0) - int(parsed.get("a") or 0)),
                            "partial": False,
                            "recovered": True,
                        },
                    )
                    adopted += 1
        except OSError:
            pass

        # 2) 自动重新入队所有未完成的上传任务
        up_count = 0
        for t in self.journal.pending_tasks():
            jkey = t["key"]
            with self._jobs_lock:
                if jkey in self._active_jkeys:
                    continue
                self._active_jkeys.add(jkey)
            done_parts = len(t.get("parts_done") or [])
            note = f"崩溃恢复续传（已传 {done_parts} 片）" if done_parts else "崩溃恢复自动续传"
            scope = t.get("scope") or "normal"
            bm = dict(t.get("backup_meta") or {})
            if scope == "backup" or bm:
                bm["recovered"] = True
                bm.setdefault("local_path", t["local_path"])
                bm.setdefault("source", "recovered")
                self.journal.update_backup_meta(jkey, bm)
            else:
                bm = None
            tid = self.board.begin(
                direction="上传",
                name=t.get("cloud_name") or os.path.basename(t["local_path"]),
                total=int(t.get("size") or 0),
                cloud_path=t.get("cloud_path") or "",
                local_path=t["local_path"],
                scope=scope,
                state="queued",
                account=t.get("account") or "",
                journal_key=jkey,
                note=note,
            )
            self._q.put(
                {
                    "kind": "upload",
                    "tid": tid,
                    "jkey": jkey,
                    "local_path": t["local_path"],
                    "cloud_dir_path": t.get("cloud_dir") or "/",
                    "cloud_name": t.get("cloud_name") or os.path.basename(t["local_path"]),
                    "parent_id": t.get("parent_id") or None,
                    "account": t.get("account") or None,
                    "overwrite_mode": t.get("overwrite_mode") or "auto_rename",
                    "scope": scope,
                    "delete_local_on_success": bool(t.get("delete_local_on_success")),
                    "backup_meta": bm,
                    "recovered": True,
                }
            )
            up_count += 1

        # 3) 自动重新入队未完成的下载任务（Range 续传）
        dl_count = 0
        for d in self.dl_journal.pending_tasks():
            tid = self.board.begin(
                direction="下载",
                name=d["name"],
                total=int(d.get("size") or 0),
                cloud_path=d.get("cloud_path") or "",
                local_path=os.path.join(d["local_dir"], d["name"]),
                scope="normal",
                state="queued",
                account=d.get("account") or "",
                journal_key=d["key"],
                note="断点恢复下载",
            )
            self._q.put(
                {
                    "kind": "download",
                    "tid": tid,
                    "dl_key": d["key"],
                    "file_id": d["file_id"],
                    "name": d["name"],
                    "size": int(d.get("size") or 0),
                    "local_dir": d["local_dir"],
                    "cloud_path": d.get("cloud_path") or "",
                    "account": d.get("account") or None,
                    "scope": "normal",
                }
            )
            dl_count += 1

        if up_count or dl_count or adopted:
            self.log_cb(
                f"[续传恢复] 已自动恢复 {up_count} 个未完成上传（含认领本地缓存 {adopted} 个）与 {dl_count} 个断点下载"
            )
        return {"uploads": up_count, "downloads": dl_count, "adopted": adopted}

    # ---------------- 核心同步直传上传（监控备份 & 手动队列共用） ----------------

    def upload_file_sync(
        self,
        local_path: str,
        cloud_dir_path: str,
        cloud_name: Optional[str] = None,
        account: Optional[str] = None,
        parent_id: Optional[str] = None,
        scope: str = "normal",
        overwrite_mode: str = "auto_rename",
        delete_local_on_success: bool = False,
        backup_meta: Optional[dict] = None,
        journal_key: Optional[str] = None,
        tid: Optional[int] = None,
        on_progress: Optional[Callable[[int, int], None]] = None,
        check_interrupt: Optional[Callable[[], None]] = None,
        bypass_limiter: bool = False,
    ) -> dict:
        if not local_path or not os.path.isfile(local_path):
            raise Yun139Error("UPLOAD", f"本地文件不存在: {local_path}")
        size = os.path.getsize(local_path)
        name = cloud_name or os.path.basename(local_path)
        norm_dir = _norm_cloud_path(cloud_dir_path or "/")
        cloud_path = f"/{name}" if norm_dir == "/" else f"{norm_dir}/{name}"
        put_timing: dict = {"start": 0.0, "end": 0.0}

        client = self._get_client(account)
        resolver = self.get_resolver(client)
        jkey = journal_key or self.journal.make_key(client.account, cloud_path, local_path)

        # 上传前先落盘意图（即便哈希或创建任务阶段崩溃也能自动恢复）
        intent = self.journal.register_intent(
            key=jkey,
            account=client.account,
            local_path=local_path,
            cloud_dir=norm_dir,
            cloud_name=name,
            size=size,
            parent_id=parent_id or "",
            scope=scope,
            overwrite_mode=overwrite_mode,
            delete_local_on_success=delete_local_on_success,
            backup_meta=backup_meta,
        )

        if tid is None:
            tid = self.board.begin(
                direction="上传",
                name=name,
                total=size,
                cloud_path=cloud_path,
                local_path=local_path,
                scope=scope,
                state="active",
                account=client.account,
                journal_key=jkey,
            )
        else:
            self.board.set_total(tid, size)
            self.board.set_state(tid, "active")

        try:
            self._check_tid(tid, check_interrupt)
            target_parent_id = parent_id or resolver.resolve_folder(norm_dir, create=True)
            if not target_parent_id:
                raise Yun139Error("UPLOAD", f"无法解析或创建云端目录: {norm_dir}")

            # 1) 同名检查（监控备份防截断覆盖）
            if overwrite_mode in ("skip_if_larger", "overwrite"):
                items = resolver.list_dir(target_parent_id, force=True)
                existing_conflict = next(
                    (it for it in items if it.get("type") != "folder" and it.get("name") == name),
                    None,
                )
                if existing_conflict and overwrite_mode == "skip_if_larger":
                    old_sz = int(existing_conflict.get("size") or 0)
                    if old_sz >= size:
                        self.log_cb(
                            f"[直传] 云端已存在同尺寸或更大文件，跳过覆盖: {cloud_path} ({old_sz} >= {size})"
                        )
                        skip_res = {
                            "file_id": existing_conflict.get("fileId") or "",
                            "size": old_sz,
                            "rapid": True,
                            "skipped": True,
                            "cloud_path": cloud_path,
                            "name": name,
                            "put_elapsed": 0.0,
                            "put_started": 0.0,
                            "put_finished": 0.0,
                        }
                        if backup_meta and self.on_backup_recovered_done:
                            try:
                                self.on_backup_recovered_done(backup_meta, skip_res)
                            except Exception as cb_exc:
                                log.warning("回写监控归档账本失败，保留本地缓存与续传账本待补账: %s", cb_exc)
                                raise
                        self.journal.finish(jkey)
                        if delete_local_on_success:
                            self._safe_remove(local_path)
                        self.board.finish(tid, True, note="云端已存在")
                        return skip_res

            # 2) 计算或复用缓存 SHA256
            sha256_upper = intent.get("sha256") or ""
            if not sha256_upper:
                self.board.set_state(tid, "active", note="校验SHA256")
                hashes = _compute_file_hashes(local_path, lambda: self._check_tid(tid, check_interrupt))
                sha256_upper = hashes["sha256"]
                self.journal.update_hash(jkey, sha256_upper)
            else:
                hashes = {"sha256": sha256_upper}
            self._check_tid(tid, check_interrupt)

            part_size = (
                client.part_size_for(size)
                if hasattr(client, "part_size_for")
                else (UPLOAD_PART_SIZE_HUGE if size > 30 * 1024 ** 3 else UPLOAD_PART_SIZE)
            )
            part_count = max(1, (size + part_size - 1) // part_size)
            part_infos = [
                {
                    "partNumber": i + 1,
                    "partSize": min(size - i * part_size, part_size),
                    "parallelHashCtx": {"partOffset": i * part_size},
                }
                for i in range(part_count)
            ]

            # 3) 优先断点续传（沿用崩溃前的 file_id / upload_id 与 parts_done）
            resumed = self.journal.get_resumable(jkey, size, sha256_upper)
            file_id = ""
            rapid = False
            if resumed and (not resumed.get("parent_id") or resumed.get("parent_id") == target_parent_id):
                try:
                    file_id = resumed["file_id"]
                    upload_id = resumed["upload_id"]
                    if resumed.get("part_size") and resumed["part_size"] != part_size:
                        part_size = int(resumed["part_size"])
                        part_count = max(1, (size + part_size - 1) // part_size)
                        part_infos = [
                            {
                                "partNumber": i + 1,
                                "partSize": min(size - i * part_size, part_size),
                                "parallelHashCtx": {"partOffset": i * part_size},
                            }
                            for i in range(part_count)
                        ]
                    done_set = set(resumed.get("parts_done") or [])
                    todo = [pi for pi in part_infos if pi["partNumber"] not in done_set]
                    done_bytes = sum(
                        pi["partSize"] for pi in part_infos if pi["partNumber"] in done_set
                    )
                    self.board.set_done(tid, done_bytes, delta_bytes=0)
                    self.board.set_state(
                        tid,
                        "active",
                        note=f"断点续传 {len(done_set)}/{len(part_infos)}",
                    )
                    self._put_parts(
                        client,
                        file_id,
                        upload_id,
                        todo,
                        local_path,
                        size,
                        {},
                        tid=tid,
                        jkey=jkey,
                        base_done=done_bytes,
                        on_progress=on_progress,
                        check_interrupt=check_interrupt,
                        bypass_limiter=bypass_limiter,
                        put_timing=put_timing,
                    )
                    self._check_tid(tid, check_interrupt)
                    try:
                        client.complete_upload(file_id, upload_id, hashes)
                    except TokenExpiredError:
                        raise
                    except Exception as complete_exc:
                        if self._cloud_file_verified(client, target_parent_id, file_id, size):
                            log.warning(
                                "续传 complete_upload 异常但云端已存在完整 fileId+size，按成功处理: %s",
                                complete_exc,
                            )
                        else:
                            raise
                except TokenExpiredError:
                    raise
                except (TransferPaused, TransferCancelled):
                    raise
                except Exception as exc:
                    log.warning("断点续传失效，自动转为重新创建上传 %s: %s", cloud_path, exc)
                    file_id = ""

            # 4) 全新上传（支持 SHA256 秒传）
            if not file_id:
                self.board.set_state(tid, "active", note="创建直传任务")
                data, exist = client.create_upload_task(
                    target_parent_id, name, size, hashes, part_infos
                )
                file_id = data.get("fileId") or ""
                upload_id = data.get("uploadId") or ""

                if exist or not upload_id:
                    self._check_tid(tid, check_interrupt)
                    if not exist and file_id:
                        verified = False
                        try:
                            for it in client.list_dir(target_parent_id):
                                if it.get("fileId") == file_id and int(it.get("size") or 0) == size:
                                    verified = True
                                    break
                        except Exception as exc:
                            log.warning("秒传核验异常 %s: %s", cloud_path, exc)
                        if not verified:
                            raise Yun139Error("UPLOAD", "云端秒传响应异常（未核实到完整文件）")
                    rapid = True
                    self.board.set_done(tid, size, delta_bytes=0)
                    if on_progress:
                        on_progress(size, size)
                else:
                    self.journal.mark_started(
                        key=jkey,
                        account=client.account,
                        parent_id=target_parent_id,
                        sha256=sha256_upper,
                        file_id=file_id,
                        upload_id=upload_id,
                        part_size=part_size,
                    )
                    preset = {
                        u["partNumber"]: u
                        for u in (data.get("partInfos") or [])
                        if u.get("partNumber") is not None and u.get("uploadUrl")
                    }
                    self.board.set_state(tid, "active", note="分片直传中")
                    self._put_parts(
                        client,
                        file_id,
                        upload_id,
                        part_infos,
                        local_path,
                        size,
                        preset,
                        tid=tid,
                        jkey=jkey,
                        base_done=0,
                        on_progress=on_progress,
                        check_interrupt=check_interrupt,
                        bypass_limiter=bypass_limiter,
                        put_timing=put_timing,
                    )
                    self._check_tid(tid, check_interrupt)
                    client.complete_upload(file_id, upload_id, hashes)

            # 5) 覆盖模式下落名 + 先回写监控归档账本再清本地暂存缓存（严格先记账后删缓存，杜绝临界崩溃丢账）
            actual_name = name
            if overwrite_mode in ("skip_if_larger", "overwrite") and file_id:
                settled = self._settle_cloud_name(client, file_id, target_parent_id, name)
                if settled:
                    actual_name = settled
            actual_cloud_path = (
                f"/{actual_name}" if norm_dir == "/" else f"{norm_dir}/{actual_name}"
            )

            put_started = float(put_timing.get("start") or 0.0)
            put_finished = float(put_timing.get("end") or 0.0)
            put_elapsed = (
                max(0.0, put_finished - put_started)
                if put_started > 0.0 and put_finished >= put_started
                else 0.0
            )
            result = {
                "file_id": file_id,
                "size": size,
                "rapid": rapid,
                "skipped": False,
                "cloud_path": actual_cloud_path,
                "name": actual_name,
                "put_elapsed": put_elapsed,
                "put_started": put_started,
                "put_finished": put_finished,
            }
            if backup_meta and self.on_backup_recovered_done:
                try:
                    self.on_backup_recovered_done(backup_meta, result)
                except Exception as cb_exc:
                    log.warning("回写监控归档账本失败，保留本地缓存与续传账本待补账: %s", cb_exc)
                    raise

            self.journal.finish(jkey)
            if delete_local_on_success:
                self._safe_remove(local_path)
            resolver.invalidate(parent_id=target_parent_id)
            self.board.finish(tid, True, note="秒传完成" if rapid else "直传完成")
            return result
        except TransferPaused:
            # 暂停：严格保留账本与本地暂存缓存
            self.journal.flush()
            self.board.set_state(tid, "paused", note="已暂停（已缓存断点）")
            raise
        except TransferCancelled:
            if scope == "backup":
                # 监控备份防丢铁律：未确认落云前绝不删除 pending_uploads 本地缓存，且转为暂停保留断点
                self.journal.flush()
                self.board.set_state(tid, "paused", note="监控备份缓存受防丢保护，已转为暂停并保留断点")
                raise TransferPaused("已转为暂停并保留本地缓存")
            self.journal.finish(jkey)
            if delete_local_on_success:
                self._safe_remove(local_path)
            self.board.finish(tid, False, "已取消")
            raise
        except Exception as exc:
            # 失败：保留账本与本地暂存缓存，重开或重试可无缝断点续传！
            self.journal.flush()
            self.board.finish(tid, False, str(exc))
            raise

    def _safe_remove(self, path: str):
        if not path:
            return
        try:
            if os.path.isfile(path):
                os.remove(path)
            with self._jobs_lock:
                self._deferred_deletes.discard(path)
        except OSError:
            # Windows 杀毒软件短暂占用句柄时记入延迟清理队列，后台自动补删防缓存堆积
            if os.path.isfile(path):
                with self._jobs_lock:
                    self._deferred_deletes.add(path)

    def _flush_deferred_deletes(self):
        with self._jobs_lock:
            if not self._deferred_deletes:
                return
            paths = list(self._deferred_deletes)
        for p in paths:
            try:
                if os.path.isfile(p):
                    os.remove(p)
                with self._jobs_lock:
                    self._deferred_deletes.discard(p)
            except OSError:
                pass

    def _put_parts(
        self,
        client: Yun139Client,
        file_id: str,
        upload_id: str,
        part_infos: list[dict],
        local_path: str,
        total_size: int,
        preset_urls: dict,
        tid: Optional[int],
        jkey: str,
        base_done: int = 0,
        on_progress: Optional[Callable[[int, int], None]] = None,
        check_interrupt: Optional[Callable[[], None]] = None,
        bypass_limiter: bool = False,
        put_timing: Optional[dict] = None,
    ):
        url_map = dict(preset_urls)
        for batch_start in range(0, len(part_infos), 100):
            batch = part_infos[batch_start : batch_start + 100]
            missing = [pi for pi in batch if pi["partNumber"] not in url_map]
            if missing:
                for u in client.get_upload_urls(file_id, upload_id, missing):
                    url_map[u["partNumber"]] = u

        if put_timing is None:
            put_timing = {}
        limiter = None if bypass_limiter else self._rate_limiter
        if part_infos and not put_timing.get("start"):
            put_timing["start"] = time.perf_counter()
        completed_so_far = base_done
        for pi in part_infos:
            self._check_tid(tid, check_interrupt)
            pnum = pi["partNumber"]
            off = pi["parallelHashCtx"]["partOffset"]
            plen = pi["partSize"]
            entry = url_map.get(pnum)
            if entry is None:
                raise Yun139Error("UPLOAD", f"分片 {pnum} 无直传链接")
            url = entry.get("uploadUrl") if isinstance(entry, dict) else entry
            extra_headers = entry.get("headers") if isinstance(entry, dict) else None

            sent_in_part = [0]

            def _on_bytes(n: int, _base=completed_so_far, _sent=sent_in_part):
                self._check_tid(tid, check_interrupt)
                _sent[0] += n
                cur = min(total_size, _base + _sent[0])
                if tid is not None:
                    self.board.set_done(tid, cur, delta_bytes=n)
                if on_progress:
                    on_progress(cur, total_size)

            def _interrupt_check():
                self._check_tid(tid, check_interrupt)

            try:
                self._put_part_retry(
                    url, local_path, off, plen, extra_headers, _on_bytes,
                    check_interrupt=_interrupt_check, limiter=limiter
                )
            except (TransferPaused, TransferCancelled):
                raise
            except Exception as exc:
                log.warning("分片 %s PUT 失败，刷新直链重试: %s", pnum, exc)
                refreshed = client.get_upload_urls(file_id, upload_id, [pi])
                for u in refreshed:
                    url_map[u["partNumber"]] = u
                entry = url_map.get(pnum)
                url = entry.get("uploadUrl") if isinstance(entry, dict) else entry
                extra_headers = entry.get("headers") if isinstance(entry, dict) else None
                sent_in_part[0] = 0
                self._put_part_retry(
                    url, local_path, off, plen, extra_headers, _on_bytes,
                    check_interrupt=_interrupt_check, limiter=limiter
                )

            completed_so_far = min(total_size, completed_so_far + plen)
            self.journal.mark_part_done(jkey, pnum)
        if put_timing.get("start"):
            put_timing["end"] = time.perf_counter()

    def _put_part_retry(
        self,
        url: str,
        local_path: str,
        offset: int,
        length: int,
        extra_headers: Optional[dict],
        on_bytes: Optional[Callable[[int], None]],
        attempts: int = 3,
        check_interrupt: Optional[Callable[[], None]] = None,
        limiter: Optional[_UploadRateLimiter] = None,
    ):
        last = None
        for k in range(attempts):
            if k:
                time.sleep(min(8, 2 ** k))
            sess = None
            resp = None
            try:
                sess = requests.Session()
                sess.trust_env = False
                headers = {"Content-Length": str(length)}
                if extra_headers:
                    headers.update(extra_headers)
                with open(local_path, "rb") as f:
                    f.seek(offset)
                    resp = sess.put(
                        url,
                        data=_FileSlice(
                            f,
                            length,
                            on_bytes,
                            limiter=limiter,
                            check_interrupt=check_interrupt,
                        ),
                        timeout=600,
                        headers=headers,
                    )
                if resp.status_code in (200, 201, 204):
                    return resp.headers.get("ETag") or resp.headers.get("Etag")
                last = Yun139Error("PUT", f"分片上传失败 HTTP {resp.status_code}", resp.status_code)
            except (TransferPaused, TransferCancelled):
                raise
            except Exception as exc:
                last = exc
            finally:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass
                if sess is not None:
                    try:
                        sess.close()
                    except Exception:
                        pass
        raise last if last else Yun139Error("PUT", "分片上传失败")

    def _connect_cloud_file(self, client: Yun139Client, parent_fid: str, file_id: str, size: int) -> bool:
        try:
            for it in client.list_dir(parent_fid):
                if it.get("fileId") == file_id and int(it.get("size") or 0) == int(size):
                    return True
        except Exception as exc:
            log.warning("核验云端文件存在失败: %s", exc)
        return False

    # 向后兼容/可读别名
    def _cloud_file_verified(self, client: Yun139Client, parent_fid: str, file_id: str, size: int) -> bool:
        return self._connect_cloud_file(client, parent_fid, file_id, size)

    def _settle_cloud_name(self, client: Yun139Client, new_fid: str, parent_fid: str, name: str) -> Optional[str]:
        last_seen: Optional[str] = None
        for i in range(6):
            try:
                items = client.list_dir(parent_fid)
            except Exception as exc:
                log.warning("云端落名核验 list_dir 失败（第 %d/6 次）: %s", i + 1, exc)
                time.sleep(0.5)
                continue
            me = next((it for it in items if it.get("fileId") == new_fid), None)
            if me is None:
                log.warning("云端落名核验：新文件 %s 暂未在目标目录可见（第 %d/6 次）", new_fid, i + 1)
                time.sleep(0.5 + 0.2 * i)
                continue
            last_seen = me.get("name") or last_seen
            if me.get("name") == name:
                return name
            # 仅确认 new_fid 已在目标目录可见后，才处理同名冲突旧文件
            conflict = next(
                (it for it in items if it.get("name") == name and it.get("fileId") != new_fid),
                None,
            )
            if conflict is not None:
                try:
                    client.trash([conflict["fileId"]])
                    log.info("云端落名：已将同名冲突旧文件移入回收站 %s", conflict.get("fileId"))
                except Yun139Error as exc:
                    log.warning("云端落名：清理同名冲突旧文件失败 %s: %s", conflict.get("fileId"), exc)
                time.sleep(0.6)
            try:
                client.rename(new_fid, name)
            except Yun139Error as exc:
                log.warning("云端落名：重命名失败（第 %d/6 次）%s -> %s: %s", i + 1, new_fid, name, exc)
            time.sleep(0.5 + 0.3 * i)
        log.warning(
            "云端落名最终失败：目标名 %s 未恢复（new_fid=%s，实际可见名=%s），请检查云端文件",
            name, new_fid, last_seen or "未知",
        )
        return last_seen

    # ---------------- 核心同步直传下载（支持 Range 断点续传） ----------------

    def download_file_sync(
        self,
        file_id: str,
        name: str,
        local_dir: str,
        size: int = 0,
        cloud_path: str = "",
        account: Optional[str] = None,
        scope: str = "normal",
        dl_key: Optional[str] = None,
        tid: Optional[int] = None,
    ) -> str:
        client = self._get_client(account)
        os.makedirs(local_dir, exist_ok=True)
        name = _safe_download_name(name)
        final_path = _safe_join_under(local_dir, name)
        part_path = final_path + ".downloading"
        dkey = dl_key or self.dl_journal.register(file_id, name, size, local_dir, cloud_path, client.account)

        if tid is None:
            tid = self.board.begin(
                direction="下载",
                name=name,
                total=size,
                cloud_path=cloud_path,
                local_path=final_path,
                scope=scope,
                state="active",
                account=client.account,
                journal_key=dkey,
            )
        else:
            self.board.set_state(tid, "active", note="获取直链")

        try:
            self._check_tid(tid)
            existing = os.path.getsize(part_path) if os.path.isfile(part_path) else 0
            if size > 0 and existing >= size:
                existing = 0

            last_err = None
            for attempt in range(4):
                self._check_tid(tid)
                if attempt:
                    time.sleep(min(8, 2 ** attempt))
                url = client.get_download_url(file_id)
                if not url:
                    raise Yun139Error("DL", "未获取到下载直链")
                headers = {}
                mode = "wb"
                if existing > 0:
                    headers["Range"] = f"bytes={existing}-"
                    mode = "ab"
                sess = None
                resp = None
                try:
                    sess = requests.Session()
                    sess.trust_env = False
                    resp = sess.get(url, headers=headers, timeout=(15, 60), stream=True)
                    if resp.status_code == 416:
                        existing = 0
                        continue
                    if resp.status_code not in (200, 206):
                        last_err = Yun139Error("DL", f"下载失败 HTTP {resp.status_code}", resp.status_code)
                        if resp.status_code in (403, 410, 429) or resp.status_code >= 500:
                            continue
                        raise last_err
                    if resp.status_code == 200:
                        existing = 0
                        mode = "wb"
                        cl = int(resp.headers.get("Content-Length") or 0)
                        if cl > 0:
                            size = cl
                            self.board.set_total(tid, size)
                    elif resp.status_code == 206 and size <= 0:
                        cr = resp.headers.get("Content-Range") or ""
                        if "/" in cr:
                            try:
                                size = int(cr.rsplit("/", 1)[1])
                                self.board.set_total(tid, size)
                            except ValueError:
                                pass

                    done = existing
                    self.board.set_done(tid, done, delta_bytes=0)
                    self.board.set_state(tid, "active", note="下载中")
                    with open(part_path, mode) as f:
                        for chunk in resp.iter_content(chunk_size=DOWNLOAD_CHUNK_SIZE):
                            self._check_tid(tid)
                            if not chunk:
                                continue
                            f.write(chunk)
                            done += len(chunk)
                            self.board.set_done(tid, done, delta_bytes=len(chunk))
                    existing = done
                    if size > 0 and done < size:
                        last_err = Yun139Error("DL", f"下载未完整 ({done}/{size})，自动续传")
                        continue
                    os.replace(part_path, final_path)
                    self.dl_journal.finish(dkey)
                    self.board.finish(tid, True, note="下载完成")
                    return final_path
                except (TransferPaused, TransferCancelled):
                    raise
                except Exception as exc:
                    last_err = exc
                    existing = os.path.getsize(part_path) if os.path.isfile(part_path) else 0
                finally:
                    if resp is not None:
                        try:
                            resp.close()
                        except Exception:
                            pass
                    if sess is not None:
                        try:
                            sess.close()
                        except Exception:
                            pass
            raise last_err if last_err else Yun139Error("DL", "下载失败")
        except TransferPaused:
            self.board.set_state(tid, "paused", note="已暂停（已保留断点）")
            raise
        except TransferCancelled:
            self.dl_journal.finish(dkey)
            self._safe_remove(part_path)
            self.board.finish(tid, False, "已取消")
            raise
        except Exception as exc:
            self.board.finish(tid, False, str(exc))
            raise

    # ---------------- 异步手动上传/下载队列 ----------------

    def enqueue_staged_backup(
        self,
        staged_path: str,
        cloud_dir_path: str,
        cloud_name: str,
        account: Optional[str],
        backup_meta: dict,
    ) -> int:
        """阶段2入队：把已落盘到 pending_uploads/ 的监控 MP4 交给后台直传线程。

        立即 fsync 写入续传账本；下载线程无需阻塞等待上传，可继续抢救临期监控录像。
        仅在云端 complete_upload 拿到 fileId 后才删除本地缓存并触发 on_backup_recovered_done 回调。
        """
        size = os.path.getsize(staged_path) if os.path.isfile(staged_path) else 0
        norm_dir = _norm_cloud_path(cloud_dir_path)
        cloud_path = f"/{cloud_name}" if norm_dir == "/" else f"{norm_dir}/{cloud_name}"
        meta = dict(backup_meta or {})
        # 正常两级解耦异步直传标记 recovered=False；若显式传入 True（崩溃恢复场景）则保留
        if meta.get("recovered") is not True:
            meta["recovered"] = False
        jkey = self.journal.make_key(account or "", cloud_path, staged_path)
        self.journal.register_intent(
            key=jkey,
            account=account or "",
            local_path=staged_path,
            cloud_dir=norm_dir,
            cloud_name=cloud_name,
            size=size,
            scope="backup",
            overwrite_mode="skip_if_larger",
            delete_local_on_success=True,
            backup_meta=meta,
        )
        tid = self.board.begin(
            direction="上传",
            name=cloud_name,
            total=size,
            cloud_path=cloud_path,
            local_path=staged_path,
            scope="backup",
            state="queued",
            account=account or "",
            journal_key=jkey,
            note="已缓存本地，排队直传",
        )
        with self._jobs_lock:
            self._active_jkeys.add(jkey)
        self._q.put(
            {
                "kind": "upload",
                "tid": tid,
                "jkey": jkey,
                "local_path": staged_path,
                "cloud_dir_path": norm_dir,
                "cloud_name": cloud_name,
                "parent_id": None,
                "account": account,
                "overwrite_mode": "skip_if_larger",
                "scope": "backup",
                "delete_local_on_success": True,
                "backup_meta": dict(meta),
                "notify_backup_done": True,
            }
        )
        return tid

    def enqueue_upload_file(
        self,
        local_path: str,
        cloud_dir_path: str,
        account: Optional[str] = None,
        parent_id: Optional[str] = None,
        overwrite_mode: str = "auto_rename",
        scope: str = "normal",
    ) -> int:
        size = os.path.getsize(local_path) if os.path.isfile(local_path) else 0
        name = os.path.basename(local_path)
        norm_dir = _norm_cloud_path(cloud_dir_path)
        cloud_path = f"/{name}" if norm_dir == "/" else f"{norm_dir}/{name}"
        jkey = self.journal.make_key(account or "", cloud_path, local_path)
        self.journal.register_intent(
            key=jkey,
            account=account or "",
            local_path=local_path,
            cloud_dir=norm_dir,
            cloud_name=name,
            size=size,
            parent_id=parent_id or "",
            scope=scope,
            overwrite_mode=overwrite_mode,
            delete_local_on_success=False,
        )
        tid = self.board.begin(
            direction="上传",
            name=name,
            total=size,
            cloud_path=cloud_path,
            local_path=local_path,
            scope=scope,
            state="queued",
            account=account or "",
            journal_key=jkey,
        )
        with self._jobs_lock:
            self._active_jkeys.add(jkey)
        self._q.put(
            {
                "kind": "upload",
                "tid": tid,
                "jkey": jkey,
                "local_path": local_path,
                "cloud_dir_path": norm_dir,
                "cloud_name": name,
                "parent_id": parent_id,
                "account": account,
                "overwrite_mode": overwrite_mode,
                "scope": scope,
                "delete_local_on_success": False,
            }
        )
        return tid

    def enqueue_upload_folder(
        self,
        local_folder: str,
        cloud_dir_path: str,
        account: Optional[str] = None,
        overwrite_mode: str = "auto_rename",
    ) -> int:
        base_name = os.path.basename(local_folder.rstrip("\\/"))
        root_cloud = (
            f"/{base_name}"
            if _norm_cloud_path(cloud_dir_path) == "/"
            else f"{_norm_cloud_path(cloud_dir_path)}/{base_name}"
        )
        count = 0
        for dirpath, _dirnames, filenames in os.walk(local_folder):
            rel = os.path.relpath(dirpath, local_folder)
            sub_cloud = root_cloud if rel in (".", "") else f"{root_cloud}/{rel.replace(os.sep, '/')}"
            for fn in filenames:
                fp = os.path.join(dirpath, fn)
                self.enqueue_upload_file(
                    local_path=fp,
                    cloud_dir_path=sub_cloud,
                    account=account,
                    overwrite_mode=overwrite_mode,
                    scope="normal",
                )
                count += 1
        return count

    def enqueue_download_file(
        self,
        file_id: str,
        name: str,
        size: int,
        local_dir: str,
        cloud_path: str = "",
        account: Optional[str] = None,
        scope: str = "normal",
    ) -> int:
        name = _safe_download_name(name)
        local_path = _safe_join_under(local_dir, name)
        dkey = self.dl_journal.register(file_id, name, size, local_dir, cloud_path, account or "")
        tid = self.board.begin(
            direction="下载",
            name=name,
            total=size,
            cloud_path=cloud_path,
            local_path=local_path,
            scope=scope,
            state="queued",
            account=account or "",
            journal_key=dkey,
        )
        self._q.put(
            {
                "kind": "download",
                "tid": tid,
                "dl_key": dkey,
                "file_id": file_id,
                "name": name,
                "size": int(size or 0),
                "local_dir": local_dir,
                "cloud_path": cloud_path,
                "account": account,
                "scope": scope,
            }
        )
        return tid

    def enqueue_download_folder(
        self,
        folder_id: str,
        folder_name: str,
        local_parent_dir: str,
        cloud_prefix: str = "",
        account: Optional[str] = None,
    ) -> int:
        client = self._get_client(account)
        count = 0
        safe_root = _safe_download_name(folder_name)
        root_local = _safe_join_under(local_parent_dir, safe_root)

        def _walk(fid: str, cur_local: str, cur_cloud: str):
            nonlocal count
            os.makedirs(cur_local, exist_ok=True)
            for it in client.list_dir(fid):
                nm = it.get("name") or ""
                if not nm:
                    continue
                safe_nm = _safe_download_name(nm)
                if it.get("type") == "folder":
                    child_local = _safe_join_under(cur_local, safe_nm)
                    _walk(it["fileId"], child_local, f"{cur_cloud}/{nm}")
                else:
                    self.enqueue_download_file(
                        file_id=it["fileId"],
                        name=nm,
                        size=int(it.get("size") or 0),
                        local_dir=cur_local,
                        cloud_path=f"{cur_cloud}/{nm}",
                        account=client.account,
                        scope="normal",
                    )
                    count += 1

        _walk(folder_id, root_local, f"{cloud_prefix}/{folder_name}")
        return count

    def pause_task(self, tid: int) -> bool:
        return self.board.request_pause(tid)

    def resume_task(self, tid: int) -> bool:
        if not self.board.request_resume(tid):
            return False
        with self._jobs_lock:
            job = self._paused_jobs.pop(tid, None) or self._failed_jobs.pop(tid, None)
            self._failed_jobs.pop(tid, None)
            # 手动恢复必须同步清除自动退避重试队列中的同 tid 旧条目，避免稍后重复入队并发上传
            self._retry_backup_jobs = [
                (ts_r, rj) for ts_r, rj in self._retry_backup_jobs if rj.get("tid") != tid
            ]
        if job is not None:
            self._q.put(job)
        return True

    def _preserve_backup_task(self, tid: int) -> bool:
        """监控备份任务防丢保护：取消请求转为暂停，保留 pending_uploads 本地缓存与续传账本。"""
        with self._jobs_lock:
            job = self._paused_jobs.pop(tid, None) or self._failed_jobs.pop(tid, None)
            self._failed_jobs.pop(tid, None)
            self._retry_backup_jobs = [
                (ts_r, rj) for ts_r, rj in self._retry_backup_jobs if rj.get("tid") != tid
            ]
            if job is not None:
                self._paused_jobs[tid] = job
        ok = self.board.request_pause_preserve(tid)
        self.log_cb(f"[直传] 监控备份任务 #{tid} 已转为暂停并保留本地缓存（防丢保护，绝不删除未落云缓存）")
        return ok

    def cancel_task(self, tid: int) -> bool:
        task_row = self.board.get_task(tid)
        if task_row and task_row.get("scope") == "backup":
            return self._preserve_backup_task(tid)
        with self._jobs_lock:
            job = self._paused_jobs.pop(tid, None) or self._failed_jobs.pop(tid, None)
            self._failed_jobs.pop(tid, None)
            kept_retry = []
            for ts_r, rj in self._retry_backup_jobs:
                if rj.get("tid") == tid:
                    job = job or rj
                else:
                    kept_retry.append((ts_r, rj))
            self._retry_backup_jobs = kept_retry
            if job and job.get("jkey"):
                self._active_jkeys.discard(job["jkey"])
        ok = self.board.request_cancel(tid)
        if job:
            if job["kind"] == "upload" and job.get("jkey"):
                self.journal.finish(job["jkey"])
                if job.get("delete_local_on_success"):
                    self._safe_remove(job.get("local_path") or "")
            elif job["kind"] == "download" and job.get("dl_key"):
                self.dl_journal.finish(job["dl_key"])
        elif task_row and task_row.get("journal_key"):
            if task_row["direction"] == "上传":
                self.journal.finish(task_row["journal_key"])
            else:
                self.dl_journal.finish(task_row["journal_key"])
        return ok

    def purge_scope(self, scope: str = "backup", delete_backup_cache: bool = True) -> dict:
        """用户显式确认后的「清空待传队列」：中止并清空指定分类的全部非已完成任务；
        监控分类同时安全删除 pending_uploads/failed_uploads 内对应本地缓存并清账本；手动分类绝不删用户原文件。
        """
        scope = str(scope or "backup")
        rows = self.board.snapshot(scope=scope)
        target_tids: set[int] = set()
        target_jkeys: set[str] = set()
        target_paths: list[str] = []
        for r in rows:
            if r.get("state") == "done":
                continue
            tid = int(r["id"])
            target_tids.add(tid)
            if r.get("journal_key"):
                target_jkeys.add(str(r["journal_key"]))
            if r.get("local_path"):
                target_paths.append(str(r["local_path"]))

        # 同时把账本里同 scope 的 pending 条目一并纳入（含当前未在 board 前几百行的任务）
        if scope == "backup":
            for jt in self.journal.pending_tasks(scope="backup"):
                jk = str(jt.get("key") or "")
                if jk:
                    target_jkeys.add(jk)
                lp = str(jt.get("local_path") or "")
                if lp:
                    target_paths.append(lp)

        with self._jobs_lock:
            self._purged_tids.update(target_tids)
            for tid in target_tids:
                job = self._paused_jobs.pop(tid, None) or self._failed_jobs.pop(tid, None)
                self._failed_jobs.pop(tid, None)
                if job:
                    if job.get("jkey"):
                        target_jkeys.add(str(job["jkey"]))
                    if job.get("local_path"):
                        target_paths.append(str(job["local_path"]))
            kept_retry = []
            for ts_r, rj in self._retry_backup_jobs:
                if rj.get("scope") == scope or rj.get("tid") in target_tids:
                    if rj.get("jkey"):
                        target_jkeys.add(str(rj["jkey"]))
                    if rj.get("local_path"):
                        target_paths.append(str(rj["local_path"]))
                else:
                    kept_retry.append((ts_r, rj))
            self._retry_backup_jobs = kept_retry
            kept_sched = deque()
            while self._scheduled_backup_jobs:
                sj = self._scheduled_backup_jobs.popleft()
                if sj.get("scope") == scope or sj.get("tid") in target_tids:
                    if sj.get("jkey"):
                        target_jkeys.add(str(sj["jkey"]))
                    if sj.get("local_path"):
                        target_paths.append(str(sj["local_path"]))
                else:
                    kept_sched.append(sj)
            self._scheduled_backup_jobs = kept_sched
            for jk in target_jkeys:
                self._active_jkeys.discard(jk)

        # 排空队列中匹配的 job
        with self._q.mutex:
            kept_q = deque()
            removed_q = 0
            while self._q.queue:
                item = self._q.queue.popleft()
                if isinstance(item, dict) and (item.get("scope") == scope or item.get("tid") in target_tids):
                    removed_q += 1
                    if item.get("jkey"):
                        target_jkeys.add(str(item["jkey"]))
                    if item.get("local_path"):
                        target_paths.append(str(item["local_path"]))
                else:
                    kept_q.append(item)
            self._q.queue = kept_q
            self._q.unfinished_tasks = max(0, self._q.unfinished_tasks - removed_q)

        for tid in target_tids:
            self.board.request_cancel(tid)
        for jk in target_jkeys:
            try:
                self.journal.finish(jk)
            except Exception:
                pass
            try:
                self.dl_journal.finish(jk)
            except Exception:
                pass

        deleted_files = 0
        freed_bytes = 0
        if scope == "backup" and delete_backup_cache:
            allowed_roots = [os.path.abspath(self.staging_dir), os.path.abspath(self.failed_dir)]
            seen_paths: set[str] = set()
            for raw_p in target_paths:
                if not raw_p:
                    continue
                ap = os.path.abspath(raw_p)
                if ap in seen_paths:
                    continue
                seen_paths.add(ap)
                if not any(ap == r or ap.startswith(r + os.sep) for r in allowed_roots):
                    continue
                if os.path.isfile(ap):
                    try:
                        sz = os.path.getsize(ap)
                        os.remove(ap)
                        deleted_files += 1
                        freed_bytes += sz
                    except OSError:
                        pass

        self.board.clear_done(scope)
        with self._jobs_lock:
            if len(self._purged_tids) > 2000:
                self._purged_tids.clear()
        log.info(
            "[直传] 已清空 %s 待传队列: 取消 %d 条任务, 清除账本 %d 条%s",
            scope,
            len(target_tids),
            len(target_jkeys),
            f", 清理本地缓存 {deleted_files} 个 ({freed_bytes / 1048576.0:.1f} MB)" if deleted_files else "",
        )
        return {
            "cancelled": len(target_tids),
            "journal_cleared": len(target_jkeys),
            "deleted_files": deleted_files,
            "freed_bytes": freed_bytes,
        }

    def pause_all(self, scope: Optional[str] = None) -> int:
        n = 0
        for row in self.board.snapshot(scope=scope):
            if row["state"] in ("queued", "active"):
                if self.pause_task(row["id"]):
                    n += 1
        return n

    def resume_all(self, scope: Optional[str] = None) -> int:
        n = 0
        for row in self.board.snapshot(scope=scope):
            if row["state"] in ("paused", "failed"):
                if self.resume_task(row["id"]):
                    n += 1
        return n

    def set_force_backup_upload(self, flag: bool):
        """临时强制放行监控缓存上传（无视定时上传窗口），释放所有等待中的定时备份任务。"""
        self._force_backup_upload = bool(flag)
        if flag:
            self.release_scheduled_backups()

    def release_scheduled_backups(self) -> int:
        released = 0
        with self._jobs_lock:
            while self._scheduled_backup_jobs:
                job = self._scheduled_backup_jobs.popleft()
                self.board.set_state(job["tid"], "queued", note="进入上传窗口，排队直传")
                self._q.put(job)
                released += 1
        return released

    def _backup_upload_allowed(self) -> tuple[bool, str]:
        if self._force_backup_upload or self.backup_upload_gate is None:
            return True, ""
        try:
            return self.backup_upload_gate()
        except Exception:
            return True, ""

    def _pump_due_retries(self):
        """自动把到达退避时间的失败监控直传任务重新放回队列，同时清理延迟删除的缓存文件。"""
        self._flush_deferred_deletes()
        now = time.time()
        due = []
        with self._jobs_lock:
            if not self._retry_backup_jobs:
                return
            if len(self._retry_backup_jobs) > RETRY_QUEUE_MAX:
                self._retry_backup_jobs.sort(key=lambda x: x[0])
                self._retry_backup_jobs = self._retry_backup_jobs[-RETRY_QUEUE_MAX:]
            if len(self._failed_jobs) > RETRY_QUEUE_MAX:
                keep_tids = {rj.get("tid") for _ts, rj in self._retry_backup_jobs}
                for k_tid in list(self._failed_jobs.keys()):
                    if len(self._failed_jobs) <= RETRY_QUEUE_MAX:
                        break
                    if k_tid not in keep_tids:
                        self._failed_jobs.pop(k_tid, None)
            keep = []
            for ts_r, rj in self._retry_backup_jobs:
                if now >= ts_r:
                    due.append(rj)
                else:
                    keep.append((ts_r, rj))
            self._retry_backup_jobs = keep
        for rj in due:
            tid = rj["tid"]
            task = self.board.get_task(tid)
            # 状态守卫：仅失败/暂停任务可自动重试；已恢复排队、进行中或已完成/取消一律跳过
            if not task or task.get("state") not in ("failed", "paused"):
                continue
            if self.board.is_cancelled(tid) or self.board.is_paused(tid):
                continue
            jkey = rj.get("jkey") or ""
            if self._is_job_queued_or_running(tid, jkey):
                continue
            self.board.request_resume(tid)
            self.board.set_state(tid, "queued", note=f"自动退避补传（第 {rj.get('retry_n', 1)} 次）")
            self._q.put(rj)

    def _is_job_queued_or_running(self, tid: int, jkey: str = "") -> bool:
        if jkey:
            with self._jobs_lock:
                if jkey in self._running_jkeys:
                    return True
        with self._q.mutex:
            for item in self._q.queue:
                if not isinstance(item, dict):
                    continue
                if item.get("tid") == tid or (jkey and item.get("jkey") == jkey):
                    return True
        return False

    def _worker_loop(self, _idx: int):
        while not self._stop:
            self._pump_due_retries()
            # 巡检定时等待中的监控备份任务：到达上传窗口或缓存触达紧急阈值时立刻放行
            if self._scheduled_backup_jobs:
                allow, _reason = self._backup_upload_allowed()
                if allow:
                    self.release_scheduled_backups()
            try:
                job = self._q.get(timeout=0.5)
            except queue.Empty:
                continue
            if job is None:
                self._q.task_done()
                continue
            if self._stop:
                try:
                    self._q.put_nowait(job)
                except Exception:
                    pass
                self._q.task_done()
                continue
            tid = job["tid"]
            jkey = job.get("jkey") or ""
            if self.board.is_cancelled(tid):
                with self._jobs_lock:
                    was_purged = tid in self._purged_tids
                if job["kind"] == "upload" and job.get("scope") == "backup" and not was_purged:
                    # 监控备份单条取消一律转为暂停并保留本地缓存与账本（显式清空队列除外）
                    with self._jobs_lock:
                        self._paused_jobs[tid] = job
                    self.board.request_pause_preserve(tid)
                else:
                    if jkey:
                        with self._jobs_lock:
                            self._active_jkeys.discard(jkey)
                self._q.task_done()
                continue
            if self.board.is_paused(tid):
                with self._jobs_lock:
                    self._paused_jobs[tid] = job
                    self._failed_jobs.pop(tid, None)
                self.board.set_state(tid, "paused", note="已暂停（已缓存断点）")
                self._q.task_done()
                continue
            # 仅对监控自动备份(scope=="backup")应用定时上传窗口；手动上传/下载永远立即执行
            if job["kind"] == "upload" and job.get("scope") == "backup":
                allow, reason = self._backup_upload_allowed()
                if not allow:
                    with self._jobs_lock:
                        self._scheduled_backup_jobs.append(job)
                    self.board.set_state(tid, "queued", note=reason or "等待定时上传窗口")
                    self._q.task_done()
                    continue
            with self._workers_cv:
                while not self._stop and self._active_jobs >= max(1, self._max_workers):
                    self._workers_cv.wait(0.2)
                if self._stop:
                    self._q.put(job)
                    self._q.task_done()
                    continue
                self._active_jobs += 1
            if jkey:
                with self._jobs_lock:
                    self._running_jkeys.add(jkey)
            try:
                if job["kind"] == "upload":
                    res = self.upload_file_sync(
                        local_path=job["local_path"],
                        cloud_dir_path=job["cloud_dir_path"],
                        cloud_name=job.get("cloud_name"),
                        account=job.get("account"),
                        parent_id=job.get("parent_id"),
                        scope=job.get("scope", "normal"),
                        overwrite_mode=job.get("overwrite_mode", "auto_rename"),
                        delete_local_on_success=bool(job.get("delete_local_on_success")),
                        backup_meta=job.get("backup_meta"),
                        journal_key=jkey or None,
                        tid=tid,
                    )
                elif job["kind"] == "download":
                    self.download_file_sync(
                        file_id=job["file_id"],
                        name=job["name"],
                        local_dir=job["local_dir"],
                        size=job.get("size", 0),
                        cloud_path=job.get("cloud_path", ""),
                        account=job.get("account"),
                        scope=job.get("scope", "normal"),
                        dl_key=job.get("dl_key"),
                        tid=tid,
                    )
                with self._jobs_lock:
                    if jkey:
                        self._active_jkeys.discard(jkey)
                    self._failed_jobs.pop(tid, None)
                    self._paused_jobs.pop(tid, None)
            except TransferPaused:
                with self._jobs_lock:
                    self._paused_jobs[tid] = job
                    self._failed_jobs.pop(tid, None)
            except TransferCancelled:
                with self._jobs_lock:
                    self._failed_jobs.pop(tid, None)
                    if jkey:
                        self._active_jkeys.discard(jkey)
            except Exception as exc:
                if jkey:
                    with self._jobs_lock:
                        self._running_jkeys.discard(jkey)
                if isinstance(exc, TokenExpiredError) and callable(self.on_cloud_auth_lost):
                    try:
                        self.on_cloud_auth_lost(str(exc))
                    except Exception:
                        pass
                if job["kind"] == "upload" and job.get("scope") == "backup" and not self.board.is_cancelled(tid):
                    cur_lp = str(job.get("local_path") or "").strip()
                    if not cur_lp or not os.path.isfile(cur_lp):
                        # 本地缓存文件已被手动删除/移除：静默清理该失效断点，交由扫描补漏按整片重拉，绝不无限重试刷屏红错
                        if jkey:
                            self.journal.finish(jkey)
                        with self._jobs_lock:
                            if jkey:
                                self._active_jkeys.discard(jkey)
                            self._failed_jobs.pop(tid, None)
                            self._paused_jobs.pop(tid, None)
                            self._retry_backup_jobs = [
                                (ts_r, rj) for ts_r, rj in self._retry_backup_jobs if rj.get("tid") != tid
                            ]
                        self.board.set_state(tid, "cancelled", note="本地缓存已删除，等待重新扫描补齐")
                        self.log_cb(f"[直传] 监控上传任务 #{tid} 本地缓存已不存在，已清理失效断点（交由扫描补漏整片重拉）")
                        continue
                    failed_local = self._move_backup_to_failed(cur_lp, job.get("backup_meta") or {})
                    if jkey:
                        self.journal.update_local_path(jkey, failed_local)
                    job["local_path"] = failed_local
                    self.board.set_local_path(tid, failed_local)
                    n = int(job.get("retry_n") or 0) + 1
                    job["retry_n"] = n
                    # 指数退避：30s -> 60s -> 120s -> 300s 封顶，无人值守断网恢复后自动续传完成
                    delay = float(getattr(self, "RETRY_BASE_SEC", 30.0)) * (2 ** min(n - 1, 4))
                    delay = min(300.0, delay)
                    with self._jobs_lock:
                        self._failed_jobs[tid] = job
                        # 同一 tid 去重并保持有界：绝不因长期失败无限堆积重试对象
                        self._retry_backup_jobs = [
                            (ts_r, rj) for ts_r, rj in self._retry_backup_jobs if rj.get("tid") != tid
                        ]
                        self._retry_backup_jobs.append((time.time() + delay, job))
                        if len(self._retry_backup_jobs) > RETRY_QUEUE_MAX:
                            self._retry_backup_jobs.sort(key=lambda x: x[0])
                            self._retry_backup_jobs = self._retry_backup_jobs[-RETRY_QUEUE_MAX:]
                    self.board.set_state(tid, "failed", note=f"{int(delay)}s后自动补传(第{n}次): {str(exc)[:80]}")
                    cb_fail = self.on_backup_upload_failed
                    if callable(cb_fail):
                        try:
                            cb_fail(dict(job.get("backup_meta") or {}), str(exc), failed_local)
                        except Exception as cb_exc:
                            log.warning("on_backup_upload_failed callback err: %s", cb_exc)
                    self.log_cb(
                        f"[直传] 监控上传任务 #{tid} 暂时失败（{int(delay)}s 后自动断点补传，第 {n} 次）: {exc}"
                    )
                else:
                    self.log_cb(f"[直传] 任务 #{tid} 失败（已保留本地断点缓存，可重试或重启续传）: {exc}")
                    with self._jobs_lock:
                        self._failed_jobs[tid] = job
            finally:
                if jkey:
                    with self._jobs_lock:
                        self._running_jkeys.discard(jkey)
                with self._workers_cv:
                    self._active_jobs = max(0, self._active_jobs - 1)
                    self._workers_cv.notify_all()
                self._q.task_done()
