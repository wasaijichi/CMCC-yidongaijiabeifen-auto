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
import threading
import time
from collections import deque
from typing import Callable, Optional

import requests

from yun139_client import Yun139Client, Yun139Error

log = logging.getLogger("direct_transfer")

UPLOAD_PART_SIZE = 100 * 1024 * 1024        # <= 30GB 文件用 100MB 分片
UPLOAD_PART_SIZE_HUGE = 512 * 1024 * 1024   # > 30GB 文件用 512MB 分片
DOWNLOAD_CHUNK_SIZE = 512 * 1024            # 512KB 流式下载块
SPEED_WINDOW = 5.0
MAX_BOARD_ROWS = 500


class TransferPaused(Exception):
    """任务被用户暂停（保留本地缓存与续传账本）。"""


class TransferCancelled(Exception):
    """任务被用户主动取消。"""


class _UploadRateLimiter:
    """线程安全的全局共享上传令牌桶限速器（多分片/多后台上传线程共享同一配额）。

    - ``set_limit_mbs(mb_per_sec)``：设置全局上传上限（MB/s），``<= 0`` 表示不限速；
    - ``acquire(nbytes, check_interrupt)``：按平滑令牌桶节奏消费字节，单次 sleep 步长
      不超过 0.1s，并在每个步长前调用 ``check_interrupt``，保证暂停/取消可即时响应。
    """

    def __init__(self, limit_mbs: float = 0.0):
        self._lock = threading.Lock()
        self._rate_bps = 0.0
        self._next_ts = 0.0
        self.set_limit_mbs(limit_mbs)

    def set_limit_mbs(self, mb_per_sec: float):
        try:
            val = float(mb_per_sec or 0.0)
        except (TypeError, ValueError):
            val = 0.0
        rate = max(0.0, val) * 1024.0 * 1024.0
        with self._lock:
            self._rate_bps = rate
            self._next_ts = 0.0

    @property
    def limit_mbs(self) -> float:
        with self._lock:
            return self._rate_bps / (1024.0 * 1024.0)

    def acquire(self, nbytes: int, check_interrupt: Optional[Callable[[], None]] = None):
        n = int(nbytes or 0)
        if n <= 0:
            return
        while True:
            with self._lock:
                rate = self._rate_bps
                if rate <= 0:
                    return
                now = time.monotonic()
                if self._next_ts < now - 1.0:
                    self._next_ts = now
                start = max(now, self._next_ts)
                self._next_ts = start + n / rate
                deadline = self._next_ts
            while True:
                if check_interrupt is not None:
                    check_interrupt()
                with self._lock:
                    if self._rate_bps <= 0:
                        return
                now = time.monotonic()
                remain = deadline - now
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
    """云端目录路径 ↔ fileId 缓存与原子建目录器。"""

    def __init__(self, client: Yun139Client, ttl: float = 30.0):
        self.client = client
        self.ttl = ttl
        self._lock = threading.RLock()
        self._dir_cache: dict[str, tuple[float, list[dict]]] = {}
        self._path_id: dict[str, str] = {"/": "/"}

    def invalidate(self, parent_id: Optional[str] = None, cloud_path: Optional[str] = None):
        with self._lock:
            if parent_id is None and cloud_path is None:
                self._dir_cache.clear()
                self._path_id = {"/": "/"}
                return
            if parent_id:
                self._dir_cache.pop(parent_id, None)
            if cloud_path:
                norm = _norm_cloud_path(cloud_path)
                for k in list(self._path_id.keys()):
                    if k == norm or k.startswith(norm.rstrip("/") + "/"):
                        self._path_id.pop(k, None)

    def list_dir(self, parent_id: str = "/", force: bool = False) -> list[dict]:
        now = time.time()
        with self._lock:
            cached = self._dir_cache.get(parent_id)
            if not force and cached and now - cached[0] < self.ttl:
                return list(cached[1])
        items = self.client.list_dir(parent_id)
        with self._lock:
            self._dir_cache[parent_id] = (time.time(), list(items))
        return list(items)

    def resolve_folder(self, cloud_path: str, create: bool = False) -> Optional[str]:
        norm = _norm_cloud_path(cloud_path)
        if norm == "/":
            return "/"
        with self._lock:
            cached_id = self._path_id.get(norm)
            if cached_id:
                return cached_id

        cur_id = "/"
        cur_path = ""
        for seg in _split_cloud_path(norm):
            cur_path = f"{cur_path}/{seg}"
            with self._lock:
                hit = self._path_id.get(cur_path)
            if hit:
                cur_id = hit
                continue

            with self._lock:
                hit = self._path_id.get(cur_path)
                if hit:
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
                    self._path_id[cur_path] = cur_id
                    continue
                if not create:
                    return None
                new_id = self.client.create_folder(cur_id, seg)
                if not new_id:
                    raise Yun139Error("MKDIR", f"创建目录失败: {cur_path}")
                self._dir_cache.pop(cur_id, None)
                cur_id = new_id
                self._path_id[cur_path] = cur_id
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
                self._flush_locked()
        except Exception as exc:
            log.warning("加载直传续传账本失败: %s", exc)

    def _flush_locked(self):
        try:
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
    """分通道实时累计流量统计（月度/今日持久化 + 本次运行内存统计，跨日/跨月自动归零）。

    通道划分：
    - 移动云盘直传上行：up / cloud_up（监控直传 + 手动上传）
    - 移动云盘直传下行：down / cloud_down（云盘文件下载）
    - 移动爱家拉流下行：ydkj_down（摄像头 HLS 云回放拉流）
    """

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
        }
        self._session = {"up": 0, "down": 0, "ydkj_down": 0}
        self._last_save = 0.0
        self._load()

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

    def add(self, direction: str, nbytes: int, force_save: bool = False):
        if nbytes <= 0:
            return
        nb = int(nbytes)
        with self._lock:
            self._rollover_locked()
            if direction == "上传":
                mkey, dkey, skey = "up", "today_up", "up"
            elif direction == "爱家拉流":
                mkey, dkey, skey = "ydkj_down", "today_ydkj_down", "ydkj_down"
            else:
                mkey, dkey, skey = "down", "today_down", "down"
            self._data[mkey] = int(self._data.get(mkey, 0)) + nb
            self._data[dkey] = int(self._data.get(dkey, 0)) + nb
            self._session[skey] = int(self._session.get(skey, 0)) + nb
            now = time.time()
            if force_save or now - self._last_save >= 5.0:
                self._save_locked()

    def _save_locked(self):
        try:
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

    def set_state(self, tid: int, state: str, note: str = ""):
        with self._lock:
            t = self._tasks.get(tid)
            if t:
                t["state"] = state
                if note:
                    t["note"] = note
                t["updated"] = time.time()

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
                        "created": t["created"],
                    }
                )
        rows.sort(key=lambda r: (0 if r["state"] in ("active", "queued", "paused") else 1, -r["id"]))
        return rows


class DirectTransferEngine:
    """移动云盘直传上传/下载引擎（无需挂载盘，全链路崩溃断点续传）。"""

    # 孤儿监控缓存文件名格式：cam__<dev>__<YYYY-MM-DD>__<HHMM-HHMM或HHMMSS-HHMMSS>__<mac>_<a>_<b>.mp4
    _ORPHAN_RE = re.compile(
        r"^cam__(?P<dev>.+?)__(?P<day>\d{4}-\d{2}-\d{2})__(?P<span_name>\d{4,6}-\d{4,6})__(?P<mac>.+?)_(?P<a>\d+)_(?P<b>\d+)\.mp4$"
    )

    def __init__(
        self,
        data_dir: str,
        board: TransferBoard,
        client_getter: Callable[[Optional[str]], Optional[Yun139Client]],
        max_workers: int = 2,
        log_cb: Optional[Callable[[str], None]] = None,
        on_backup_recovered_done: Optional[Callable[[dict, dict], None]] = None,
    ):
        self.data_dir = data_dir
        self.board = board
        self.client_getter = client_getter
        self.log_cb = log_cb or (lambda msg: log.info("%s", msg))
        self.on_backup_recovered_done = on_backup_recovered_done
        self.on_cloud_auth_lost: Optional[Callable[[str], None]] = None

        self.staging_dir = os.path.join(data_dir, "pending_uploads")
        os.makedirs(self.staging_dir, exist_ok=True)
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
        self.journal.flush()
        self.board.stats.flush()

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
        """返回当前本地待上传缓存的文件数与总字节数。"""
        info = self.journal.cache_summary()
        staged_files = 0
        staged_bytes = 0
        try:
            for fn in os.listdir(self.staging_dir):
                fp = os.path.join(self.staging_dir, fn)
                if os.path.isfile(fp):
                    staged_files += 1
                    staged_bytes += os.path.getsize(fp)
        except OSError:
            pass
        info["staged_files"] = staged_files
        info["staged_bytes"] = staged_bytes
        return info

    # ---------------- 崩溃重启自动恢复 ----------------

    def recover_pending_tasks(self, default_cloud_root: str = "/摄像头回放") -> dict:
        """软件启动时调用：自动恢复上次崩溃/退出前尚未传完的本地缓存文件与下载任务。"""
        # 1) 认领 pending_uploads/ 里可能因极端断电未写入账本的孤儿监控视频
        known_locals = {os.path.abspath(t.get("local_path") or "") for t in self.journal.pending_tasks()}
        adopted = 0
        try:
            now_ts = time.time()
            for fn in sorted(os.listdir(self.staging_dir)):
                fp = os.path.abspath(os.path.join(self.staging_dir, fn))
                if not os.path.isfile(fp) or fp in known_locals:
                    continue
                sz = os.path.getsize(fp)
                m = self._ORPHAN_RE.match(fn)
                if not m:
                    # 超过 1 小时且不在账本中的非合法残留临时文件，直接清理防缓存堆积
                    try:
                        if now_ts - os.path.getmtime(fp) > 3600:
                            self._safe_remove(fp)
                    except OSError:
                        pass
                    continue
                if sz < 32 * 1024:
                    # 小于 32KB 的损坏残片直接丢弃，防止永久卡死缓存
                    self._safe_remove(fp)
                    continue
                job_key = f"{m.group('mac')}|{m.group('a')}|{m.group('b')}"
                if self.is_backup_done and self.is_backup_done(job_key):
                    # 已落云记账（仅因上次删文件瞬间锁冲突残留），直接删除不重复上传
                    self._safe_remove(fp)
                    continue
                dev = m.group("dev")
                day = m.group("day")
                cname = f"{m.group('span_name')}.mp4"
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
                        "mac": m.group("mac"),
                        "start": int(m.group("a")),
                        "end": int(m.group("b")),
                        "name": dev,
                        "dur": max(0, int(m.group("b")) - int(m.group("a"))),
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
                                log.warning("回写监控归档账本失败: %s", cb_exc)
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
                    client.complete_upload(file_id, upload_id, hashes)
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
            if overwrite_mode in ("skip_if_larger", "overwrite") and file_id:
                self._settle_cloud_name(client, file_id, target_parent_id, name)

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
                "cloud_path": cloud_path,
                "name": name,
                "put_elapsed": put_elapsed,
                "put_started": put_started,
                "put_finished": put_finished,
            }
            if backup_meta and self.on_backup_recovered_done:
                try:
                    self.on_backup_recovered_done(backup_meta, result)
                except Exception as cb_exc:
                    log.warning("回写监控归档账本失败: %s", cb_exc)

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
        raise last if last else Yun139Error("PUT", "分片上传失败")

    def _settle_cloud_name(self, client: Yun139Client, new_fid: str, parent_fid: str, name: str):
        for i in range(6):
            try:
                items = client.list_dir(parent_fid)
            except Exception:
                time.sleep(0.5)
                continue
            me = next((it for it in items if it.get("fileId") == new_fid), None)
            if me is None or me.get("name") == name:
                return
            conflict = next(
                (it for it in items if it.get("name") == name and it.get("fileId") != new_fid),
                None,
            )
            if conflict is not None:
                try:
                    client.trash([conflict["fileId"]])
                except Yun139Error:
                    pass
                time.sleep(0.6)
            try:
                client.rename(new_fid, name)
            except Yun139Error:
                pass
            time.sleep(0.5 + 0.3 * i)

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
        final_path = os.path.join(local_dir, name)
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
                try:
                    sess = requests.Session()
                    sess.trust_env = False
                    resp = sess.get(url, headers=headers, timeout=(15, 60), stream=True)
                    if resp.status_code == 416:
                        existing = 0
                        resp.close()
                        continue
                    if resp.status_code not in (200, 206):
                        last_err = Yun139Error("DL", f"下载失败 HTTP {resp.status_code}", resp.status_code)
                        resp.close()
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
                    resp.close()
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
        dkey = self.dl_journal.register(file_id, name, size, local_dir, cloud_path, account or "")
        tid = self.board.begin(
            direction="下载",
            name=name,
            total=size,
            cloud_path=cloud_path,
            local_path=os.path.join(local_dir, name),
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

        def _walk(fid: str, cur_local: str, cur_cloud: str):
            nonlocal count
            os.makedirs(cur_local, exist_ok=True)
            for it in client.list_dir(fid):
                nm = it.get("name") or ""
                if not nm:
                    continue
                if it.get("type") == "folder":
                    _walk(it["fileId"], os.path.join(cur_local, nm), f"{cur_cloud}/{nm}")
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

        _walk(folder_id, os.path.join(local_parent_dir, folder_name), f"{cloud_prefix}/{folder_name}")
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
            tid = job["tid"]
            jkey = job.get("jkey") or ""
            if self.board.is_cancelled(tid):
                if job["kind"] == "upload" and job.get("scope") == "backup":
                    # 监控备份取消一律转为暂停并保留本地缓存与账本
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
                if isinstance(exc, TokenExpiredError) and callable(self.on_cloud_auth_lost):
                    try:
                        self.on_cloud_auth_lost(str(exc))
                    except Exception:
                        pass
                if job["kind"] == "upload" and job.get("scope") == "backup" and not self.board.is_cancelled(tid):
                    n = int(job.get("retry_n") or 0) + 1
                    job["retry_n"] = n
                    # 指数退避：30s -> 60s -> 120s -> 300s 封顶，无人值守断网恢复后自动续传完成
                    delay = float(getattr(self, "RETRY_BASE_SEC", 30.0)) * (2 ** min(n - 1, 4))
                    delay = min(300.0, delay)
                    self.board.set_state(tid, "failed", note=f"{int(delay)}s后自动补传(第{n}次): {str(exc)[:80]}")
                    self.log_cb(
                        f"[直传] 监控上传任务 #{tid} 暂时失败（{int(delay)}s 后自动断点补传，第 {n} 次）: {exc}"
                    )
                    with self._jobs_lock:
                        self._failed_jobs[tid] = job
                        self._retry_backup_jobs.append((time.time() + delay, job))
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
