# -*- coding: utf-8 -*-
"""移动云盘 WinFsp 虚拟磁盘文件系统。

设计：
- 目录条目缓存（TTL 10s，写操作即时失效/更新，负缓存 5s）
- 读：512KB 分块按需下载（进程级块缓存 + 顺序预取窗口 4MB），支持随机读（视频拖动）
- 写：本地临时文件镜像，关闭句柄后异步上传（SHA256 秒传 + 16MB 分片直传），
      上传成功后替换云端原文件（旧文件进云端回收站可恢复）
- 在线修改：任何编辑器直接编辑挂载盘内文件，保存即自动回传
"""
import hashlib
import json
import logging
import os
import re
import shutil
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError

from winfspy import (
    FileSystem,
    BaseFileSystemOperations,
    BaseFileContext,
    FILE_ATTRIBUTE,
    CREATE_FILE_CREATE_OPTIONS,
    NTStatusObjectNameNotFound,
    NTStatusObjectNameCollision,
    NTStatusAccessDenied,
    NTStatusNotADirectory,
    NTStatusEndOfFile,
    NTStatusDirectoryNotEmpty,
    NTStatusDiskFull,
)
from winfspy.plumbing.exceptions import NTStatusError
from winfspy.plumbing.status import NTSTATUS
from winfspy.plumbing.win32_filetime import dt_to_filetime, filetime_now, filetime_to_dt


class NTStatusPendingMirrorMissing(NTStatusError):
    """本地新建、还没传到云端的文件，找不到本地暂存镜像。

    旧行为只打一行 log 就继续往下走，结果拿空的 file_id 去请求
    ``getDownloadUrl`` → 服务端报「文件id不允许为空」，异常穿透到 WinFsp
    并刷屏（2026-10-28 实测 1462 行）。现在明确失败，不再假装读到空内容。
    """

    value = NTSTATUS.STATUS_INTERNAL_ERROR


class UploadPaused(Exception):
    """上传被用户暂停：保留暂存镜像与 journal，继续时按分片断点续传。"""


class UploadCancelled(Exception):
    """上传被主动取消（例如编辑器写临时文件后立刻 os.replace 覆盖目标）。"""
from winfspy.plumbing.security_descriptor import SecurityDescriptor
from datetime import datetime, timezone

from yun139_client import Yun139Client, Yun139Error

log = logging.getLogger("cloud_fs")

SD_STRING = "O:BAG:BAD:P(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;WD)"

BLOCK_SIZE = 512 * 1024          # 512KB 块
MAX_WINDOW_BLOCKS = 16           # 顺序读自适应窗口上限（16 块 = 8MB）
BCACHE_MAX = 16                  # 同时缓存的文件块镜像数
DIR_TTL = 10.0                   # 目录缓存 TTL（秒）
NEG_TTL = 5.0                    # 负缓存 TTL
DIR_CACHE_MAX = 1000             # 目录缓存条目上限（LRU：超了淘汰最久没访问的目录）
ENTRIES_MAX = 20000              # 路径条目缓存上限（超了淘汰最久未访问且未被引用条目）
NEG_MAX = 10000                  # 负缓存条目上限
NEG_CLEAN_AGE = 60.0             # 负缓存周期清理阈值（秒）
DIR_MAX_AGE = 300.0              # 目录缓存最长寿命（秒）：超过就当没有，重新列目录
UPLOAD_WORKERS = 2
ORPHAN_AUTO_MAX = 1024 ** 3      # 孤儿暂存镜像自动续传的上限（>1 GB 只登记不自动传）
# 看门狗判定「写完没」的静默门槛：按大小分档（2026-10-31 用户选方案 C）
WATCHDOG_SMALL_AGE = 15.0        # <256 MB：静默 15 秒就认为写完（照片/文档/安装包/小视频）
WATCHDOG_BIG_AGE = 60.0          # ≥256 MB：静默 60 秒（大视频/镜像，别把半截文件传上去）
WATCHDOG_BIG_SIZE = 256 * 1024 ** 2
WATCHDOG_PERIOD = 10.0
UPLOAD_STALL_SEC = 900          # 单个上传 15 分钟没进度就判卡死，释放并发位后重排
           # 巡检间隔（原 20 秒，缩短以便小文件更快进队列）

# ---------- 7×24 长跑资源约束 ----------
CACHE_LIMIT_GB = 20.0            # 暂存镜像缓存上限（GB），CLOUD139_CACHE_LIMIT_GB 覆盖
CACHE_CHECK_PERIOD = 600.0       # 缓存配额巡检间隔（秒）
MIN_FREE_GB = 2.0                # 本地剩余空间低于该值就拒绝新写入，CLOUD139_MIN_FREE_GB 覆盖
UPLOAD_REWRITE_RETRIES = 6       # 暂存镜像被反复改写时的最大重传次数
UPLOAD_REWRITE_BACKOFF = (5, 15, 45, 120, 300)   # 重传间隔（秒），最后一个值封顶
UPLOAD_DONE_MAX = 2000           # _upload_done LRU 上限（每条约 80B，2000 条≈160KB）
JOURNAL_MERGE_WINDOW = 5.0       # journal 的 part 进度合并落盘窗口（秒），崩溃最多丢这么多进度

# ---------- 每日健康日志（每小时一行 JSON，7×24 长跑用来看趋势） ----------
HEALTH_PERIOD = 3600.0           # 采样间隔（秒）
HEALTH_MAX_BYTES = 2 * 1024 * 1024   # 超过 2MB 就截断重写（正常一周才 20KB 左右）
HEALTH_KEEP_DAYS = 7.0           # 只保留最近 7 天

# 卷内网络调用的硬时限（秒）。这些调用跑在 WinFsp 派发线程上，一旦无限等待，
# Windows 的 IRP 就不完成，资源管理器/任务管理器枚举盘符会被一起拖死。
NET_DEADLINE = 15.0              # 列目录等常规请求
QUOTA_DEADLINE = 5.0             # 容量查询（失败就用缓存值）
VOLUME_LOW_WATER = 20 * 1024 ** 3   # 本地镜像盘低于 20GB 时，容量显示改用本地余量
PREWARM_DEADLINE = 25.0          # 挂载前预热根目录


class NetTimeout(Exception):
    """卷内网络调用超过硬时限（让 WinFsp 回调快速失败，避免整卷假死）。"""

    def __init__(self, what: str, seconds: float):
        super().__init__(f"{what} 超时（>{seconds:.0f}s）")
        self.what = what
        self.seconds = seconds
# 大文件分片策略（与 Alist/PC 客户端对齐：网盘对分片数量有上限，故用大分片）
UPLOAD_PART_SIZE = 100 * 1024 * 1024      # 100MB 分片（≤30GB 文件）
UPLOAD_PART_SIZE_HUGE = 512 * 1024 * 1024 # 512MB 分片（>30GB 文件）


def _part_size_for(size: int) -> int:
    """按文件大小选分片大小（叁照 Alist getPartSize）。"""
    if size > 30 * 1024**3:
        return UPLOAD_PART_SIZE_HUGE
    return UPLOAD_PART_SIZE


# ---------- 本地磁盘空间 ----------

def _env_positive_float(name: str, default: float) -> float:
    """读正数环境变量；空值 / 非法 / ≤0 一律回退默认值。"""
    try:
        value = float(os.environ.get(name, "").strip() or default)
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


def cache_limit_bytes() -> int:
    return int(cache_limit_gb() * 1024 ** 3)


def min_free_bytes() -> int:
    return int(_env_positive_float("CLOUD139_MIN_FREE_GB", MIN_FREE_GB) * 1024 ** 3)


def free_bytes(path: str) -> int:
    """本地磁盘剩余字节；查询失败返回 -1（未知，调用方不要因此拦上传）。"""
    try:
        return int(shutil.disk_usage(path).free)
    except Exception:
        return -1


def fmt_gb(num_bytes: int) -> str:
    if num_bytes is None or num_bytes < 0:
        return "未知"
    return f"{num_bytes / 1024 ** 3:.1f}GB"


# ---------- 每日健康日志 ----------

def health_log_path() -> str:
    try:
        import token_store
        return str(token_store.APP_DIR / "logs" / "health.log")
    except Exception:
        return os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "logs", "health.log")


def _rss_mb():
    """当前进程常驻内存（MB）。psutil 不可用就退到 Win32 API，再不行返回 None。"""
    try:
        import psutil  # type: ignore
        return round(psutil.Process().memory_info().rss / 1048576.0, 1)
    except Exception:
        pass
    try:
        import ctypes
        from ctypes import wintypes

        class _PMC(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        pmc = _PMC()
        pmc.cb = ctypes.sizeof(_PMC)
        kernel32 = ctypes.windll.kernel32
        if ctypes.windll.psapi.GetProcessMemoryInfo(
                kernel32.GetCurrentProcess(), ctypes.byref(pmc), pmc.cb):
            return round(pmc.WorkingSetSize / 1048576.0, 1)
    except Exception:
        pass
    return None


def health_snapshot(ops=None, temp_dir: str = "") -> dict:
    """一行健康日志：内存 / 线程 / 未完成上传 / 镜像缓存 / 磁盘 / 成功失败计数。"""
    pending = pending_bytes = 0
    try:
        if ops is not None:
            ps = ops.pending_summary() or {}
            pending = int(ps.get("count") or 0)
            pending_bytes = int(ps.get("bytes") or 0)
    except Exception:
        pass
    td = temp_dir or getattr(ops, "temp_dir", "") or ""
    cache_bytes = 0
    if td:
        try:
            for fn in os.listdir(td):
                fp = os.path.join(td, fn)
                try:
                    if os.path.isfile(fp):
                        cache_bytes += os.path.getsize(fp)
                except OSError:
                    pass
        except OSError:
            pass
    free = free_bytes(td) if td else -1
    return {
        "ts": datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        "rss_mb": _rss_mb(),
        "threads": threading.active_count(),
        "pending": pending,
        "pending_bytes": pending_bytes,
        "cache_gb": round(cache_bytes / 1024 ** 3, 2) if td else None,
        "free_gb": round(free / 1024 ** 3, 2) if free >= 0 else None,
        "uploads_ok": int(getattr(ops, "_stat_ok", 0) or 0),
        "uploads_fail": int(getattr(ops, "_stat_fail", 0) or 0),
    }


def _trim_health_log(path: str):
    """文件超过 2MB 就重写：只留最近 7 天（再用 5000 行兜底）。"""
    try:
        if os.path.getsize(path) <= HEALTH_MAX_BYTES:
            return
    except OSError:
        return
    cutoff = time.time() - HEALTH_KEEP_DAYS * 86400.0
    keep = []
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    ts = datetime.fromisoformat(json.loads(line)["ts"]).timestamp()
                except Exception:
                    continue
                if ts >= cutoff:
                    keep.append(line)
    except OSError:
        return
    if len(keep) > 5000:
        keep = keep[-5000:]
    try:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            if keep:
                f.write("\n".join(keep) + "\n")
        os.replace(tmp, path)
        log.info("health log trimmed: keep %d lines", len(keep))
    except OSError as exc:
        log.warning("health log trim: %s", exc)


def write_health_line(ops=None, temp_dir: str = "", path: str | None = None) -> dict:
    """追加一行健康日志（守护线程每小时调一次；诊断脚本也可直接调）。"""
    row = health_snapshot(ops, temp_dir)
    target = path or health_log_path()
    try:
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target, "a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
        _trim_health_log(target)
    except OSError as exc:
        log.warning("health log write: %s", exc)
    return row


def _filetime_from_ts(ts: float) -> int:
    """unix 秒 -> windows filetime。"""
    if not ts or ts <= 0:
        return filetime_now()
    return dt_to_filetime(datetime.fromtimestamp(ts, timezone.utc))


class UploadJournal:
    """上传断点日志：记录进行中的上传任务（云端任务 id + 已完成分片）。

    作用：
    - 分片传完一片记一片（崩溃后只补缺失分片，不重传已完成部分）
    - 应用重启后扫描 pending 任务，自动重新排队续传
    """

    def __init__(self, path: str):
        self.path = path
        self.lock = threading.RLock()
        self.tasks = {}  # cloud_path -> task dict
        # 分片进度合并落盘：30GB 文件 300 片，每片整份重写 JSON 是 O(n²) 写盘。
        # 只把 part_done 标脏、最多 5 秒落一次；结构性变化（add/drop/finish）立即落盘，
        # 所以崩溃最多丢 5 秒的分片进度，任务本身（add/ensure 时已写盘）不会丢。
        self._dirty = False
        self._last_flush = time.time()
        self._load()

    def _load(self):
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                data = json.load(f)
            for t in data.get("tasks", []):
                if t.get("cloud_path"):
                    self.tasks[t["cloud_path"]] = t
        except Exception:
            pass
        # 本地镜像没了的任务永远续不上（重启/异常退出后临时文件被清掉），
        # 留着只会把「未完成的上传」数字撑大，加载时直接剔掉。
        gone = []
        for cp, t in list(self.tasks.items()):
            temp = t.get("temp") or ""
            if not temp or not os.path.exists(temp):
                gone.append(cp)
        for cp in gone:
            self.tasks.pop(cp, None)
        if gone:
            log.info("journal: 清理 %d 条无本地镜像的续传记录", len(gone))
            self._flush_locked()

    def _flush_locked(self):
        try:
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"tasks": list(self.tasks.values())}, f, ensure_ascii=False)
            os.replace(tmp, self.path)
            self._dirty = False
            self._last_flush = time.time()
        except OSError as exc:
            log.warning("journal flush: %s", exc)

    def _maybe_flush_locked(self):
        """脏了且距上次落盘超过合并窗口才写（part_done 用）。调用方须持锁。"""
        if self._dirty and time.time() - self._last_flush >= JOURNAL_MERGE_WINDOW:
            self._flush_locked()

    def flush(self):
        """强制把未落盘的分片进度写下去（卸载/退出/worker 收尾时调用）。"""
        with self.lock:
            if self._dirty:
                self._flush_locked()

    def add(self, cloud_path, temp_path, size, sha256):
        """登记一个新上传任务（尚无云端 id）。"""
        with self.lock:
            self.tasks[cloud_path] = {
                "cloud_path": cloud_path, "temp": temp_path, "size": size,
                "sha256": sha256, "file_id": None, "upload_id": None,
                "parts_done": [], "attempts": 0, "added": time.time(), "hold": False,
            }
            self._flush_locked()

    def ensure(self, cloud_path, temp_path, size):
        """只登记「意图」，已有任务不动（避免把断点续传进度冲掉）。

        写入关闭时立刻调用：这样进程在「排进队列」之前崩掉，重启后
        ``recover_pending_uploads`` 仍能凭这份记录找回暂存镜像续传。
        """
        with self.lock:
            t = self.tasks.get(cloud_path)
            if t is not None:
                t["temp"] = temp_path
                t["size"] = size
                self._flush_locked()
                return False
            self.tasks[cloud_path] = {
                "cloud_path": cloud_path, "temp": temp_path, "size": size,
                "sha256": None, "file_id": None, "upload_id": None,
                "parts_done": [], "attempts": 0, "added": time.time(), "hold": False,
            }
            self._flush_locked()
            return True

    def mark_started(self, cloud_path, file_id, upload_id):
        with self.lock:
            t = self.tasks.get(cloud_path)
            if t:
                t["file_id"] = file_id
                t["upload_id"] = upload_id
                t["parts_done"] = []
                self._flush_locked()

    def resume_info(self, cloud_path, temp_path, size, sha256):
        """返回可续传任务（同临时文件、同大小、同哈希且云端任务 id 有效），否则 None。"""
        with self.lock:
            t = self.tasks.get(cloud_path)
        if (t and t.get("temp") == temp_path and t.get("size") == size
                and t.get("sha256") == sha256
                and t.get("file_id") and t.get("upload_id")
                and os.path.exists(temp_path)):
            return t
        return None

    def part_done(self, cloud_path, part_number):
        with self.lock:
            t = self.tasks.get(cloud_path)
            if t and part_number not in (t.get("parts_done") or []):
                t.setdefault("parts_done", []).append(part_number)
                # 不立刻整份重写：标记脏，最多 5 秒落一次（大文件 300 片省 300 次全量写）
                self._dirty = True
                self._maybe_flush_locked()

    def note_attempt(self, cloud_path, n):
        with self.lock:
            t = self.tasks.get(cloud_path)
            if t:
                t["attempts"] = n
                self._flush_locked()

    def finish(self, cloud_path):
        with self.lock:
            t = self.tasks.pop(cloud_path, None)
            if t:
                self._flush_locked()
            return t

    def drop(self, cloud_path):
        with self.lock:
            if self.tasks.pop(cloud_path, None):
                self._flush_locked()

    def pending(self):
        with self.lock:
            return [dict(t) for t in self.tasks.values()]

    def task(self, cloud_path):
        """查某个云路径是否还有未完成的上传（界面判断 pending 用）。"""
        with self.lock:
            t = self.tasks.get(cloud_path)
            return dict(t) if t else None

    def set_hold(self, cloud_path, hold: bool = True):
        """挂起 / 恢复某个任务（超大孤儿镜像不自动续传，避免挂载就开始传几个 GB）。"""
        with self.lock:
            t = self.tasks.get(cloud_path)
            if t is not None:
                t["hold"] = bool(hold)
                self._flush_locked()


class Entry:
    """云端条目（文件/目录）。"""
    __slots__ = ("file_id", "name", "is_dir", "size", "mtime", "ctime", "local_only", "last_access")

    def __init__(self, file_id, name, is_dir, size=0, mtime=None, ctime=None, local_only=False):
        self.file_id = file_id          # None 表示尚未上传（local_only）
        self.name = name
        self.is_dir = is_dir
        self.size = size or 0
        self.mtime = mtime or time.time()
        self.ctime = ctime or self.mtime
        self.local_only = local_only
        self.last_access = time.time()

    def file_info(self):
        attrs = FILE_ATTRIBUTE.FILE_ATTRIBUTE_DIRECTORY if self.is_dir else (
            FILE_ATTRIBUTE.FILE_ATTRIBUTE_NORMAL | FILE_ATTRIBUTE.FILE_ATTRIBUTE_ARCHIVE)
        return {
            "file_attributes": int(attrs),
            "allocation_size": 0 if self.is_dir else (self.size + 4095) // 4096 * 4096,
            "file_size": 0 if self.is_dir else self.size,
            "creation_time": _filetime_from_ts(self.ctime),
            "last_access_time": _filetime_from_ts(self.mtime),
            "last_write_time": _filetime_from_ts(self.mtime),
            "change_time": _filetime_from_ts(self.mtime),
            "index_number": 0,
        }


class OpenFileContext(BaseFileContext):
    """打开的文件句柄上下文。"""
    _seq = 0
    _seq_lock = threading.Lock()

    def __init__(self, fs, path: str, entry: Entry, writable: bool):
        with OpenFileContext._seq_lock:
            OpenFileContext._seq += 1
            self.handle_id = OpenFileContext._seq
        self.fs = fs
        self.path = path                  # 内部路径 "\a\b.txt"
        self.entry = entry                # 快照（上传后更新 size 等）
        self.writable = writable
        self.dirty = False
        self.deleted = False
        self.temp_path = None
        self._temp_fh = None
        self._lock = threading.RLock()
        self.read_only_download = None    # BlockCache 引用

    def _ensure_temp(self):
        if self.temp_path is None:
            self.temp_path = self.fs._new_temp_path(self.path)
        return self.temp_path

    def temp_fh(self):
        with self._lock:
            if self._temp_fh is None or self._temp_fh.closed:
                self._ensure_temp()
                # 盘满时继续写只会把文件写成半截再报 IO 错误；这里直接给
                # STATUS_DISK_FULL，资源管理器会明确提示「磁盘空间不足」。
                if not self.fs._local_space_ok():
                    raise NTStatusDiskFull()
                os.makedirs(os.path.dirname(self.temp_path), exist_ok=True)
                self._temp_fh = open(self.temp_path, "r+b" if os.path.exists(self.temp_path) else "w+b")
            return self._temp_fh

    def close_fh(self):
        with self._lock:
            if self._temp_fh is not None and not self._temp_fh.closed:
                try:
                    self._temp_fh.close()
                except Exception:
                    pass


# ---------- 传输归属：监控备份 / 平常上传 ----------
# 监控项目（移动爱家监控管家）把回放归档到 <盘符>\摄像头回放\<设备>\<日期>\*.mp4。
# 云路径里只要有一层目录叫这个名字，就归到「监控备份上传」窗口，
# 不和日常复制/编辑保存混在一起。可用环境变量 CLOUD139_BACKUP_DIRS 覆盖。
BACKUP_DIR_NAMES = ("摄像头回放",)


def backup_dir_names() -> tuple:
    """备份目录名（支持 CLOUD139_BACKUP_DIRS=名字1,名字2 覆盖）。"""
    raw = os.environ.get("CLOUD139_BACKUP_DIRS", "").strip()
    if raw:
        # 逗号（中英文）和路径分隔符都当分隔符：用户很自然会写成
        # 「摄像头回放/2026」或整个 Windows 路径，只按逗号拆的话这条配置会
        # 静默失效（匹配不到任何一段目录）。
        names = [x.strip() for x in re.split(r"[,，/\\]+", raw) if x.strip()]
        if names:
            return tuple(names)
    return BACKUP_DIR_NAMES


def classify_transfer_scope(path: str) -> str:
    """按云路径判断传输归属：'backup'（监控备份）或 'normal'（平常）。"""
    if not path:
        return "normal"
    names = {n.casefold() for n in backup_dir_names()}
    for seg in str(path).replace("\\", "/").split("/"):
        if seg and seg.casefold() in names:
            return "backup"
    return "normal"


# ---- 可选挂载盘缓存与统计（统一落在软件当前目录 data/mount_cache/，绝不跑去 AppData） ----
try:
    import token_store as _ts_mod
    STATS_DIR = str(_ts_mod.APP_DIR / "mount_cache")
except Exception:
    STATS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "mount_cache")

SETTINGS_FILE = os.path.join(STATS_DIR, "settings.json")
AUTO_CACHE_FREE_RATIO = 0.25      # 自动模式: 用本地磁盘剩余空间的 25%
AUTO_CACHE_MIN_GB = 5.0
AUTO_CACHE_MAX_GB = 100.0


def load_settings() -> dict:
    """读便携路径 data/mount_cache/settings.json（即 token_store.APP_DIR/mount_cache/settings.json；坏了就当空配置）。"""
    try:
        with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def auto_cache_limit_gb(temp_dir: str | None = None) -> float:
    """自动模式: 按暂存盘剩余空间的 25% 算，夹在 5~100 GB 之间。"""
    try:
        free_gb = shutil.disk_usage(temp_dir or STATS_DIR).free / float(1 << 30)
    except OSError:
        return CACHE_LIMIT_GB
    return max(AUTO_CACHE_MIN_GB, min(AUTO_CACHE_MAX_GB, free_gb * AUTO_CACHE_FREE_RATIO))


def cache_limit_gb() -> float:
    """当前生效的暂存镜像上限(GB)。

    优先级: 环境变量 CLOUD139_CACHE_LIMIT_GB > 设置里的手动值 > 自动(磁盘剩余 25%)。
    """
    env = os.environ.get("CLOUD139_CACHE_LIMIT_GB")
    if env:
        try:
            val = float(env)
            if val > 0:
                return val
        except ValueError:
            pass
    cfg = load_settings()
    if (cfg.get("cache_limit_mode") or "auto") == "manual":
        try:
            return max(1.0, float(cfg.get("cache_limit_gb") or CACHE_LIMIT_GB))
        except (TypeError, ValueError):
            return CACHE_LIMIT_GB
    return auto_cache_limit_gb()
STATS_FILE = os.path.join(STATS_DIR, "transfer_stats.json")
_stats_lock = threading.Lock()
_stats_cache = None
_stats_last_save = 0.0


def _stats_month():
    return time.strftime("%Y-%m")


def _stats_load():
    """读本月统计；文件坏了就当 0，不影响主流程。"""
    global _stats_cache
    if _stats_cache is None:
        data = {"month": _stats_month(), "up": 0, "down": 0}
        try:
            with open(STATS_FILE, "r", encoding="utf-8") as f:
                raw = json.load(f)
            if isinstance(raw, dict):
                data["month"] = str(raw.get("month") or data["month"])
                data["up"] = max(0, int(raw.get("up") or 0))
                data["down"] = max(0, int(raw.get("down") or 0))
        except Exception:
            pass
        _stats_cache = data
    return _stats_cache


def _stats_save_locked():
    try:
        os.makedirs(STATS_DIR, exist_ok=True)
        tmp = STATS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(_stats_cache, f)
        os.replace(tmp, STATS_FILE)
    except Exception:
        pass


def _stats_rollover_locked():
    """跨月自动归零。"""
    data = _stats_load()
    month = _stats_month()
    if data["month"] != month:
        data["month"] = month
        data["up"] = 0
        data["down"] = 0
        _stats_save_locked()
    return data


def bump_month_stats(direction, n):
    """累加本月上传/下载字节（5 秒落盘一次，避免每块都写盘）。"""
    global _stats_last_save
    if not n:
        return
    with _stats_lock:
        data = _stats_rollover_locked()
        key = "up" if direction == "up" else "down"
        data[key] = int(data.get(key) or 0) + int(n)
        now = time.time()
        if now - _stats_last_save >= 5.0:
            _stats_last_save = now
            _stats_save_locked()


def month_stats():
    """本月累计 {month, up, down}。"""
    with _stats_lock:
        data = _stats_rollover_locked()
        return {"month": data["month"], "up": data["up"], "down": data["down"]}


class TransferBoard:
    """实时传输统计板（线程安全，供界面轮询）。

    - 每个任务记录：类型（上传/下载/编辑保存）、名称、云路径、总量、已传、状态
    - 状态机：queued（排队等并发位）→ active → done / failed，中途可 paused / cancelled
    - 失败/完成的任务保留在列表里，用户点「清除已完成」才清掉（最多 MAX_ROWS 条）
    - 网速用滑动窗口采样；下载没有明确结束事件，用空闲超时判定完成
    """

    WINDOW = 5.0        # 网速采样窗口（秒；分片回调 1~2 秒一次，窗口太小会算不出速度）
    IDLE = 2.5          # 下载超过这么久没有新数据就认为该任务已结束
    MAX_ROWS = 400      # 保留任务数上限（完成的任务不会被立刻回收）

    _ORDER = {"active": 0, "queued": 1, "paused": 2, "failed": 3, "done": 4, "cancelled": 5}

    def __init__(self):
        self._lock = threading.Lock()
        self._tasks = {}
        self._order = []
        self._seq = 0
        self._totals = {"up": 0, "down": 0}
        self._samples = {"up": deque(), "down": deque()}
        self._seen = {}          # tid -> 已见字节（任务被淘汰后仍能算全局速度）

    # ---- 写入（挂载引擎内部调用） ----
    def begin(self, kind: str, name: str, total: int,
              path: str = "", state: str = "active") -> int:
        now = time.time()
        with self._lock:
            self._seq += 1
            tid = self._seq
            self._tasks[tid] = {
                "id": tid, "kind": kind, "name": name or "?",
                "path": path or "", "total": max(0, int(total or 0)), "done": 0,
                "scope": classify_transfer_scope(path), "state": state,
                "note": "", "updated": now,
                "samples": deque(), "created": now,
            }
            self._order.append(tid)
            self._drop_extra_rows()
            return tid

    def tid_for(self, path: str):
        if not path:
            return None
        low = path.lower()
        with self._lock:
            for tid in reversed(self._order):
                task = self._tasks.get(tid)
                if task and task["path"].lower() == low:
                    return tid
        return None

    def has(self, tid) -> bool:
        """该任务行是否还在面板里（被 MAX_ROWS 淘汰后为 False）。"""
        with self._lock:
            return tid in self._tasks

    def set_state(self, tid, state: str, note: str = ""):
        with self._lock:
            task = self._tasks.get(tid)
            if task is None:
                return
            task["state"] = state
            if note:
                task["note"] = note
            task["updated"] = time.time()

    def add(self, tid, n: int, direction: str = "up"):
        """累加已传字节（下载用：每个块只取一次）。"""
        if not n:
            return
        now = time.time()
        with self._lock:
            task = self._tasks.get(tid)
            if task is not None:
                task["done"] += n
                task["updated"] = now
                task["samples"].append((now, task["done"]))
                self._trim(task["samples"], now)
            self._total_add(direction, n, now)

    def set_done(self, tid, n: int, direction: str = "up"):
        """设置已传字节（上传用：按分片偏移定位，重试不会重复计数）。

        增量按 tid 单独记在 _seen 里，不依赖面板任务是否还在（MAX_ROWS 会淘汰老任务），
        否则淘汰后 delta 恒 0 → 全局网速永远是 0。
        """
        now = time.time()
        delta = 0
        with self._lock:
            n = int(n)
            prev = self._seen.get(tid)
            delta = n if prev is None else max(0, n - prev)
            if prev is None or n > prev:
                self._seen[tid] = n
            task = self._tasks.get(tid)
            if task is not None:
                if delta:
                    task["done"] += delta
                task["updated"] = now
                task["samples"].append((now, task["done"]))
                self._trim(task["samples"], now)
            self._total_add(direction, delta, now)

    def set_total(self, tid, total: int):
        """补正任务总量（上传时按落盘后的真实大小校准，避免显示 0 B）。"""
        if not total:
            return
        with self._lock:
            task = self._tasks.get(tid)
            if task is not None:
                task["total"] = int(total)

    def finish(self, tid, ok: bool = True, note: str = ""):
        with self._lock:
            task = self._tasks.get(tid)
            if task is None:
                return
            task["state"] = "done" if ok else "failed"
            task["note"] = note
            task["updated"] = time.time()
            self._seen.pop(tid, None)
            # 秒传 / 只补传若干片等情况：直接标满，不要停在 37%
            if ok and task["total"]:
                task["done"] = task["total"]

    def clear_finished(self, scope: str | None = None) -> int:
        """清掉已完成/失败/已取消的任务，返回清掉的条数。

        scope 传 "normal" / "backup" 时只清该窗口的任务。
        """
        with self._lock:
            keep = []
            removed = 0
            for tid in self._order:
                task = self._tasks.get(tid)
                if task is None:
                    continue
                if scope:
                    task_scope = task.get("scope") or classify_transfer_scope(
                        task.get("path", ""))
                    if task_scope != scope:
                        keep.append(tid)
                        continue
                if task["state"] in ("done", "failed", "cancelled"):
                    self._tasks.pop(tid, None)
                    self._seen.pop(tid, None)
                    removed += 1
                else:
                    keep.append(tid)
            self._order = keep
            return removed

    # ---- 读取（界面轮询） ----
    def snapshot(self) -> dict:
        now = time.time()
        with self._lock:
            for d in ("up", "down"):
                self._trim(self._samples[d], now)
            up_speed = self._speed(self._samples["up"], now, self._last_ts("up"))
            down_speed = self._speed(self._samples["down"], now, self._last_ts("down"))
            rows = []
            for tid in list(self._order):
                task = self._tasks.get(tid)
                if task is None:
                    continue
                if (task["state"] == "active" and task["kind"] == "下载"
                        and now - task["updated"] > self.IDLE):
                    task["state"] = "done" if task["done"] else "cancelled"
                self._trim(task["samples"], now)
                total = task["total"]
                done = min(task["done"], total) if total else task["done"]
                rows.append({
                    "id": task["id"],
                    "kind": task["kind"],
                    "name": task["name"],
                    "path": task["path"],
                    "total": total,
                    "done": done,
                    "percent": (100.0 * done / total) if total else 0.0,
                    "speed": (self._speed(task["samples"], now, task["updated"])
                              if task["state"] == "active" else 0.0),
                    "state": task["state"],
                    "scope": task.get("scope") or classify_transfer_scope(task["path"]),
                    "note": task.get("note", ""),
                })
            rows.sort(key=lambda r: (self._ORDER.get(r["state"], 9), r["id"]))
            summary = self._summary(rows)
            # 按窗口分组的汇总：normal = 平常上传，backup = 监控备份上传
            summaries = {}
            for scope in ("normal", "backup"):
                summaries[scope] = self._summary(
                    [r for r in rows if r["scope"] == scope])
            return {"up": up_speed, "down": down_speed, "rows": rows,
                    "summary": summary, "summaries": summaries,
                    "month": month_stats()}

    def _summary(self, rows):
        total = done = 0
        speed = 0.0
        counts = {"queued": 0, "active": 0, "paused": 0, "failed": 0, "done": 0, "cancelled": 0}
        for row in rows:
            counts[row["state"]] = counts.get(row["state"], 0) + 1
            if row["state"] in ("queued", "active", "paused"):
                total += row["total"]
                done += row["done"]
            elif row["state"] == "done":
                total += row["total"]
                done += row["total"]
            if row["state"] == "active":
                speed += row["speed"]
        pending = counts["queued"] + counts["active"] + counts["paused"]
        remain = max(0, total - done)
        eta = (remain / speed) if speed > 0 else None
        return {
            "total": total, "done": done,
            "percent": (100.0 * done / total) if total else 0.0,
            "speed": speed, "eta": eta, "remain": remain,
            "pending": pending, "counts": counts,
        }

    # ---- 内部 ----
    def _drop_extra_rows(self):
        """超过 MAX_ROWS 时优先丢弃最早的已完成任务。"""
        while len(self._order) > self.MAX_ROWS:
            victim = None
            for tid in self._order:
                task = self._tasks.get(tid)
                if task and task["state"] in ("done", "failed", "cancelled"):
                    victim = tid
                    break
            if victim is None:
                # 全是排队/上传中的任务：宁可暂时超出上限，也不能把正在传的行丢掉
                break
            self._tasks.pop(victim, None)
            self._order.remove(victim)

    def _total_add(self, direction, n, now):
        if not n:
            return
        self._totals[direction] = self._totals.get(direction, 0) + n
        bump_month_stats(direction, n)
        samples = self._samples.setdefault(direction, deque())
        samples.append((now, self._totals[direction]))
        self._trim(samples, now)

    def _last_ts(self, direction):
        samples = self._samples.get(direction) or ()
        return samples[-1][0] if samples else 0.0

    def _trim(self, samples, now):
        while samples and now - samples[0][0] > self.WINDOW:
            samples.popleft()

    @staticmethod
    def _speed(samples, now, last_ts):
        if len(samples) < 2 or not last_ts or now - last_ts > 3.0:
            return 0.0
        (t0, b0), (t1, b1) = samples[0], samples[-1]
        dt = t1 - t0
        if dt <= 0.05:
            return 0.0
        return max(0.0, (b1 - b0) / dt)


class BlockCache:
    """单文件只读块缓存（进程级共享，按 file_id+size 键控）。

    读盘策略（NAS 级）：
    - 首次/随机访问只取所需块，不浪费带宽（如 Explorer 读 MP3 标签只需 512KB）
    - 检测到顺序读后，同步窗口指数放大（最高 8MB），顺序复制越读越快
    - 每个文件一条后台预取线程（不再线程风暴），在途下载去重（不重复下载）
    - 下载失败自愈：等待方接管重下，不会卡死
    """

    def __init__(self, fs, file_id: str, size: int, temp_path: str, name: str = ""):
        self.fs = fs
        self.file_id = file_id
        self.size = size
        self.temp_path = temp_path
        self.name = name or str(file_id)
        self.dl_tid = None               # 下载任务在首次取块时才登记（避免空任务）
        self.blocks = {}                 # block_idx -> True(已下载)
        self.inflight = {}               # 起始块号 -> threading.Event（在途下载）
        self.inflight_n = {}             # 起始块号 -> 片数
        self.url_box = {}                # 下载直链缓存（过期自动重取）
        self.lock = threading.RLock()
        self.last_access = time.time()
        self.dead = False                # 被淘汰后置位，预取线程自动退出
        # 顺序访问检测
        self._seq_last_end = None
        self._seq_hits = 0
        self._window = 1                 # 当前同步拉取窗口（块数）
        # 后台预取线程（每文件单线程）
        self._pf_thread = None
        self._pf_next = None
        self._pf_wake = threading.Event()

    def _nblocks(self):
        return max(1, (self.size + BLOCK_SIZE - 1) // BLOCK_SIZE)

    # ---- 顺序模式识别：返回本次应额外同步预取的块数 ----
    def advance_window(self, first_idx, last_idx):
        with self.lock:
            if self._seq_last_end is not None and first_idx == self._seq_last_end + 1:
                self._seq_hits += 1
                self._window = min(MAX_WINDOW_BLOCKS, max(2, self._window * 2))
            else:
                self._seq_hits = 0
                self._window = 1
            self._seq_last_end = last_idx
            return self._window - 1 if self._seq_hits >= 1 else 0

    # ---- 在途管理 ----
    def _inflight_covering(self, idx):
        for s, ev in self.inflight.items():
            if s <= idx < s + self.inflight_n.get(s, 1):
                return ev
        return None

    def _wait_inflight(self, idx):
        """若 idx 在途则等待；返回 True 表示已就绪，False 表示无在途/失败需接管。"""
        while True:
            with self.lock:
                if self.blocks.get(idx):
                    return True
                ev = self._inflight_covering(idx)
            if ev is None:
                return False
            ev.wait(timeout=120)   # 防御性超时：超时后接管重下
            with self.lock:
                if self.blocks.get(idx):
                    return True
                if self._inflight_covering(idx) is None:
                    return False

    def ensure_blocks(self, first_idx, last_idx, extra, client):
        """确保 [first..last+extra] 可读（同步）；分段下载缺失块。"""
        n_total = self._nblocks()
        fetch_end = min(last_idx + max(0, extra), n_total - 1)
        retries = 0
        idx = first_idx
        while idx <= fetch_end:
            if self.blocks.get(idx):
                idx += 1
                continue
            if self._wait_inflight(idx):
                idx += 1
                continue
            # 找从 idx 开始的连续缺失段
            end = idx
            while end < fetch_end:
                nxt = end + 1
                with self.lock:
                    if self.blocks.get(nxt) or self._inflight_covering(nxt) is not None:
                        break
                end = nxt
            done_by_self = self._download_range(idx, end, client)
            if done_by_self:
                idx = end + 1
                continue
            # 被并发方接管：等它完成后前进；若对方失败则本线程重试（限量）
            if not self._wait_inflight(idx):
                retries += 1
                if retries >= 4:
                    raise Yun139Error("DL", f"块 {idx} 下载重试次数用尽")
                continue
            idx = end + 1

    def _download_range(self, a, b, client):
        """下载 [a..b] 块写入临时镜像。原子登记在途防重复；返回是否由本线程完成。"""
        ev = threading.Event()
        with self.lock:
            if self.blocks.get(a) or self._inflight_covering(a) is not None:
                return False          # 别人先做了/正在做
            self.inflight[a] = ev
            self.inflight_n[a] = b - a + 1
        try:
            start = a * BLOCK_SIZE
            length = min((b - a + 1) * BLOCK_SIZE, self.size - start)
            url = self.url_box.get("url")
            if not url:
                url = client.get_download_url(self.file_id)
                self.url_box["url"] = url
            try:
                data = client.download_range(url, start, length)
            except Exception:
                # 下载直链过期或网络抖动：刷新直链重试一次
                self.url_box.pop("url", None)
                url = client.get_download_url(self.file_id)
                self.url_box["url"] = url
                data = client.download_range(url, start, length)
            # 实时进度：按实际收到的字节累计（界面按 file 维度显示百分比与瞬时速度）
            board = getattr(self.fs, "transfers", None)
            if board is not None:
                if self.dl_tid is None:
                    self.dl_tid = board.begin("下载", self.name, self.size)
                board.add(self.dl_tid, len(data), "down")
            os.makedirs(os.path.dirname(self.temp_path), exist_ok=True)
            with open(self.temp_path, "r+b" if os.path.exists(self.temp_path) else "w+b") as fh:
                fh.seek(start)
                fh.write(data)
            with self.lock:
                got = (len(data) + BLOCK_SIZE - 1) // BLOCK_SIZE
                for k in range(a, a + got):
                    self.blocks[k] = True
            return True
        finally:
            with self.lock:
                self.inflight.pop(a, None)
                self.inflight_n.pop(a, None)
            ev.set()

    # ---- 后台预取（每文件单线程，空闲 30s 自动退出） ----
    def request_prefetch(self, start_idx, client):
        with self.lock:
            if self.dead:
                return
            self._pf_next = start_idx if self._pf_next is None else min(self._pf_next, start_idx)
            self._pf_wake.set()
            if self._pf_thread is None or not self._pf_thread.is_alive():
                self._pf_thread = threading.Thread(
                    target=self._pf_worker, args=(client,), daemon=True,
                    name=f"pf-{str(self.file_id)[-6:]}")
                self._pf_thread.start()

    def _pf_worker(self, client):
        while not self.dead:
            with self.lock:
                idx = self._pf_next
                self._pf_next = None
                self._pf_wake.clear()
            if idx is None:
                if not self._pf_wake.wait(timeout=30):
                    return                      # 空闲退出（下次访问重新拉起）
                with self.lock:
                    idx = self._pf_next
                    self._pf_next = None
                    self._pf_wake.clear()
                    if idx is None:
                        continue
            try:
                n_total = self._nblocks()
                end = min(idx + max(2, self._window * 2) - 1, n_total - 1)  # 预取窗口=同步窗口2倍
                while idx <= end and not self.dead:
                    if self.blocks.get(idx):
                        idx += 1
                        continue
                    if self._wait_inflight(idx):
                        idx += 1
                        continue
                    seg_end = idx
                    while seg_end < end:
                        nxt = seg_end + 1
                        with self.lock:
                            if self.blocks.get(nxt) or self._inflight_covering(nxt) is not None:
                                break
                        seg_end = nxt
                    self._download_range(idx, seg_end, client)
                    idx += 1
            except Exception as exc:
                log.debug("prefetch %s@%s: %s", self.file_id, idx, exc)
                return


class Cloud139Operations(BaseFileSystemOperations):
    def __init__(self, client: Yun139Client, label: str, temp_dir: str, status_cb=None, alert_cb=None):
        super().__init__()
        self.client = client
        self.label = label[:31]
        self.temp_dir = temp_dir
        self.status_cb = status_cb or (lambda msg: None)
        self.alert_cb = alert_cb          # 关键失败弹窗通知（如上传最终失败）
        os.makedirs(temp_dir, exist_ok=True)

        self.sd = SecurityDescriptor.from_string(SD_STRING)

        root = Entry("/", "\\", True)
        root.file_id = "/"
        self._root = root

        # 目录缓存：norm_path -> {"items": {name: Entry}, "ts": float}
        self._dirs = {}
        # 路径 -> Entry 的映射（含目录），与 _dirs 同步
        self._entries = {"\\": root}
        # 负缓存：path -> ts
        self._neg = {}
        self._cache_lock = threading.RLock()

        # 只读块缓存：file_id -> BlockCache
        self._bcache = {}
        self._bcache_lock = threading.Lock()

        # 打开句柄：handle_id -> OpenFileContext
        self._opens = {}

        # 上传队列
        self._upload_pool = ThreadPoolExecutor(max_workers=UPLOAD_WORKERS, thread_name_prefix="up")
        self._net_pool = ThreadPoolExecutor(max_workers=16, thread_name_prefix="cfs-net")
        self._upload_paused = set()          # 用户暂停的路径
        self._upload_tid = {}                # 路径 -> 传输面板任务 id
        self._upload_q = deque()             # 等待上传的路径（FIFO）
        self._upload_q_set = set()
        self._upload_active = 0              # 当前跑着的上传线程数
        self._upload_active_set = set()      # 正在被 worker 处理的路径
        self._upload_q_lock = threading.Lock()
        self._uploading = set()          # 正在上传的 path
        self._upload_cancel = set()      # 要求立即放弃上传的 path（改名/覆盖保存用）
        self._upload_lock = threading.Lock()
        self._upload_latest_temp = {}    # path -> 最新待传 temp（多次保存取最新）
        self._pending_reupload = set()   # 上传中又收到新保存的 path（防静默丢失）
        self._upload_errors = {}         # path -> 重试用尽后的错误（界面轮询展示）
        self._upload_done = {}           # path -> 最近一次成功上传的 fileId
        self._upload_size = {}           # path -> 本次上传的总字节
        self._upload_bytes = {}          # path -> 已上传字节（分片 PUT 实时回调写入）
        self._upload_samples = {}        # path -> [(时间戳, 已传字节)]，算瞬时速度
        self._upload_last_ts = {}        # path -> 最近一次有进度的时间（卡死检测用）
        self._stalled_uploads = {}       # path -> 强制释放并发位的时间（延迟重排）

        self._quota_cache = {"ts": 0.0, "total": 2 * 1024**4, "free": 1024**4}

        # 断点续传日志（崩溃恢复依据）
        # 注意：清扫放到了 recover_pending_uploads() 里，先把「孤儿镜像」认领进
        # journal 再扫，否则还没登记的上传镜像会被当成垃圾删掉（2026-10-28 事故）。
        self.journal = UploadJournal(os.path.join(temp_dir, "upload_queue.json"))

        # 挂载状态
        self.stopping = False
        # 暂存镜像看门狗：兜住「close 没调度 / 进程被杀 / 卸载中途」丢文件
        self._watchdog_stop = threading.Event()
        self._watchdog_thread = None
        # 暂存镜像缓存配额：挂载期间每 10 分钟核一次，超限按最久未访问淘汰
        self._cache_stop = threading.Event()
        self._cache_thread = None
        # 每日健康日志：每小时一行，长跑时看内存/线程/未完成上传的趋势
        self._health_stop = threading.Event()
        self._health_thread = None
        # 本进程累计的上传成功/失败次数（健康日志用；不持久化，重启归零）
        self._stat_ok = 0
        self._stat_fail = 0

        # 网络异常提示去重（避免刷屏）
        self._warned = {}

        # 实时传输统计（界面轮询：上传/下载/编辑保存的进度与网速）
        self.transfers = TransferBoard()

    # ---------- 网络调用限时 ----------
    def _net_call(self, fn, deadline, what):
        """在复用的有界线程池中执行网络调用；超时仅取消等待并释放调用方，不再无限堆线程。"""
        if self.stopping:
            raise NetTimeout(what, deadline)
        try:
            fut = self._net_pool.submit(fn)
        except RuntimeError as exc:
            raise NetTimeout(what, deadline) from exc
        try:
            return fut.result(timeout=max(0.1, deadline))
        except FutureTimeoutError:
            fut.cancel()
            raise NetTimeout(what, deadline)
        except BaseException:
            raise

    def _list_dir(self, target_id, deadline, sink):
        """调用具体网盘客户端的 list_dir（兼容不支持 deadline/sink 的实现）。"""
        try:
            return self.client.list_dir(target_id, deadline=deadline, sink=sink)
        except TypeError:
            return self.client.list_dir(target_id)

    def _warn_once(self, key: str, msg: str, gap: float = 60.0, alert: bool = True):
        """同类网络异常在 ``gap`` 秒内只提示一次。"""
        now = time.time()
        with self._cache_lock:
            if now - self._warned.get(key, 0.0) < gap:
                return
            self._warned[key] = now
        self._status("注意：" + msg)
        if alert and self.alert_cb:
            try:
                self.alert_cb(msg)
            except Exception:
                pass

    # ---------- 状态回调 ----------
    def _status(self, msg):
        try:
            self.status_cb(msg)
        except Exception:
            pass

    def _alert(self, msg):
        try:
            self.alert_cb(msg)
        except Exception:
            pass

    # ---------- 路径工具 ----------

    @staticmethod
    def _norm(path: str) -> str:
        p = path.replace("/", "\\")
        if not p.startswith("\\"):
            p = "\\" + p
        while "\\\\" in p:
            p = p.replace("\\\\", "\\")
        if len(p) > 1 and p.endswith("\\"):
            p = p.rstrip("\\")
        return p if p else "\\"

    @staticmethod
    def _parent(path: str) -> str:
        p = Cloud139Operations._norm(path)
        if p == "\\":
            return "\\"
        i = p.rfind("\\")
        return p[:i] if i > 0 else "\\"

    @staticmethod
    def _basename(path: str) -> str:
        p = Cloud139Operations._norm(path)
        if p == "\\":
            return ""
        return p.rsplit("\\", 1)[1]

    def _new_temp_path(self, path: str) -> str:
        safe = "".join(c if c.isalnum() or c in "._- " else "_" for c in path.strip("\\"))
        return os.path.join(self.temp_dir, f"{int(time.time()*1000)}_{safe[:80]}")

    def _local_space_ok(self, need: int = 0) -> bool:
        """本地剩余空间是否还够写（need = 预计还要写入的字节数）。

        盘满时 WinFsp 回调只会上报 STATUS_UNEXPECTED_IO_ERROR，用户看到的是
        「I/O 错误」而不是「磁盘空间不足」，7×24 场景下根本不知道该清盘。
        """
        free = free_bytes(self.temp_dir)
        if free < 0:
            return True                      # 查不到就别拦，不能因查询失败挡住正常业务
        return free - max(0, int(need)) >= min_free_bytes()

    # ---------- 目录缓存 ----------

    def _invalidate(self, path: str, children: bool = True):
        with self._cache_lock:
            path = self._norm(path)
            self._dirs.pop(path, None)
            self._neg.pop(path, None)
            if children:
                for k in [k for k in self._entries if k.startswith(path + "\\")]:
                    self._entries.pop(k, None)
                for k in [k for k in self._dirs if k.startswith(path + "\\")]:
                    self._dirs.pop(k, None)
        self._status("缓存已刷新: " + path)

    def _dirs_trim_locked(self):
        """目录缓存 LRU 上限：只淘汰 _dirs，绝不动 _entries。

        为什么不能连 _entries 一起删：_entries 是路径→Entry 的全量索引，正在
        被打开的文件/目录（以及 _lookup 的父缓存判断）都靠它；删掉会让资源管理器
        看到空目录、甚至「文件不存在」。目录条目被淘汰后下次访问会重新列目录，
        _entries 里的旧条目最多多留一会儿，不影响正确性。调用方须持 _cache_lock。
        """
        excess = len(self._dirs) - DIR_CACHE_MAX
        if excess <= 0:
            return
        # 按「最近访问时间」淘汰；老格式条目没有 at 就退回 ts
        old = sorted(self._dirs.items(),
                     key=lambda kv: (kv[1].get("at") or kv[1].get("ts") or 0.0))
        for path, _meta in old[:excess]:
            self._dirs.pop(path, None)
        # 常态是「每访问一个新目录淘汰 1 个」，别让 INFO 日志被刷屏
        if excess >= 50:
            log.info("dir cache trimmed: -%d (now %d)", excess, len(self._dirs))
        else:
            log.debug("dir cache trimmed: -%d (now %d)", excess, len(self._dirs))

    def _entries_trim_locked(self):
        """_entries 容量保护：只在超 ENTRIES_MAX 时淘汰最久未访问且未被引用的非根条目。"""
        excess = len(self._entries) - ENTRIES_MAX
        if excess <= 0:
            return
        protected = {"\\"}

        def _protect_with_ancestors(path: str):
            p = self._norm(path)
            if not p:
                return
            protected.add(p)
            parts = [x for x in p.split("\\") if x]
            acc = ""
            for part in parts:
                acc = acc + "\\" + part
                protected.add(acc)

        try:
            for ctx in list(self._opens.values()):
                if getattr(ctx, "path", None):
                    _protect_with_ancestors(ctx.path)
        except Exception:
            pass
        try:
            with self._upload_lock:
                refs = list(self._uploading) + list(self._upload_latest_temp.keys()) + list(self._pending_reupload)
                refs += list(self._upload_q_set) + list(self._upload_paused)
            for ref in refs:
                if ref:
                    _protect_with_ancestors(ref)
        except Exception:
            pass
        candidates = []
        now = time.time()
        for path, ent in list(self._entries.items()):
            if path == "\\" or path in protected:
                continue
            if getattr(ent, "local_only", False) or getattr(ent, "file_id", None) is None:
                continue
            candidates.append((getattr(ent, "last_access", None) or getattr(ent, "mtime", None) or now, path))
        candidates.sort(key=lambda x: x[0])
        removed = 0
        for _ts, path in candidates[:excess]:
            if self._entries.pop(path, None) is not None:
                removed += 1
        if removed:
            log.debug("entry cache trimmed: -%d (now %d)", removed, len(self._entries))

    def _neg_trim_locked(self, now: float | None = None):
        """负缓存过期清理 + 容量上限保护（调用方须持 _cache_lock）。"""
        now = time.time() if now is None else now
        stale = [k for k, v in list(self._neg.items()) if now - float(v or 0.0) > NEG_CLEAN_AGE]
        for k in stale:
            self._neg.pop(k, None)
        excess = len(self._neg) - NEG_MAX
        if excess > 0:
            old = sorted(self._neg.items(), key=lambda kv: float(kv[1] or 0.0))
            for k, _v in old[:excess]:
                self._neg.pop(k, None)

    def _trim_caches(self, now: float | None = None):
        with self._cache_lock:
            self._entries_trim_locked()
            self._neg_trim_locked(now)

    def _refresh_dir(self, dir_path: str, deadline: float = None, strict: bool = False):
        """从云端刷新目录列表并重建该层缓存。

        注意：必须用「该目录自己」的 fileId 去列云端（此前误用父目录 fileId，
        导致每个文件夹显示的都是父目录内容——跨目录串扰 Bug）。

        ``strict=True``（挂载前预热用）遇到网络超时直接抛出，让挂载失败并提示；
        否则降级为「旧缓存 / 空目录」，保证资源管理器立刻拿到结果而不是转圈卡死。
        """
        deadline = NET_DEADLINE if deadline is None else deadline
        dir_path = self._norm(dir_path)
        if dir_path == "\\":
            target_id = "/"
        else:
            entry = self._entries.get(dir_path)
            if entry is None:
                # 本目录 Entry 尚未登记：先向上刷新父链（根必达，深度有界）
                self._refresh_dir(self._parent(dir_path))
                entry = self._entries.get(dir_path)
                if entry is None:
                    raise NTStatusObjectNameNotFound()
            if entry.file_id is None:
                # 本地未上传目录，空列表
                with self._cache_lock:
                    now = time.time()
                    self._dirs[dir_path] = {"items": {}, "ts": now, "at": now}
                    self._dirs_trim_locked()
                return
            target_id = entry.file_id
        # 大文件夹要翻十几页，逐页把结果塞进 sink：即使整体超时也能拿回已取到的部分，
        # 不至于让用户看到一个空文件夹。
        sink = []
        partial = False
        try:
            items = self._net_call(
                lambda: self._list_dir(target_id, deadline, sink), deadline + 4.0, "列目录")
        except NetTimeout:
            if strict:
                raise
            items = list(sink)
            partial = True
            if not items:
                with self._cache_lock:
                    stale = self._dirs.get(dir_path)
                    if stale is not None:
                        stale["ts"] = time.time()      # 续命，避免每次访问都再等一轮超时
                        count = len(stale["items"])
                    else:
                        # 空目录缓存只留 3 秒：用户重新打开就能立刻再试，
                        # 又不至于让资源管理器自动刷新时疯狂重试
                        now = time.time()
                        self._dirs[dir_path] = {"items": {},
                                                "ts": now - (DIR_TTL - 3), "at": now}
                        self._dirs_trim_locked()
                        count = 0
                self._warn_once(
                    f"list:{dir_path}",
                    f"暂时没取到目录内容（网络较慢）：{dir_path}\n"
                    f"已显示 {count} 项缓存，稍后重新打开这个文件夹即可刷新",
                )
                return
            self._warn_once(
                f"listp:{dir_path}",
                f"文件夹较大、网络较慢：{dir_path} 先显示已取到的 {len(items)} 项，"
                f"再次打开会继续加载",
                alert=False,
            )
        mapping = {}
        for it in items:
            eid = it.get("fileId")
            ename = it.get("name")
            is_dir = it.get("type") == "folder"
            size = it.get("size") or 0
            mt = self._parse_cloud_time(it.get("updatedAt"))
            ct = self._parse_cloud_time(it.get("createdAt"))
            child_path = ("" if dir_path == "\\" else dir_path) + "\\" + ename
            entry = Entry(eid, ename, is_dir, size, mt, ct)
            mapping[ename] = entry
            self._entries[child_path] = entry
        with self._cache_lock:
            # 保留尚未上传完成的本地条目（从 _entries 读，_invalidate 清掉 _dirs 后仍有效）
            prefix = dir_path if dir_path == "\\" else dir_path + "\\"
            for k, pe in list(self._entries.items()):
                if not k.startswith(prefix):
                    continue
                rest = k[len(prefix):]
                if not rest or "\\" in rest:
                    continue
                if (pe.local_only or pe.file_id is None) and pe.name not in mapping:
                    mapping[pe.name] = pe
            now = time.time()
            self._dirs[dir_path] = {"items": mapping, "ts": now, "at": now}
            self._dirs_trim_locked()
            self._neg = {k: v for k, v in self._neg.items() if not k.startswith(dir_path)}
            self._entries_trim_locked()
            self._neg_trim_locked(now)
        self._status(f"已载入 {dir_path}（{len(mapping)} 项"
                     + ("，部分" if partial else "") + "）")

    @staticmethod
    def _parse_cloud_time(s):
        if not s:
            return None
        try:
            dt = datetime.fromisoformat(s)
            return dt.timestamp()
        except ValueError:
            pass
        try:
            dt = datetime.strptime(s[:19].replace("T", " "), "%Y-%m-%d %H:%M:%S")
            return dt.timestamp()
        except ValueError:
            return None

    def _get_dir_items(self, dir_path: str) -> dict:
        dir_path = self._norm(dir_path)
        now = time.time()
        with self._cache_lock:
            cached = self._dirs.get(dir_path)
            if cached:
                fresh = now - cached.get("ts", 0.0) < DIR_TTL
                # 300 秒没被访问过的目录当没有：长跑时既省内存，也顺手拿到最新列表
                alive = now - (cached.get("at") or cached.get("ts") or 0.0) < DIR_MAX_AGE
                if fresh and alive:
                    cached["at"] = now
                    return cached["items"]
        self._refresh_dir(dir_path)
        with self._cache_lock:
            meta = self._dirs.get(dir_path)
            if meta is None:
                return {}
            meta["at"] = time.time()
            return meta["items"]

    def prewarm(self, deadline: float = PREWARM_DEADLINE):
        """挂载前先把根目录拉进缓存。

        这一步发生在「卷创建之前」：网络慢或超时只会导致挂载失败并给出提示，
        绝不会留下一个系统可见、一打开就卡住的空卷。预热成功后资源管理器第一次
        打开盘符直接命中缓存，不会触发任何网络等待。
        """
        start = time.time()
        self._status("预热根目录…")
        self._refresh_dir("\\", deadline=deadline, strict=True)
        with self._cache_lock:
            count = len(self._dirs.get("\\", {}).get("items", {}))
        self._status(f"根目录就绪（{count} 项，{time.time() - start:.1f}s）")
        return count

    @staticmethod
    def _ci_get(d: dict, key: str):
        """大小写不敏感取值（Windows 语义：FS 名称不区分大小写）。"""
        v = d.get(key)
        if v is not None:
            return v
        low = key.lower()
        for k, val in d.items():
            if k.lower() == low:
                return val
        return None

    def _canon(self, path: str) -> str:
        """把查询路径归一到已存在条目的存储大小写（防止缓存键大小写漂移）。"""
        with self._cache_lock:
            if path in self._entries:
                return path
            low = path.lower()
            for k in self._entries:
                if k.lower() == low:
                    return k
        return path

    def _lookup(self, path: str, allow_refresh=True) -> Entry:
        path = self._norm(path)
        if path == "\\":
            return self._root
        with self._cache_lock:
            e = self._ci_get(self._entries, path)
            if e is not None:
                e.last_access = time.time()
                # 若父目录缓存新鲜则直接信任（负缓存不得遮蔽已存在条目）
                cached = self._dirs.get(self._parent(path))
                if cached and time.time() - cached["ts"] < DIR_TTL:
                    return e
            else:
                neg = self._ci_get(self._neg, path)
                if neg is not None and time.time() - neg < NEG_TTL:
                    raise NTStatusObjectNameNotFound()
        if not allow_refresh:
            raise NTStatusObjectNameNotFound()
        parent_items = self._get_dir_items(self._parent(path))
        with self._cache_lock:
            e = self._ci_get(self._entries, path) or self._ci_get(parent_items, self._basename(path))
            if e is None:
                now = time.time()
                self._neg[path] = now
                self._neg_trim_locked(now)
                raise NTStatusObjectNameNotFound()
            e.last_access = time.time()
            return e

    # ---------- WinFsp 操作 ----------

    def get_volume_info(self):
        now = time.time()
        if now - self._quota_cache["ts"] > 60:
            try:
                # 容量查询同样在派发线程上跑，必须限时；失败就继续用缓存值，
                # 不能让「打开此电脑」因为查询容量而整体卡住。
                q = self._net_call(self.client.quota, QUOTA_DEADLINE, "容量查询")
                total = q.get("totalSize")
                free = q.get("freeSize")
                if total:
                    self._quota_cache.update({"total": int(total), "free": int(free or 0), "ts": now})
            except NetTimeout:
                self._quota_cache["ts"] = now - 50
                self._warn_once("quota", "容量查询超时，暂显示上次的容量数据", alert=False)
            except Exception as exc:
                log.warning("quota: %s", exc)
                self._quota_cache["ts"] = now - 50
        free = self._quota_cache["free"]
        # 平时显示云盘真实余量（否则「共 33TB / 可用 143GB」会让资源管理器画成红色告警条）；
        # 只有本地镜像盘快满时才改用本地余量，提醒用户清理，真正写不下时 write() 会返回 DISK_FULL。
        local_free = free_bytes(self.temp_dir)
        if 0 <= local_free < VOLUME_LOW_WATER:
            free = min(free, local_free)
        return {
            "total_size": self._quota_cache["total"],
            "free_size": free,
            "volume_label": self.label,
        }

    def get_security_by_name(self, file_name):
        try:
            entry = self._lookup(file_name)
        except NTStatusObjectNameNotFound:
            raise
        return (int(entry.file_info()["file_attributes"]), self.sd.handle, self.sd.size)

    def get_security(self, file_context):
        return (self.sd.handle, self.sd.size)

    def set_security(self, file_context, security_information, modification_descriptor):
        pass  # 忽略 ACL 修改

    def open(self, file_name, create_options, granted_access):
        path = self._canon(self._norm(file_name))   # 归一大小写：Windows 可能用不同大小写查询
        entry = self._lookup(path)
        if entry.is_dir and (create_options & CREATE_FILE_CREATE_OPTIONS.FILE_NON_DIRECTORY_FILE):
            raise NTStatusAccessDenied()
        writable = bool(granted_access & 0x6)  # FILE_WRITE_DATA|FILE_APPEND_DATA
        ctx = OpenFileContext(self, path, Entry(entry.file_id, entry.name, entry.is_dir,
                                                entry.size, entry.mtime, entry.ctime), writable)
        self._opens[ctx.handle_id] = ctx
        self._status(f"打开: {path}" + ("（可写）" if writable else ""))
        return ctx

    def create(self, file_name, create_options, granted_access, file_attributes,
               security_descriptor, allocation_size):
        path = self._norm(file_name)
        parent_path = self._parent(path)
        name = self._basename(path)
        if not name:
            raise NTStatusAccessDenied()
        # 重名检查：已存在则报冲突
        if self._entry_exists(path):
            raise NTStatusObjectNameCollision()
        is_dir = bool(create_options & CREATE_FILE_CREATE_OPTIONS.FILE_DIRECTORY_FILE)
        if not is_dir and not self._local_space_ok():
            # 新建文件（粘贴/另存/下载）一开始就拦，别等写了几百 MB 才报 IO 错误
            raise NTStatusDiskFull()
        now = time.time()
        if is_dir:
            parent = self._lookup(parent_path)
            if parent.file_id is None:
                raise NTStatusAccessDenied()  # 不能在未上传目录下建目录
            try:
                fid = self.client.create_folder(parent.file_id, name)
            except Yun139Error as exc:
                if "exist" in str(exc).lower() or exc.code == "000030020":
                    raise NTStatusObjectNameCollision()
                raise
            entry = Entry(fid, name, True, 0, now, now)
        else:
            entry = Entry(None, name, False, 0, now, now, local_only=True)
        with self._cache_lock:
            self._entries[path] = entry
            self._neg.pop(path, None)   # 新建即存在：清除历史负缓存
            self._dirs.get(parent_path, {}).setdefault("items", {})[name] = entry
            self._entries_trim_locked()
        ctx = OpenFileContext(self, path, Entry(entry.file_id, name, is_dir, 0, now, now, entry.local_only),
                              writable=True)
        if not is_dir:
            ctx.dirty = True  # 新文件需要上传
        self._opens[ctx.handle_id] = ctx
        self._status(f"新建: {path}" + ("（目录）" if is_dir else ""))
        return ctx

    def _entry_exists(self, path: str) -> bool:
        try:
            self._lookup(path)
            return True
        except NTStatusObjectNameNotFound:
            return False

    def get_file_info(self, file_context):
        ctx = file_context
        if (not ctx.entry.is_dir) and ctx.entry.file_id is None:
            # 新建未上传完成：以本地镜像的真实大小为准（云端此时还是 0/不存在）
            local = self._pending_local(ctx)
            if local:
                try:
                    size = os.path.getsize(local)
                except OSError:
                    size = ctx.entry.size
                info = ctx.entry.file_info()
                info["file_size"] = size
                info["allocation_size"] = (size + 4095) // 4096 * 4096
                return info
        if ctx.writable and not ctx.entry.is_dir:
            # 本地状态优先（写句柄期间本地大小可能领先云端）
            try:
                size = os.path.getsize(ctx.temp_path) if ctx.temp_path and os.path.exists(ctx.temp_path) else ctx.entry.size
            except OSError:
                size = ctx.entry.size
            info = ctx.entry.file_info()
            info["file_size"] = size
            info["allocation_size"] = (size + 4095) // 4096 * 4096 if not ctx.entry.is_dir else 0
            return info
        return ctx.entry.file_info()

    def set_file_size(self, file_context, new_size, set_allocation_size):
        ctx = file_context
        if ctx.entry.is_dir:
            raise NTStatusAccessDenied()
        if not ctx.writable:
            raise NTStatusAccessDenied()
        self._ensure_writable_temp(ctx)
        fh = ctx.temp_fh()
        cur = os.path.getsize(ctx.temp_path) if os.path.exists(ctx.temp_path) else 0
        if new_size < cur:
            fh.truncate(new_size)
        elif new_size > cur:
            fh.seek(new_size - 1)
            fh.write(b"\0")
        fh.flush()
        ctx.dirty = True
        ctx.entry.size = new_size
        # 同步共享条目（含截断变小的场景）
        try:
            with self._cache_lock:
                se = self._ci_get(self._entries, ctx.path)
                if se is not None and not se.is_dir:
                    se.size = new_size
        except Exception:
            pass

    def overwrite(self, file_context, file_attributes, replace_file_attributes, allocation_size):
        ctx = file_context
        if ctx.entry.is_dir or not ctx.writable:
            raise NTStatusAccessDenied()
        # 截断到 0（FILE_OVERWRITE）
        fh = ctx.temp_fh()
        fh.seek(0)
        fh.truncate(0)
        ctx.dirty = True

    def _live_mirror(self, path):
        """这个路径当前有没有「正在上传的本地镜像」（登记表 / 续传日志里的暂存文件）。

        覆盖保存（记事本、Word、剪映保存工程）时，旧云端副本会在上传收尾阶段被
        丢进回收站、新 file_id 还没回填。这段窗口里任何读都必须走本地镜像，
        否则 getDownloadUrl 会报「资源不存在」——2026-10-30 实测踩到。
        """
        p = self._canon(self._norm(path))
        low = p.lower()
        cands = []
        with self._upload_lock:
            cands.append(self._upload_latest_temp.get(p))
            for k, v in self._upload_latest_temp.items():
                if k.lower() == low:
                    cands.append(v)
                    break
        try:
            t = (self.journal.tasks or {}).get(p)
            if t:
                cands.append(t.get("temp"))
        except Exception:
            pass
        for c in cands:
            try:
                if c and os.path.exists(c):
                    return c
            except OSError:
                continue
        # 还开着的写句柄：局域网 SMB 拷进来时远端常常迟迟不发 close，
        # 这段窗口里读必须读这份镜像，否则会拿空 file_id 去下载（报“文件id不允许为空”）。
        try:
            for ctx in list(self._opens.values()):
                if (ctx.path == p and getattr(ctx, "writable", False)
                        and ctx.temp_path and os.path.exists(ctx.temp_path)):
                    return ctx.temp_path
        except Exception:
            pass
        return None

    def _forget_cloud_id(self, path, file_id):
        """旧云端副本被回收站收走：让共享条目和块缓存都别再拿这个 file_id 去下载。"""
        with self._cache_lock:
            e = self._ci_get(self._entries, self._norm(path))
            if e is not None and e.file_id == file_id:
                e.file_id = None
                e.local_only = True
        with self._bcache_lock:
            for k in [k for k in list(self._bcache) if k[0] == file_id]:
                bc = self._bcache.pop(k, None)
                if bc is not None:
                    bc.dead = True
                    bc._pf_wake.set()

    def _pending_local(self, ctx):
        """本地还没传完的文件：返回可直接读取的本地镜像路径，否则 None。

        只对「云端还没有副本」（file_id 为空，即新建后尚未上传完成）的文件生效。
        已在云端有副本的文件仍走块缓存，避免把未同步的编辑内容当成已发布版本。

        候选来源按可靠性排序：上传登记表（大小写不敏感）→ 续传日志 → 句柄自身 temp。
        2026-10-26 实测曾出现「大小/内容对不上」，所以这里宁可多兜几层。
        """
        if ctx.entry.file_id is not None:
            return None
        local = self._live_mirror(ctx.path)
        if local:
            return local
        return ctx.temp_path if ctx.temp_path and os.path.exists(ctx.temp_path) else None

    def read(self, file_context, offset, length):
        ctx = file_context
        if ctx.entry.is_dir:
            raise NTStatusAccessDenied()
        # 只读句柄跟随共享条目：覆盖保存后 file_id 会换成新的，
        # 长命句柄里那份旧 Entry 不刷新的话，就会拿失效 id 去下载。
        if not ctx.writable and not ctx.dirty:
            with self._cache_lock:
                se = self._ci_get(self._entries, ctx.path)
            if se is not None and not se.is_dir:
                if se.file_id != ctx.entry.file_id and (se.file_id or se.size is not None):
                    ctx.entry.file_id = se.file_id
                    ctx.entry.local_only = getattr(se, "local_only", False)
                if se.size is not None:
                    ctx.entry.size = se.size
        size = ctx.entry.size
        local = self._pending_local(ctx)
        if not local and not ctx.writable and not ctx.dirty:
            # 覆盖保存正在上传：云端旧副本可能已被收进回收站，先读本地镜像
            local = self._live_mirror(ctx.path)
        if local:
            try:
                size = os.path.getsize(local)
            except OSError:
                pass
        elif ctx.entry.file_id is None and not ctx.writable and not ctx.dirty:
            # 本地新建、还没传到云端，而且找不到暂存镜像（崩溃/被清扫/换了盘符）。
            # 以前这里只打一行 log 就继续 → 拿空 file_id 去 getDownloadUrl，
            # 服务端报「文件id不允许为空」，异常穿透 WinFsp 并刷 1400+ 行日志。
            log.warning("read: 本地待上传文件未找到镜像 path=%s size=%s temp=%s",
                        ctx.path, size, ctx.temp_path)
            raise NTStatusPendingMirrorMissing()
        if offset >= size:
            raise NTStatusEndOfFile()
        length = min(length, size - offset)
        # 只读句柄走共享块缓存；可写句柄读本地 temp（不存在则先全量镜像下载）
        if ctx.writable or ctx.dirty:
            self._mirror_to_temp(ctx)
            with open(ctx.temp_path, "rb") as fh:
                fh.seek(offset)
                return fh.read(length)
        if local:
            # 新建文件还在上传中：云端根本没有它，去下载只会拿到空内容
            # （2026-10-26 实测：窗口期内 Get-Content 得空串、哈希与源不符且不报错）
            with open(local, "rb") as fh:
                fh.seek(offset)
                return fh.read(length)
        bc = self._get_block_cache(ctx)
        first_idx = offset // BLOCK_SIZE
        last_idx = (offset + length - 1) // BLOCK_SIZE
        extra = bc.advance_window(first_idx, last_idx)   # 顺序读→窗口放大；随机读→收缩
        try:
            bc.ensure_blocks(first_idx, last_idx, extra, self.client)
        except Yun139Error as exc:
            mirror = self._live_mirror(ctx.path) or self._pending_local(ctx)
            if mirror is None:
                log.warning("read: 云端资源不可用且无本地镜像 path=%s err=%s", ctx.path, exc)
                raise NTStatusPendingMirrorMissing() from exc
            log.warning("read: 云端取块失败，改读本地镜像 path=%s err=%s", ctx.path, exc)
            with open(mirror, "rb") as fh:
                fh.seek(offset)
                return fh.read(length)
        if extra > 0 and last_idx + 1 < bc._nblocks():
            bc.request_prefetch(last_idx + 1, self.client)   # 仅顺序读时后台预取（标签类单次小读不预取）
        with open(bc.temp_path, "rb") as fh:
            fh.seek(offset)
            return fh.read(length)

    def _ensure_writable_temp(self, ctx):
        """可写句柄首次落盘前：先镜像云端已有内容（防止空洞/覆盖丢内容）。

        - 云端已有文件：全量镜像到本地 temp（此前仅在 read 时镜像，纯追加会写 出空洞）
        - 本地待上传镜像存在：从它复制快照（上传未完成时再次编辑不丢内容）
        """
        if ctx.temp_path and os.path.exists(ctx.temp_path):
            return
        if ctx.entry.file_id and ctx.entry.size > 0:
            self._mirror_to_temp(ctx)
            return
        with self._upload_lock:
            pending_temp = self._upload_latest_temp.get(ctx.path)
        if pending_temp and os.path.exists(pending_temp):
            try:
                ctx._ensure_temp()
                os.makedirs(os.path.dirname(ctx.temp_path), exist_ok=True)
                shutil.copyfile(pending_temp, ctx.temp_path)
                return
            except OSError:
                pass
        ctx._ensure_temp()
        os.makedirs(os.path.dirname(ctx.temp_path), exist_ok=True)
        open(ctx.temp_path, "ab").close()

    def _sync_shared_size(self, ctx, size):
        """把句柄内的大小同步到共享目录条目。

        否则后续以追加方式打开的句柄会拿到陈旧 EOF（0），
        导致追加内容从文件头覆盖写入（内容错乱）。
        """
        try:
            with self._cache_lock:
                se = self._ci_get(self._entries, ctx.path)
                if se is not None and not se.is_dir:
                    se.size = max(int(se.size or 0), int(size))
        except Exception:
            pass

    def write(self, file_context, buffer, offset, write_to_end_of_file, constrained_io):
        ctx = file_context
        if not ctx.writable:
            raise NTStatusAccessDenied()
        self._ensure_writable_temp(ctx)
        fh = ctx.temp_fh()
        if write_to_end_of_file:
            fh.seek(0, os.SEEK_END)
            offset = fh.tell()
        elif not constrained_io:
            fh.seek(offset)
        else:
            fh.seek(offset)
        try:
            fh.write(bytes(buffer))
            fh.flush()
        except OSError as exc:
            # 28=ENOSPC, 112=ERROR_DISK_FULL；以前会冒到装饰器变成「I/O 错误」，
            # 用户/上层完全看不出是盘满了
            if getattr(exc, "errno", None) in (28, 112) or not self._local_space_ok():
                raise NTStatusDiskFull() from exc
            raise
        ctx.dirty = True
        # 同步本地 entry 尺寸（让后续 get_file_info 正确）
        try:
            ctx.entry.size = max(ctx.entry.size, offset + len(buffer))
        except Exception:
            pass
        # 同步共享条目尺寸（防止后续追加句柄拿到陈旧 EOF 覆盖内容）
        self._sync_shared_size(ctx, ctx.entry.size)
        return len(buffer)

    def flush(self, file_context):
        ctx = file_context
        if ctx.writable and ctx.dirty and ctx.temp_path:
            try:
                with open(ctx.temp_path, "r+b") as fh:
                    fh.flush()
                    os.fsync(fh.fileno())
            except OSError:
                pass
        return None

    def cleanup(self, file_context, file_name, flags):
        ctx = file_context
        FspCleanupDelete = 0x01
        if flags & FspCleanupDelete:
            ctx.deleted = True

    def close(self, file_context):
        ctx = file_context
        self._opens.pop(ctx.handle_id, None)
        ctx.close_fh()
        if ctx.deleted:
            self._do_delete(ctx)
            return
        if ctx.writable and ctx.dirty and not ctx.entry.is_dir:
            self._note_pending_upload(ctx)
            self._schedule_upload(ctx)
        elif ctx.temp_path and not ctx.dirty:
            # 只读句柄临时文件（镜像下载用）清理
            try:
                if ctx.temp_path and os.path.exists(ctx.temp_path):
                    os.remove(ctx.temp_path)
            except OSError:
                pass

    # ---------- 删除 ----------

    def can_delete(self, file_context, file_name):
        ctx = file_context
        if ctx.dirty:
            raise NTStatusAccessDenied()  # 有未上传修改，暂不允许删除
        path = self._canon(self._norm(file_name))
        with self._upload_lock:
            if path in self._uploading:
                self._status("正在上传，暂不能删除（稍后重试）: " + path)
                raise NTStatusAccessDenied()
        entry = self._lookup(path)
        if entry.is_dir:
            items = self._get_dir_items(path)
            if items:
                raise NTStatusDirectoryNotEmpty()

    def set_delete(self, file_context, file_name, delete_file):
        file_context.deleted = bool(delete_file)

    def _do_delete(self, ctx):
        path = ctx.path
        try:
            entry = self._lookup(path)
        except NTStatusObjectNameNotFound:
            return
        if entry.file_id:
            try:
                self.client.trash([entry.file_id])
            except Yun139Error as exc:
                log.warning("trash %s failed: %s", path, exc)
        with self._cache_lock:
            parent = self._parent(path)
            self._entries.pop(path, None)
            d = self._dirs.get(parent)
            if d:
                d["items"].pop(ctx.entry.name, None)
        self._invalidate(path)
        self._status("已删除: " + path)

    # ---------- 重命名 / 移动 ----------

    def rename(self, file_context, file_name, new_file_name, replace_if_exists):
        ctx = file_context
        old_path = self._canon(self._norm(file_name))   # 归一到存储大小写
        new_path = self._norm(new_file_name)
        if ctx.dirty:
            raise NTStatusAccessDenied()
        with self._upload_lock:
            uploading = old_path in self._uploading
        with self._upload_q_lock:
            queued = old_path in self._upload_q_set
        live = self._live_mirror(old_path)
        if uploading or queued:
            # 编辑器「先写临时文件、再 os.replace 覆盖目标」的必经路径：
            # 临时文件一关闭就开始上传，这里若不掐断就会拒绝改名（WinError 5）。
            # 排队中（还没开传）也必须取消：旧路径马上就不存在了，记录留着就是
            # 「永远补不传」的幽灵（镜像被清理后 attempts 一直是 0）。
            self.cancel_upload(old_path)
        entry = self._lookup(old_path)
        # 目标已存在
        try:
            target = self._lookup(new_path)
            if target is entry or (entry.file_id and target.file_id == entry.file_id):
                target = None   # 仅大小写变化的改名：按普通改名处理
            elif not replace_if_exists:
                raise NTStatusObjectNameCollision()
            else:
                # 替换：先删目标
                if target.file_id:
                    self.client.trash([target.file_id])
        except NTStatusObjectNameNotFound:
            pass

        same_parent = self._parent(old_path) == self._parent(new_path)
        old_name = self._basename(old_path)
        new_name = self._basename(new_path)

        remote_fid = entry.file_id if isinstance(entry.file_id, str) else None
        if remote_fid is not None and not remote_fid.strip():
            remote_fid = None
        if remote_fid:
            parent_entry = self._lookup(self._parent(new_path))
            parent_fid = parent_entry.file_id
            if not same_parent:
                self.client.batch_move([remote_fid], parent_fid)
            if new_name != old_name or not same_parent:
                if not self._rename_remote(remote_fid, parent_fid, new_name):
                    if live:
                        # 服务端不认这个 id 或名字被占：改为「本地镜像续传」最稳
                        entry.file_id = None
                        entry.local_only = True
                        try:
                            self.client.trash([remote_fid])
                        except Exception:
                            pass
        # 更新缓存
        with self._cache_lock:
            self._entries.pop(old_path, None)
            entry.name = new_name
            self._entries[new_path] = entry
            for p in [p for p in self._entries if p.startswith(old_path + "\\")]:
                sub = self._entries.pop(p)
                np = new_path + p[len(old_path):]
                self._entries[np] = sub
            d = self._dirs.get(self._parent(old_path))
            if d:
                d["items"].pop(old_name, None)
            d2 = self._dirs.get(self._parent(new_path))
            if d2:
                d2["items"][new_name] = entry
            # 关键：清除新名字的负缓存（改名前“目标不存在”检查会写入负缓存，
            # 若不清除，Explorer 改名后立即验证新名字会被误报“找不到该项目”）
            self._neg.pop(new_path, None)
            for k in [k for k in self._neg if k.startswith(new_path + "\\")]:
                self._neg.pop(k, None)
            self._entries_trim_locked()
        self._invalidate(old_path, children=False)
        if live:
            # 被掐断的那份内容跟着改名走，并在新路径上重新排队（否则新名字下会是空文件）
            self._adopt_mirror_after_rename(live, new_path)
        self._status(f"重命名: {old_path} -> {new_path}")

    def _rename_remote(self, fid, parent_fid, want_name, tries=10):
        """云端改名并核验：服务端遇到重名会静默加时间戳后缀，必须自己纠正。

        做法是「先腾名字再改名」：把占着目标名的副本丢进回收站，等列表确实
        空了再 rename，避免和服务端的重名后缀逻辑抢跑。
        """
        for i in range(tries):
            items = self._list_parent_safe(parent_fid)
            holder = next((it for it in items
                           if it.get("name") == want_name and it.get("fileId") != fid), None)
            if holder is not None:
                try:
                    self.client.trash([holder["fileId"]])
                except Exception:
                    pass
                time.sleep(0.8 + 0.2 * i)      # 等回收站生效、名字空出来
                continue
            try:
                self.client.rename(fid, want_name)
            except Yun139Error as exc:
                log.warning("remote rename %r -> %s: %s", fid, want_name, exc)
                return False
            items = self._list_parent_safe(parent_fid)
            me = next((it for it in items if it.get("fileId") == fid), None)
            if me is not None and me.get("name") == want_name:
                return True
            if me is None:
                return False
            time.sleep(0.5 + 0.3 * i)
        return False

    def _list_parent_safe(self, parent_fid):
        try:
            return self.client.list_dir(parent_fid or "/")
        except Exception:
            return []

    def _adopt_mirror_after_rename(self, live, new_path):
        """rename 后把没传完的本地镜像挂到新路径上并重新排队上传。"""
        try:
            size = os.path.getsize(live)
        except OSError:
            return
        p = self._canon(self._norm(new_path))
        # 改名后把镜像文件名也换到新路径：否则文件名里还留着 .uploading，
        # 上传成功后 journal 一 drop，看门狗会把它当孤儿、按文件名还原出一条
        # 带 .uploading 的平铺路径再传一遍（云端就多出垃圾文件）。
        try:
            want = self._new_temp_path(new_path)
            if want and os.path.abspath(want) != os.path.abspath(live):
                os.replace(live, want)
                live = want
        except OSError:
            pass
        e = self._ci_get(self._entries, p)
        if e is not None and not e.is_dir:
            e.size = size
            e.local_only = e.file_id is None
        with self._upload_lock:
            self._upload_latest_temp[p] = live
            self._upload_cancel.discard(p)
            if p in self._uploading:
                self._pending_reupload.add(p)
                return
            self._uploading.add(p)
        try:
            self.journal.ensure(p, live, size)
        except Exception:
            log.warning("rename: 续传登记失败 %s", new_path)
        self._upload_enqueue(p)

    # ---------- 目录枚举 ----------

    def read_directory(self, file_context, marker):
        ctx = file_context
        if not ctx.entry.is_dir:
            raise NTStatusNotADirectory()
        path = self._norm(ctx.path)
        items = self._get_dir_items(path)
        entries = []
        if path != "\\":
            try:
                parent_entry = self._lookup(self._parent(path))
                entries.append({"file_name": ".", **ctx.entry.file_info()})
                entries.append({"file_name": "..", **parent_entry.file_info()})
            except NTStatusObjectNameNotFound:
                pass
        for name, e in sorted(items.items()):
            entries.append({"file_name": name, **e.file_info()})
        if marker is None:
            return entries
        for i, ent in enumerate(entries):
            if ent["file_name"] == marker:
                return entries[i + 1:]
        return entries

    def get_dir_info_by_name(self, file_context, file_name):
        path = self._norm(file_context.path)
        child = self._norm(path + "\\" + file_name)
        entry = self._lookup(child)
        info = {"file_name": file_name, **entry.file_info()}
        return info

    def set_basic_info(self, file_context, file_attributes, creation_time,
                       last_access_time, last_write_time, change_time, file_info):
        ctx = file_context
        if last_write_time and not ctx.entry.is_dir and ctx.writable:
            ctx.entry.mtime = filetime_to_dt(last_write_time).timestamp()
        return ctx.entry.file_info()

    def get_stream_info(self, file_context, buffer, length, p_bytes_transferred):
        from winfspy.plumbing import NTSTATUS
        p_bytes_transferred[0] = 0
        return NTSTATUS.STATUS_SUCCESS

    def resolve_reparse_points(self, file_name, reparse_point_index, resolve_last_path_component,
                               p_io_status, buffer, p_size):
        raise NTStatusNotADirectory()

    # ---------- 块缓存 ----------

    def _get_block_cache(self, ctx):
        key = (ctx.entry.file_id, ctx.entry.size)
        with self._bcache_lock:
            bc = self._bcache.get(key)
            if bc is None:
                bc = BlockCache(self, ctx.entry.file_id, ctx.entry.size,
                                self._new_temp_path(ctx.path), name=ctx.entry.name)
                self._bcache[key] = bc
                # 清理旧缓存（最多 BCACHE_MAX 个），并停止其预取线程
                if len(self._bcache) > BCACHE_MAX:
                    oldest_key = min(self._bcache, key=lambda k: self._bcache[k].last_access)
                    old = self._bcache.pop(oldest_key)
                    old.dead = True
                    old._pf_wake.set()
                    try:
                        if old.temp_path and os.path.exists(old.temp_path):
                            os.remove(old.temp_path)
                    except OSError:
                        pass
            bc.last_access = time.time()
            return bc

    def _mirror_to_temp(self, ctx):
        """可写句柄：把云端内容镜像到本地 temp（只镜像已存在部分，一次）。"""
        if ctx.temp_path and os.path.exists(ctx.temp_path):
            return
        if ctx.entry.file_id and ctx.entry.size > 0:
            try:
                bc = self._get_block_cache(ctx)
                bc.ensure_blocks(0, bc._nblocks() - 1, 0, self.client)
                self._ensure_temp_from_cache(ctx, bc)
            except Yun139Error as exc:
                # 旧副本已进回收站、新副本还没落名：拿本地镜像顶上，别让编辑器读崩
                live = self._live_mirror(ctx.path)
                if not live:
                    log.warning("mirror: 云端镜像失败且无本地镜像 path=%s err=%s", ctx.path, exc)
                    raise NTStatusPendingMirrorMissing() from exc
                log.warning("mirror: 云端镜像失败，改用本地镜像 path=%s err=%s", ctx.path, exc)
                ctx._ensure_temp()
                os.makedirs(os.path.dirname(ctx.temp_path), exist_ok=True)
                shutil.copyfile(live, ctx.temp_path)
        else:
            ctx._ensure_temp()
            open(ctx.temp_path, "ab").close()

    def _ensure_temp_from_cache(self, ctx, bc):
        ctx._ensure_temp()
        if not os.path.exists(ctx.temp_path):
            os.makedirs(os.path.dirname(bc.temp_path), exist_ok=True)
            if os.path.exists(bc.temp_path):
                with open(bc.temp_path, "rb") as src, open(ctx.temp_path, "wb") as dst:
                    while True:
                        chunk = src.read(1024 * 1024)
                        if not chunk:
                            break
                        dst.write(chunk)
            else:
                open(ctx.temp_path, "ab").close()

    # ---------- 上传 ----------

    UPLOAD_RETRY_BACKOFF = -1           # 测试可加速重试间隔（-1=生产梯度 15s*n）

    def _note_pending_upload(self, ctx):
        """写入关闭时**先**把上传意图写进 journal，再排队列。

        2026-10-28 丢文件的根因：`journal.add()` 只在 `_upload_file_impl()` 里
        才调用，如果 worker 还没开跑进程就没了（退出/崩溃/换盘符），暂存镜像
        就变成没人认领的孤儿，重启后 `recover_pending_uploads()` 看不到它。
        这里先落一份「意图」，之后 worker 真正上传时会用带哈希的 add() 覆盖。
        """
        if self._is_staging_name(getattr(ctx, "path", "")):
            with self._upload_lock:
                if ctx.temp_path:
                    self._upload_latest_temp[ctx.path] = ctx.temp_path
            return
        try:
            temp_path = ctx.temp_path or ctx._ensure_temp()
            size = os.path.getsize(temp_path) if os.path.exists(temp_path) else 0
            created = self.journal.ensure(ctx.path, temp_path, size)
            # 落到 app.log 里：以后再出现「一直 pending」，能直接看出关闭时有没有登记意图
            log.info("journal intent %s: %s (%.1f MB, temp=%s)",
                     "new" if created else "update", ctx.path, size / 1048576.0,
                     os.path.basename(temp_path))
        except Exception:
            log.exception("journal intent failed: %s", ctx.path)

    def _cancel_upload(self, path):
        """取消某路径进行中的上传（返回是否确实在传）。

        典型场景：编辑器先写 ``~edit.tmp`` 再 ``os.replace`` 覆盖正式文件。
        临时文件关闭时会触发上传，若不放行改名就会报「拒绝访问」。
        """
        with self._upload_lock:
            was = path in self._uploading
            self._upload_cancel.add(path)
            self._uploading.discard(path)
            self._upload_latest_temp.pop(path, None)
            self._pending_reupload.discard(path)
            self._upload_paused.discard(path)
        if was:
            try:
                self.journal.drop(path)
            except Exception:
                pass
        return was

    def _upload_is_cancelled(self, path):
        with self._upload_lock:
            return path in self._upload_cancel

    def _clear_cancel(self, path):
        with self._upload_lock:
            self._upload_cancel.discard(path)

    @staticmethod
    def _temp_stamp(path):
        """文件「是否被改写」的指纹：大小 + mtime。"""
        try:
            st = os.stat(path)
            return (st.st_size, st.st_mtime_ns)
        except OSError:
            return None

    def _wait_temp_stable(self, path, quiet=2.0, max_wait=180.0):
        """等暂存镜像不再被改写（编辑器保存 2 GB 文件要写十几秒）。

        上传过程中文件被改写会让分片内容前后不一致，云端落一个坏文件，
        所以宁可多等两秒，也不要在写的同时传。
        """
        t0 = time.time()
        last = self._temp_stamp(path)
        while time.time() - t0 < max_wait:
            time.sleep(quiet)
            cur = self._temp_stamp(path)
            if cur is not None and cur == last:
                return True
            last = cur
        return False

    def _wait_upload_delay(self, seconds: float, path: str) -> bool:
        """可被退出/取消/暂停打断的等待；返回 False 表示应当收手。"""
        deadline = time.monotonic() + max(0.0, seconds)
        while time.monotonic() < deadline:
            if self.stopping or self._upload_is_cancelled(path) or self._upload_is_paused(path):
                return False
            time.sleep(0.2)
        return True

    @staticmethod
    def _is_staging_name(path):
        """归档程序「先写 <正式名>.uploading 再改名」：这种临时名不该直接上传。

        2026-11-12 事故：close() 一关句柄就按 .uploading 上传一遍，归档端随后
        os.replace 改名，cancel 来不及（远端文件已创建），改完又按正式名传一遍，
        云端同一段录像变成 .mp4.uploading + .mp4 两份（33 个、白传几十 GB）。
        """
        return str(path or "").lower().endswith(".uploading")

    def _schedule_upload(self, ctx):
        path = ctx.path
        if self._is_staging_name(path):
            # 只留镜像，等 rename() 到正式名后由 _adopt_mirror_after_rename() 传一次
            with self._upload_lock:
                if ctx.temp_path:
                    self._upload_latest_temp[path] = ctx.temp_path
            return
        if not ctx.temp_path:
            # 新建后未写入任何内容（空文件）：补空 temp 以完成云端同步
            # （否则上传任务拿到 None 路径直接崩溃——曾致用户上传静默失败）
            ctx._ensure_temp()
        if not os.path.exists(ctx.temp_path):
            try:
                os.makedirs(os.path.dirname(ctx.temp_path), exist_ok=True)
                open(ctx.temp_path, "ab").close()
            except OSError:
                return
        with self._upload_lock:
            self._upload_latest_temp[path] = ctx.temp_path   # 始终登记最新保存
            self._upload_done.pop(path, None)                # 新内容进队：旧的“已上传”作废
            self._upload_errors.pop(path, None)
            if path in self._uploading:
                # 当前上传完成后会自动续传本次新内容（worker 循环检查 pending）
                self._pending_reupload.add(path)
                self._status("检测到新保存，当前上传完成后自动续传: " + path)
                return
            self._uploading.add(path)
            tid = self._upload_tid.get(path)
            if tid is None:
                try:
                    size0 = os.path.getsize(ctx.temp_path) if ctx.temp_path else 0
                except OSError:
                    size0 = 0
                self._upload_tid[path] = self.transfers.begin(
                    "上传", self._basename(path), size0, path=path, state="queued")
        self._upload_enqueue(path)

    # ---------- 上传队列（显式排队，界面能看到「等待中」） ----------

    def _upload_enqueue(self, path: str):
        with self._upload_q_lock:
            queued = path in self._upload_q_set
            active = path in self._upload_active_set
            if not queued and not active:
                self._upload_q_set.add(path)
                self._upload_q.append(path)
        if queued:
            return
        if active:
            # 旧线程还没退出（例如刚被 rename 取消）：交给它的 finally 重排。
            # 直接 return 会让这次新保存彻底丢失（云端一直是旧内容）。
            with self._upload_lock:
                self._pending_reupload.add(path)
            return
        self._upload_pump()

    def _upload_pump(self):
        """有空位就起线程，最多 UPLOAD_WORKERS 个并发。

        「全部暂停」只往 _upload_paused 里记名字，排队中的任务仍留在 _upload_q：
        这里出队时必须跳过暂停项，否则暂停的排队任务照样被拉起来传完。
        暂停判定放在 _upload_q_lock 之外取快照，避免和 _schedule_upload 的锁序交叉。
        """
        started = []
        # 并发位以 active_set 为准：任何一次异常路径漏减，这里都会自动纠正，
        # 否则两个 worker 卡死会把 2 个并发位永久占住（上传全停、队列不动）。
        with self._upload_q_lock:
            if self._upload_active != len(self._upload_active_set):
                log.warning("upload active 计数修正: %d -> %d", self._upload_active, len(self._upload_active_set))
                self._upload_active = len(self._upload_active_set)
        while True:
            with self._upload_lock:
                paused = set(self._upload_paused)
            with self._upload_q_lock:
                if self._upload_active >= UPLOAD_WORKERS or not self._upload_q:
                    break
                idx = None
                for i, cand in enumerate(self._upload_q):
                    if cand in paused:
                        continue
                    idx = i
                    break
                if idx is None:
                    break          # 队列里全是暂停任务：留在队列里等「全部继续」
                path = self._upload_q[idx]
                del self._upload_q[idx]
                self._upload_q_set.discard(path)
                self._upload_active += 1
                self._upload_active_set.add(path)
                started.append(path)
        for path in started:
            threading.Thread(target=self._upload_run, args=(path,),
                             name=f"upload-{os.path.basename(path)[:20]}", daemon=True).start()

    def _upload_run(self, path: str):
        try:
            self._upload_worker(path)
        except Exception:
            log.exception("upload runner crashed: %s", path)
        finally:
            with self._upload_q_lock:
                # 只有还在 active_set 里才扣减：看门狗强制释放过的路径不再重复扣，
                # 否则会把别人的并发位减没，队列就越跑越少。
                if path in self._upload_active_set:
                    self._upload_active_set.discard(path)
                    self._upload_active = max(0, self._upload_active - 1)
            with self._upload_lock:
                self._upload_last_ts.pop(path, None)
            self._upload_pump()

    def _upload_is_paused(self, path: str) -> bool:
        with self._upload_lock:
            return path in self._upload_paused

    # ---------- 界面操作：暂停 / 继续 / 取消 ----------

    def pause_upload(self, path: str):
        with self._upload_lock:
            self._upload_paused.add(path)
        tid = self._upload_tid.get(path)
        if tid:
            self.transfers.set_state(tid, "paused")
        self._status("已暂停上传: " + path)

    def pause_all(self, scope: str | None = None) -> int:
        with self._upload_lock:
            paths = set(self._uploading)
        with self._upload_q_lock:
            paths |= set(self._upload_q_set)
        if scope:
            paths = {p for p in paths if classify_transfer_scope(p) == scope}
        for path in paths:
            self.pause_upload(path)
        return len(paths)

    def resume_upload(self, path: str) -> bool:
        """恢复一个暂停的任务。返回是否真的恢复了（界面用它统计数量）。"""
        with self._upload_lock:
            self._upload_paused.discard(path)
            temp_path = self._upload_latest_temp.get(path)
            if not temp_path:
                task = self.journal.task(path) or {}
                temp_path = task.get("temp")
        if not temp_path or not os.path.exists(temp_path):
            self._status("无法继续：本地暂存镜像已不存在 " + path)
            return False
        tid = self._upload_tid.get(path)
        if tid:
            self.transfers.set_state(tid, "queued")
        # 暂停时任务可能还躺在 _upload_q 里（worker 没启动过），此时只需要
        # 催一次队列；否则补登记后再入队，避免重复入队/永远排不上。
        with self._upload_q_lock:
            in_queue = path in self._upload_q_set
        with self._upload_lock:
            busy = path in self._uploading
            if not busy:
                self._uploading.add(path)
        if in_queue:
            self._upload_pump()
        elif not busy:
            self._upload_enqueue(path)
        self._status("继续上传: " + path)
        return True

    def resume_all(self, scope: str | None = None) -> int:
        with self._upload_lock:
            paths = set(self._upload_paused)
        if scope:
            paths = {p for p in paths if classify_transfer_scope(p) == scope}
        n = 0
        for path in paths:
            try:
                if self.resume_upload(path):
                    n += 1
            except Exception:
                log.exception("resume_upload failed: %s", path)
        return n

    # ---------- 未完成上传的补传（异常关闭 / 超大挂起） ----------

    def pending_uploads(self, scope: str | None = None) -> list:
        """列出还没传完的上传（异常关闭遗留、暂停、超大挂起都算）。

        只读续传日志，不发网络请求；界面每 500ms 调一次也不会卡。
        """
        out = []
        for t in self.journal.pending():
            cloud_path = t.get("cloud_path") or ""
            if not cloud_path:
                continue
            if scope and classify_transfer_scope(cloud_path) != scope:
                continue
            temp = t.get("temp") or ""
            try:
                exists = bool(temp) and os.path.exists(temp)
                tsize = os.path.getsize(temp) if exists else 0
            except OSError:
                exists, tsize = False, 0
            out.append({
                "path": cloud_path,
                "name": self._basename(cloud_path),
                "size": int(t.get("size") or tsize or 0),
                "parts": len(t.get("parts_done") or []),
                "attempts": int(t.get("attempts") or 0),
                "hold": bool(t.get("hold")),
                "temp_exists": exists,
                "scope": classify_transfer_scope(cloud_path),
            })
        # 被挂起的排前面，其余按大小从大到小
        out.sort(key=lambda r: (not r["hold"], -r["size"]))
        return out

    _pend_cache = {"ts": 0.0, "data": None}

    def pending_summary(self) -> dict:
        """给界面用的汇总（5 秒缓存：界面每 500ms 调，全量 stat 会拖涩主线程）。"""
        now = time.time()
        cache = self._pend_cache
        if cache["data"] is not None and now - cache["ts"] < 5:
            return dict(cache["data"])
        data = self._pending_summary_raw()
        self._pend_cache = {"ts": now, "data": data}
        return dict(data)

    def _pending_summary_raw(self) -> dict:
        """给界面用的汇总：{count, bytes, held, missing}。"""
        rows = self.pending_uploads()
        return {
            "count": len(rows),
            "bytes": sum(r["size"] for r in rows),
            "bytes_ok": sum(r["size"] for r in rows if r["temp_exists"]),
            "held": sum(1 for r in rows if r["hold"]),
            "missing": sum(1 for r in rows if not r["temp_exists"]),
        }

    def resume_pending(self, scope: str | None = None) -> dict:
        """把未完成的上传重新排队（含异常关闭遗留、超大挂起）。"""
        ok = skipped = 0
        for row in self.pending_uploads(scope):
            path = row["path"]
            if not row["temp_exists"]:
                # 本地镜像没了：云端也没有，这个任务再也传不了，清掉记账免得永远挂着
                self.journal.drop(path)
                skipped += 1
                continue
            try:
                if row["hold"]:
                    self.journal.set_hold(path, False)
                if self.resume_upload(path):
                    ok += 1
                else:
                    skipped += 1
            except Exception:
                log.exception("resume_pending failed: %s", path)
                skipped += 1
        if ok:
            self._status(f"补传 {ok} 个未完成的上传")
        return {"ok": ok, "skipped": skipped}

    def abandon_pending(self, scope: str | None = None) -> dict:
        """放弃未完成的上传：删本地暂存镜像 + 清续传记录，之后不再重传。

        界面上的「放弃」按钮走这里；返回 ``{"dropped": 条数, "freed": 释放字节}``。
        """
        dropped = freed = 0
        for row in self.pending_uploads(scope):
            path = row["path"]
            temp = ""
            try:
                temp = (self.journal.task(path) or {}).get("temp") or ""
            except Exception:
                temp = ""
            # 正在跑的：先取消（会停 worker、摘队列、drop 记录）
            try:
                self.cancel_upload(path)
            except Exception:
                log.exception("abandon_pending: cancel failed for %s", path)
            if temp:
                # 等 worker 真正退出再删：Windows 下句柄未释放时删除会失败，
                # 以前会留下「journal 已 drop、文件还在」的孤儿镜像
                deadline = time.time() + 2.0
                while time.time() < deadline:
                    active = getattr(self, "_upload_active_set", None)
                    with self._upload_q_lock:
                        if not active or path not in active:
                            break
                    time.sleep(0.05)
                try:
                    if os.path.exists(temp):
                        freed += os.path.getsize(temp)
                        os.remove(temp)
                except OSError:
                    log.exception("abandon_pending: remove failed for %s", temp)
            try:
                self.journal.drop(path)
            except Exception:
                log.exception("abandon_pending: journal.drop failed for %s", path)
            dropped += 1
        if dropped:
            self._status(f"已放弃 {dropped} 个未完成的上传")
        return {"dropped": dropped, "freed": freed}

    def cancel_upload(self, path: str):
        self._cancel_upload(path)          # 让 worker 尽快收手（分片回调里会抛 UploadCancelled）
        with self._upload_q_lock:          # 还在排队的：直接从队列摘掉，别再传
            if path in self._upload_q_set:
                self._upload_q_set.discard(path)
                try:
                    self._upload_q.remove(path)
                except ValueError:
                    pass
        with self._upload_lock:
            self._upload_paused.discard(path)
        tid = self._upload_tid.get(path)
        if tid:
            self.transfers.set_state(tid, "cancelled")
        try:
            self.journal.drop(path)
        except Exception:
            log.exception("cancel_upload: journal.drop failed for %s", path)

    def clear_finished(self, scope: str | None = None) -> int:
        before = self.transfers.snapshot()["rows"]
        n = self.transfers.clear_finished(scope)
        if n:
            # 任务行被清掉后，path -> tid 的映射还指着已删除的 tid：之后同一路径
            # 再暂停/继续，set_state 会静默 no-op，界面上状态就不动了。
            alive = {r["id"] for r in self.transfers.snapshot()["rows"]}
            with self._upload_lock:
                for row in before:
                    if row["id"] in alive:
                        continue
                    path = row.get("path") or ""
                    if path and self._upload_tid.get(path) == row["id"]:
                        self._upload_tid.pop(path, None)
                        self._upload_errors.pop(path, None)
                        self._upload_done.pop(path, None)
        return n

    def _upload_worker(self, path: str):
        """上传工作线程：始终取最新保存的内容；失败自动重试（最多 5 次）。

        上传期间若有新保存（pending），完成后自动再传最新版本——不再静默丢失。
        """
        attempts = 0
        rewrite_attempts = 0        # 本轮「上传途中镜像被改写」的重传计数（成功后清零）
        try:
            while True:
                with self._upload_lock:
                    temp_path = self._upload_latest_temp.get(path)
                    self._pending_reupload.discard(path)
                    self._upload_last_ts[path] = time.time()
                if self._upload_is_cancelled(path):
                    self._clear_cancel(path)
                    return
                # 队列是在「暂停」之前入的，或暂停与出队撞在一起：这里再兜一次。
                # 不能只靠分片回调里的判断——整份算哈希、秒传、无补传续传这几条
                # 路径根本不经过分片循环，会在「已暂停」状态下把文件传完。
                if self._upload_is_paused(path):
                    tid = self._upload_tid.get(path)
                    if tid:
                        self.transfers.set_state(tid, "paused")
                    log.info("upload %s 未启动：已暂停", path)
                    return
                if not temp_path:
                    return
                if not os.path.exists(temp_path):
                    with self._upload_lock:
                        # 原子判定：仅当无更新的保存登记时才退出
                        if (self._upload_latest_temp.get(path) == temp_path
                                and path not in self._pending_reupload):
                            self._upload_latest_temp.pop(path, None)
                            return
                    continue
                # 编辑器保存大文件会持续写十几秒；等镜像不再变化再传，
                # 否则分片内容前一致后不一致，云端会落一个坏文件。
                # 小文件只等 1 秒（别让日常保存变慢），大文件等 2 秒稳定。
                try:
                    big = os.path.getsize(temp_path) >= 64 * 1024 ** 2
                except OSError:
                    big = False
                if not self._wait_temp_stable(temp_path, quiet=2.0 if big else 1.0):
                    log.warning("upload %s: 暂存镜像持续被改写，先上传当前快照", path)
                try:
                    self._upload_file(path, temp_path)
                    if self._upload_is_cancelled(path):
                        # 取消发生在收尾之前：把刚建出来的云端副本删掉，改名后由本地镜像重传
                        ent = self._ci_get(self._entries, path)
                        fid = getattr(ent, "file_id", None)
                        if fid:
                            try:
                                self.client.trash([fid])
                            except Exception:
                                pass
                        self._clear_cancel(path)
                        log.info("upload %s cancelled, remote copy removed", path)
                        return
                    ent = self._ci_get(self._entries, path)
                    rewrite_attempts = 0        # 传成功一次就重置「被改写」计数
                    # 用 getattr 兜底：裸对象/半初始化对象（探针、异常路径）也不该在这里炸
                    self._stat_ok = getattr(self, "_stat_ok", 0) + 1
                    # 注意：_remember_upload_done 自己拿 _upload_lock，不能在下面的 with 里调
                    self._remember_upload_done(path, getattr(ent, "file_id", None))
                    with self._upload_lock:
                        self._upload_errors.pop(path, None)   # 成功即清掉上次的失败原因
                        total = self._upload_size.get(path)
                        if total:
                            self._upload_bytes[path] = total   # 界面显示 100%
                        # 原子判定：上传期间有新保存则继续传最新版本
                        if (path in self._pending_reupload
                                or self._upload_latest_temp.get(path) not in (None, temp_path)):
                            continue
                        self._upload_latest_temp.pop(path, None)
                        self._upload_tid.pop(path, None)
                        return
                except UploadPaused:
                    tid = self._upload_tid.get(path)
                    if tid:
                        self.transfers.set_state(tid, "paused")
                    log.info("upload %s paused by user", path)
                    return
                except UploadCancelled:
                    # 两种情况：①rename/覆盖保存主动掐断（内容由调用方接管，直接收手）
                    # ②上传途中暂存镜像又被改写（等稳定后整份重传最新内容）
                    if self._upload_is_cancelled(path):
                        # 取消标记必须在这里清掉：否则下一次保存的 worker 会在循环开头
                        # 看到陈旧标记直接收手，什么都不传（云端永远是旧内容）
                        self._clear_cancel(path)
                        log.info("upload %s cancelled by rename/overwrite", path)
                        return
                    with self._upload_lock:
                        newer = (path in self._pending_reupload
                                 or self._upload_latest_temp.get(path) not in (None, temp_path))
                    if newer:
                        # 「文件一直被写」时原来是无间隔 continue：整份重传、再被改写、
                        # 再整份重传……7×24 场景下能把带宽和云端配额一起打满。
                        # 这里退避 + 限次，超限标记失败（原因进 _upload_errors）。
                        rewrite_attempts += 1
                        if rewrite_attempts > UPLOAD_REWRITE_RETRIES:
                            reason = (f"暂存镜像被连续改写 {rewrite_attempts} 次，"
                                      f"已停止自动重传（文件仍在本地缓存）")
                            with self._upload_lock:
                                self._upload_errors[path] = reason
                            self._stat_fail = getattr(self, "_stat_fail", 0) + 1
                            tid = self._upload_tid.get(path)
                            if tid:
                                self.transfers.finish(tid, False, reason)
                            self._status(f"失败：{reason}: {path}")
                            log.warning("upload %s: rewrite retry limit reached (%d)",
                                        path, rewrite_attempts)
                            return
                        wait_s = UPLOAD_REWRITE_BACKOFF[
                            min(rewrite_attempts, len(UPLOAD_REWRITE_BACKOFF)) - 1]
                        self._status(
                            f"暂存镜像持续被改写，{wait_s}s 后重传最新版本"
                            f"（第 {rewrite_attempts}/{UPLOAD_REWRITE_RETRIES} 次）: {path}")
                        log.info("upload %s aborted: 暂存镜像已更新，%ss 后重传（第 %d 次）",
                                 path, wait_s, rewrite_attempts)
                        if not self._wait_upload_delay(wait_s, path):
                            if self._upload_is_paused(path):
                                tid = self._upload_tid.get(path)
                                if tid:
                                    self.transfers.set_state(tid, "paused")
                            return
                        continue
                    log.info("upload %s aborted: 暂存镜像在上传中被改写", path)
                    return
                except Exception as exc:
                    # 兜底：分片读取里抛的暂停/取消可能被 requests/urllib3 包装成
                    # 别的异常类型，这里按标记再判一次，别把它当成网络失败去重试。
                    if self._upload_is_paused(path):
                        tid = self._upload_tid.get(path)
                        if tid:
                            self.transfers.set_state(tid, "paused")
                        log.info("upload %s paused by user (wrapped: %s)", path, exc)
                        return
                    if self._upload_is_cancelled(path):
                        self._clear_cancel(path)
                        return
                    if getattr(exc, "code", "") == "DISK_FULL":
                        # 盘满不是网络抖动，重试 5 次只会白等十几分钟
                        reason = getattr(exc, "message", None) or str(exc)
                        with self._upload_lock:
                            self._upload_errors[path] = reason
                            self._upload_size.pop(path, None)
                            self._upload_bytes.pop(path, None)
                            self._upload_samples.pop(path, None)
                        self._stat_fail = getattr(self, "_stat_fail", 0) + 1
                        tid = self._upload_tid.get(path)
                        if tid:
                            self.transfers.finish(tid, False, reason)
                        self._status(f"上传跳过（本地磁盘空间不足）: {path} —— {reason}")
                        log.warning("upload %s skipped: %s", path, reason)
                        return
                    attempts += 1
                    log.exception("upload %s failed (attempt %d)", path, attempts)
                    self.journal.note_attempt(path, attempts)
                    if attempts >= 5 or self.stopping:
                        with self._upload_lock:
                            self._upload_errors[path] = str(exc)
                            self._upload_size.pop(path, None)
                            self._upload_bytes.pop(path, None)
                            self._upload_samples.pop(path, None)
                        self._stat_fail = getattr(self, "_stat_fail", 0) + 1
                        self._status(f"上传失败（已重试 {attempts} 次）: {path} ({exc})")
                        self._alert(
                            f"上传失败: {path}\n{exc}\n\n文件已保留在本地缓存，"
                            f"重新挂载后将自动断点续传。")
                        return
                    wait_s = (self.UPLOAD_RETRY_BACKOFF if self.UPLOAD_RETRY_BACKOFF >= 0
                              else min(15 * attempts, 90))
                    self._status(f"上传失败，{wait_s}s 后自动重试（第 {attempts + 1}/5 次）: {path}")
                    steps = max(1, int(wait_s * 10))
                    for _ in range(steps):
                        if self.stopping:
                            return
                        time.sleep(0.1)
        finally:
            requeue = False
            with self._upload_lock:
                self._uploading.discard(path)
                if path in self._pending_reupload:
                    # 退出瞬间又有新保存：重新排队，绝不静默丢弃
                    self._pending_reupload.discard(path)
                    self._uploading.add(path)
                    requeue = True
            # 必须在锁外入队：_upload_enqueue -> _upload_pump 会再拿 _upload_lock
            # （非重入锁，锁内调用=自死锁，随后 close()/can_delete/pause_all 全部卡死）
            if requeue:
                self._upload_enqueue(path)
            # 分片进度是合并落盘的：worker 退出前补一次，别把最后几片留在脏缓冲里
            # （journal 可能是测试桩，没有 flush 就跳过，不要在 finally 里炸）
            flush_fn = getattr(self.journal, "flush", None)
            if flush_fn is not None:
                try:
                    flush_fn()
                except Exception:
                    log.exception("journal flush failed at worker exit: %s", path)

    def _upload_file(self, path: str, temp_path: str):
        """上传入口：包装一层传输统计（进度 + 网速 + 完成/失败状态）。"""
        if not temp_path or not os.path.exists(temp_path):
            raise Yun139Error("UPLOAD", "本地缓存缺失，无法上传")
        if not self._local_space_ok():
            free = free_bytes(self.temp_dir)
            raise Yun139Error(
                "DISK_FULL",
                f"本地磁盘空间不足（剩余 {fmt_gb(free)}，低于保留阈值 "
                f"{fmt_gb(min_free_bytes())}），已跳过上传")
        size = os.path.getsize(temp_path)
        name = self._basename(path)
        # 云端已有真实文件 = 编辑后回写；新建（本地占位）算新上传
        with self._cache_lock:
            entry = self._ci_get(self._entries, self._norm(path))
        is_new = entry is None or entry.file_id is None or getattr(entry, "local_only", False)
        kind = "上传" if is_new else "编辑保存"
        tid = self._upload_tid.get(path)
        if tid is None or not self.transfers.has(tid):
            tid = self.transfers.begin(kind, name, size, path=path, state="queued")
            self._upload_tid[path] = tid
        # 一开始真正上传就必须是 active：否则续传恢复的任务会永远显示「等待中」，
        # 行速度也不会统计（snapshot 只对 active 行算速度）。
        self.transfers.set_state(tid, "active")
        try:
            self._upload_file_impl(path, temp_path, tid)
        except Exception as exc:
            self.transfers.finish(tid, False, str(exc))
            raise
        self.transfers.finish(tid, True)

    def _upload_file_impl(self, path: str, temp_path: str, tid=None):
        if not temp_path or not os.path.exists(temp_path):
            raise Yun139Error("UPLOAD", "本地缓存缺失，无法上传")
        self._status("开始上传: " + path)
        parent_path = self._parent(path)
        name = self._basename(path)
        size = os.path.getsize(temp_path)
        if tid is not None:
            self.transfers.set_total(tid, size)   # 用落盘后的真实大小校准
        with self._upload_lock:
            self._upload_size[path] = size
            self._upload_bytes.setdefault(path, 0)
            self._upload_samples.setdefault(path, []).append(
                (time.time(), self._upload_bytes.get(path) or 0))

        # SHA256/MD5/SHA1（不同网盘需要不同哈希：139 用 sha256，夸克用 md5+sha1）
        sha = hashlib.sha256()
        md5 = hashlib.md5()
        sha1 = hashlib.sha1()
        with open(temp_path, "rb") as f:
            while True:
                chunk = f.read(1024 * 1024)
                if not chunk:
                    break
                sha.update(chunk)
                md5.update(chunk)
                sha1.update(chunk)
        hashes = {"sha256": sha.hexdigest().upper(),
                  "md5": md5.hexdigest(), "sha1": sha1.hexdigest()}
        full_hash = hashes["sha256"]
        # 上传期间暂存镜像必须保持不动，否则分片内容会前后不一致
        stamp0 = self._temp_stamp(temp_path)

        def guard():
            if self._upload_is_paused(path):
                raise UploadPaused(path)
            return self._temp_stamp(temp_path) == stamp0

        parent = self._lookup(parent_path)
        if parent.file_id is None:
            raise Yun139Error("UPLOAD", "父目录尚未同步，无法上传")

        part_size = (self.client.part_size_for(size)
                     if hasattr(self.client, "part_size_for") else _part_size_for(size))
        part_infos = [{
            "partNumber": i + 1,
            "partSize": min(size - i * part_size, part_size),
            "parallelHashCtx": {"partOffset": i * part_size},
        } for i in range(max(1, (size + part_size - 1) // part_size))]

        # ---- 断点续传：优先沿用云端未完成任务，只补缺失分片 ----
        # （夸克等 OSS 合并式网盘无法跨会话续传分片：etags 会丢，直接全新上传）
        can_resume = getattr(self.client, "supports_part_resume", True)
        rt = self.journal.resume_info(path, temp_path, size, full_hash) if can_resume else None
        if rt:
            file_id, upload_id = rt["file_id"], rt["upload_id"]
            done = set(rt.get("parts_done") or [])
            todo = [pi for pi in part_infos if pi["partNumber"] not in done]
            self._status(f"断点续传: {path}（云端已有 {len(done)}/{len(part_infos)} 片，本次补传 {len(todo)} 片）")
            try:
                etags = self._put_parts(file_id, upload_id, todo, temp_path, size, path, {}, tid=tid,
                                        guard=guard)
                # todo 为空（云端分片都齐了）时 _put_parts 一片都不走，guard 不会被
                # 调到；complete 之前必须再确认一次暂停/改写，否则暂停任务会直接完成。
                if not guard():
                    raise UploadCancelled(f"暂存镜像在上传中被改写: {path}")
                self.client.complete_upload(file_id, upload_id, hashes, etags)
                self._status(f"续传完成: {path}")
                self._finish_upload(path, temp_path, parent_path, name, file_id, size)
                return
            except (UploadPaused, UploadCancelled):
                raise                      # 暂停/取消要原样抛给 worker，不能降级成「重新上传」
            except Exception as exc:
                log.warning("续传失效（%s），转为重新上传: %s", exc, path)
                self._status(f"云端续传任务已失效，重新上传: {path}")

        # ---- 全新上传（create → 分片 PUT → complete） ----
        self.journal.add(path, temp_path, size, full_hash)   # 先登记：create 阶段失败也可恢复
        data, exist = self.client.create_upload_task(parent.file_id, name, size, hashes, part_infos)
        if exist:
            # 秒传不传字节，但同样要尊重暂停：否则用户点了暂停却看到任务变「已完成」。
            if self._upload_is_paused(path):
                raise UploadPaused(path)
            self.journal.finish(path)   # 秒传完成，无需续传记录
            new_fid = data.get("fileId")
            self._status(f"秒传完成: {path}")
        else:
            file_id = data["fileId"]
            upload_id = data.get("uploadId") or ""
            if not upload_id:
                # 云端极速创建（哈希命中）：核实文件确实存在且大小一致，否则按失败重试
                rapid_ok = False
                try:
                    for it in self.client.list_dir(parent.file_id):
                        if it.get("fileId") == file_id and int(it.get("size") or 0) == size:
                            rapid_ok = True
                            break
                except Exception as exc:
                    log.warning("rapid verify %s: %s", path, exc)
                if rapid_ok:
                    if self._upload_is_paused(path):
                        raise UploadPaused(path)
                    self.journal.finish(path)
                    new_fid = file_id
                    self._status(f"上传完成（云端秒传）: {path}")
                    self._finish_upload(path, temp_path, parent_path, name, new_fid, size)
                    return
                raise Yun139Error("UPLOAD", "云端秒传响应异常（未核实到完整文件）")
            # 云端指定分片大小（如夸克 pre 响应）：重建分片表
            sp = int(data.get("partSize") or 0)
            if sp and sp != part_size:
                part_size = sp
                part_infos = [{
                    "partNumber": i + 1,
                    "partSize": min(size - i * part_size, part_size),
                    "parallelHashCtx": {"partOffset": i * part_size},
                } for i in range(max(1, (size + part_size - 1) // part_size))]
            self.journal.mark_started(path, file_id, upload_id)
            preset = {u["partNumber"]: u
                      for u in data.get("partInfos") or []
                      if u.get("partNumber") is not None and u.get("uploadUrl")}
            etags = self._put_parts(file_id, upload_id, part_infos, temp_path, size, path, preset,
                                    tid=tid, guard=guard)
            if not guard():
                raise UploadCancelled(f"暂存镜像在上传中被改写: {path}")
            self.client.complete_upload(file_id, upload_id, hashes, etags)
            new_fid = file_id
            self._status(f"上传完成: {path}")
        self._finish_upload(path, temp_path, parent_path, name, new_fid, size)

    def _progress_cb(self, tid, base: int):
        """分片 PUT 的字节回调：本片已传字节 + 片偏移 = 文件绝对进度。"""
        if tid is None:
            return None

        def cb(n):
            try:
                self.transfers.set_done(tid, base + n)
            except Exception:
                pass
        return cb

    def _put_parts(self, file_id, upload_id, part_infos, temp_path, size, path, preset_urls,
                   tid=None, guard=None):
        """取直链（create 自带 + 分批补齐）并逐片上传（每片 3 次重试 + 日志记账）。

        直链可为 str（普通 PUT）或 {uploadUrl, headers}（如夸克 OSS 签名头）。
        返回 {partNumber: ETag}（OSS 合并分片需要）。
        """
        def on_bytes_for(off):
            """每片的上传回调：先记进度（界面要看百分比 / 速度），再喂给传输面板。"""
            inner = self._progress_cb(tid, off)

            def cb(n):
                if self._upload_is_paused(path):
                    raise UploadPaused(path)      # 用户点了暂停
                if self._upload_is_cancelled(path):
                    raise UploadCancelled(path)   # 被 rename/覆盖保存掐断，尽快收手
                self._note_upload_bytes(path, off + n, size)
                if inner is not None:
                    inner(n)
            return cb

        url_map = dict(preset_urls)
        for batch_start in range(0, len(part_infos), 100):
            batch = part_infos[batch_start:batch_start + 100]
            missing = [pi for pi in batch if pi["partNumber"] not in url_map]
            if not missing:
                continue
            for u in self.client.get_upload_urls(file_id, upload_id, missing):
                url_map[u["partNumber"]] = u
        etags = {}
        for pi in part_infos:
            pnum = pi["partNumber"]
            off = pi["parallelHashCtx"]["partOffset"]
            plen = pi["partSize"]
            entry = url_map.get(pnum)
            if entry is None:
                raise Yun139Error("UPLOAD", f"分片 {pnum} 无直链")
            if isinstance(entry, dict):
                url = entry.get("uploadUrl")
                extra_headers = entry.get("headers")
            else:
                url = entry
                extra_headers = None
            try:
                etag = self._put_part_retry(url, temp_path, off, plen, extra_headers=extra_headers,
                                            on_bytes=on_bytes_for(off))
            except (UploadPaused, UploadCancelled):
                raise                      # 用户暂停/取消：别再刷新直链重试
            except Exception as exc:
                # 直链可能过期：刷新该分片直链再试一轮（大文件慢速上传必备）
                log.warning("part %s PUT 失败刷新直链重试: %s", pnum, exc)
                refreshed = self.client.get_upload_urls(file_id, upload_id, [pi])
                for u in refreshed:
                    url_map[u["partNumber"]] = u
                entry = url_map.get(pnum)
                if entry is None:
                    raise Yun139Error("UPLOAD", f"分片 {pnum} 直链刷新后仍为空")
                if isinstance(entry, dict):
                    url = entry.get("uploadUrl")
                    extra_headers = entry.get("headers")
                else:
                    url = entry
                    extra_headers = None
                etag = self._put_part_retry(url, temp_path, off, plen, extra_headers=extra_headers,
                                            on_bytes=on_bytes_for(off))
            if etag:
                etags[pnum] = etag
            if guard is not None and not guard():
                # 暂存镜像在传的过程中又被写了：这一轮的分片内容前后不一致，
                # 立刻放弃，让 worker 等文件稳定后整份重传（云端不会落坏文件）。
                raise UploadCancelled(f"暂存镜像在上传中被改写: {path}")
            self.journal.part_done(path, pnum)
            self._status(f"上传中 {path}: {min(off + plen, size) * 100 // max(1, size)}%")
        return etags

    def _put_part_retry(self, url: str, temp_path: str, offset: int, length: int, attempts: int = 3,
                        extra_headers: dict | None = None, on_bytes=None):
        """单片 PUT：网络抖动自动重试（分片上传幂等，重试安全）。

        ``on_bytes`` 每写入一段字节回调一次，用于界面显示实时上传进度与网速。
        """
        import requests as _rq
        last = None
        for k in range(attempts):
            if k:
                time.sleep(min(8, 2 ** k))
            sess = None
            resp = None
            try:
                sess = _rq.Session()
                sess.trust_env = False  # 直连
                headers = {"Content-Length": str(length)}
                if extra_headers:
                    headers.update(extra_headers)
                with open(temp_path, "rb") as f:
                    f.seek(offset)
                    resp = sess.put(url, data=_FileSlice(f, length, on_bytes), timeout=600,
                                    headers=headers)
                if resp.status_code in (200, 201, 204):
                    return resp.headers.get("ETag") or resp.headers.get("Etag")
                last = Yun139Error("PUT", f"分片上传失败 HTTP {resp.status_code}", resp.status_code)
            except (UploadPaused, UploadCancelled):
                # 暂停/取消不是网络抖动，重试只会白传：直接抛给 worker。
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

    def _settle_cloud_name(self, new_fid: str, parent_fid: str, name: str, old_fid):
        """确保云端文件最终名为 name。

        云端 /file/update 对占用名不报错而是静默加时间戳后缀，
        因此必须核验真实名字：不对则清理占用者（仅限自己的旧版本）后重试。
        """
        for i in range(8):
            try:
                items = self.client.list_dir(parent_fid)
            except Exception as exc:
                # 目录可能刚被删/刚被清空（测试和批量清理时常见），等一下就重试，不必刷警告
                log.info("settle list: %s", exc)
                time.sleep(0.6)
                continue
            me = next((it for it in items if it.get("fileId") == new_fid), None)
            if me is None:
                return                      # 文件不在列表（异常），放弃改名
            if me.get("name") == name:
                return                      # 已是目标名 ✓
            conflict = next((it for it in items
                             if it.get("name") == name and it.get("fileId") != new_fid), None)
            if conflict is not None:
                # 同名占位者：同一路径不可能有两个文件，它就是这份文件的旧副本
                #（覆盖保存 / 编辑器临时文件替换时尤其常见），丢进回收站再改名。
                try:
                    self.client.trash([conflict["fileId"]])   # 回收站可恢复
                except Yun139Error:
                    pass
                time.sleep(0.8)
            try:
                self.client.rename(new_fid, name)
            except Yun139Error as exc:
                log.warning("settle rename: %s", exc)
            time.sleep(0.6 + 0.4 * i)
        self._status(f"云端文件名暂未恢复为 {name}（内容完整）: " + name)

    def _finish_upload(self, path, temp_path, parent_path, name, new_fid, size):
        """上传收尾：落名、更新缓存、清日志、删临时镜像。"""
        with self._cache_lock:
            old_entry = self._ci_get(self._entries, self._norm(path))
        old_fid = old_entry.file_id if old_entry else None
        if old_fid:
            # 新版本马上落名，旧 id 会被回收站收走；让并行的读者立刻改走本地镜像
            self._forget_cloud_id(path, old_fid)
        parent = self._lookup(parent_path)
        if parent.file_id:
            self._settle_cloud_name(new_fid, parent.file_id, name, old_fid)
        # 更新缓存条目
        with self._cache_lock:
            p = self._norm(path)
            mt = time.time()
            new_entry = Entry(new_fid, name, False, size, mt, mt)
            self._entries[p] = new_entry
            d = self._dirs.get(parent_path)
            if d:
                d["items"][name] = new_entry
            self._entries_trim_locked()
        self.journal.finish(path)
        with self._upload_lock:
            # 进度/采样字典必须清：每文件约 8KB，长跑一个月就是上百 MB
            self._upload_size.pop(path, None)
            self._upload_bytes.pop(path, None)
            self._upload_samples.pop(path, None)
        # 清理本地临时镜像（已安全落云）
        try:
            if temp_path and os.path.exists(temp_path):
                os.remove(temp_path)
        except OSError:
            pass
        self._invalidate(parent_path, children=False)

    def _remember_upload_done(self, path: str, file_id):
        """记录「已上传」的 fileId，最多 UPLOAD_DONE_MAX 条（dict 插入序当 LRU）。

        长跑一个月，每个保存过的路径都会留一条；无上限就是内存泄漏。
        淘汰只丢掉这条「最近成功」缓存：upload_state() 还能回退到云端 entry 的
        file_id 和 journal 判定，不会把已上传的文件误报成未上传。
        """
        with self._upload_lock:
            self._upload_done.pop(path, None)      # 重新插到末尾 = 最近使用
            self._upload_done[path] = file_id
            while len(self._upload_done) > UPLOAD_DONE_MAX:
                self._upload_done.pop(next(iter(self._upload_done)), None)

    def upload_state(self, cloud_path: str):
        """给界面用的只读查询：这个文件到底传上去了没有？

        返回 ``(state, detail)``：
        - ``("done", file_id)`` 云端已有真实 fileId（进度条走完 ≠ 已上传，以此为准）
        - ``("pending", None)`` 还在队列里 / 正在传
        - ``("failed", 原因)`` 重试用尽
        - ``("unknown", None)`` 缓存里没有这个条目
        """
        p = self._canon(self._norm(cloud_path))
        with self._cache_lock:
            entry = self._ci_get(self._entries, p)
        with self._upload_lock:
            err = self._upload_errors.get(p)
            done_id = self._upload_done.get(p)
            busy = (p in self._uploading or p in self._pending_reupload
                    or p in self._upload_latest_temp)
            queued = self.journal.task(p) is not None
        if busy:
            # 还在队列里/正在传：哪怕之前传成功过也不能报 done（旧 fileId 是旧内容）
            return "pending", None
        if err:
            return "failed", err
        if done_id:
            return "done", done_id
        if entry is not None and entry.file_id:
            return "done", entry.file_id
        if entry is not None or queued:
            return "pending", None
        return "unknown", None

    def _note_upload_bytes(self, path: str, done: int, total: int):
        """分片 PUT 的实时回调：登记已上传字节，并留一份采样用于算速度。"""
        now = time.time()
        with self._upload_lock:
            self._upload_bytes[path] = done
            self._upload_size[path] = total
            self._upload_last_ts[path] = now
            samples = self._upload_samples.setdefault(path, [])
            samples.append((now, done))
            if len(samples) > 60:
                del samples[: len(samples) - 60]

    def upload_progress(self, cloud_path: str):
        """给界面用的上传进度（只读内存，不碰挂载盘）。

        返回 ``{"done", "total", "percent", "speed"}``；没有任何上传记录时返回 None。
        速度取「最近一次 ≥2 秒”的采样」算，避免分片切换瞬间跳成 0。
        """
        p = self._canon(self._norm(cloud_path))
        now = time.time()
        with self._upload_lock:
            total = int(self._upload_size.get(p) or 0)
            done = int(self._upload_bytes.get(p) or 0)
            samples = list(self._upload_samples.get(p) or [])
        if not total and not samples:
            return None
        speed = 0.0
        for ts, val in reversed(samples):
            if now - ts >= 2.0:
                dt = now - ts
                if dt > 0:
                    speed = max(0.0, (done - val) / dt)
                break
        pct = (done * 100.0 / total) if total else 0.0
        return {"done": done, "total": total,
                "percent": max(0.0, min(100.0, pct)), "speed": speed}

    _ORPHAN_TEMP_RE = re.compile(r"^(\d{10,16})_(?P<safe>.+)$")

    def _cloud_path_from_temp_name(self, filename: str):
        """把 `{毫秒}_{safe}` 形式的暂存文件名还原成云路径（尽力而为）。

        `_new_temp_path()` 的名字是 `f"{ms}_{safe}"`，其中 safe 把云路径里的
        非 `[alnum . _ - 空格]` 字符换成了 `_`。这里用根目录真实文件夹名做前缀
        还原：`DSH迁移\\a.zip` → safe `DSH迁移_a.zip`。
        """
        m = self._ORPHAN_TEMP_RE.match(filename)
        if not m:
            return None
        safe = m.group("safe")
        try:
            root_items = self._get_dir_items("\\")
        except Exception:
            return None
        for name in sorted(root_items.keys(), key=len, reverse=True):
            if safe == name:
                return "\\" + name
            if safe.startswith(name + "_"):
                return "\\" + name + "\\" + safe[len(name) + 1:]
        return "\\" + safe          # 根目录下的普通文件

    def _adopt_orphan_temps(self, limit: int = 20, min_age: float = 0.0):
        """把「journal 里没有、但看起来是待上传镜像」的暂存文件重新登记。

        2026-10-28 丢文件事故：233 MB 镜像躺在 temp 目录里、journal 是空的，
        重启后没人认领，过 24 小时还会被清扫。这里逐个核实：
        云端已有同名 → 仍登记进 journal 并 hold 保留待核对，绝不凭同名同大小删除本地镜像；
        云端没有 → 当成待上传续传（超大镜像只登记 hold，不自动上传）。

        min_age：只认领「已经静默这么多秒」的镜像，避免把正在写入的文件拿去传。
        """
        adopted = []
        pending = self.journal.pending()
        known_temps = {t.get("temp") for t in pending}
        known_paths = {t.get("cloud_path") for t in pending}
        try:
            names = os.listdir(self.temp_dir)
        except OSError:
            return adopted

        for fn in names:
            if len(adopted) >= limit:
                break
            fp = os.path.join(self.temp_dir, fn)
            if fp in known_temps:
                continue
            try:
                if not os.path.isfile(fp):
                    continue
                age = time.time() - os.path.getmtime(fp)
                if age > 7 * 86400:
                    continue
                if min_age and age < min_age:
                    continue
                size = os.path.getsize(fp)
            except OSError:
                continue
            if size <= 0:
                continue
            cloud_path = self._cloud_path_from_temp_name(fn)
            if not cloud_path or cloud_path in known_paths:
                continue
            if cloud_path.lower().endswith(".uploading"):
                # 归档端「先写 .uploading 再改名」留下的暂存镜像：按文件名还原出来的是
                # 平铺假路径，不能自动续传；但也不能直接删除未登记的本地文件，登记并 hold 待核对。
                if self.journal.ensure(cloud_path, fp, size):
                    adopted.append(cloud_path)
                self.journal.set_hold(cloud_path, True)
                self._status(f"发现未登记的归档中间镜像（.uploading），已登记保留待核对: {cloud_path}")
                log.warning("adopt orphan %s kept+held (.uploading, size=%d)", cloud_path, size)
                continue
            parent = self._parent(cloud_path)
            name = self._basename(cloud_path)
            try:
                items = self._get_dir_items(parent)
            except Exception as exc:
                log.info("adopt skip %s: %s", fn, exc)
                continue
            exist = self._ci_get(items, name) if items else None
            if exist is not None:
                # 安全加固：绝不凭“同名同 size”删除未登记的本地镜像！
                # 统一登记进 journal 并 hold 待核对，保留用户可能尚未上传的新版本。
                if self.journal.ensure(cloud_path, fp, size):
                    adopted.append(cloud_path)
                self.journal.set_hold(cloud_path, True)
                self._status(f"发现未登记镜像且云端同名存在，已登记保留待核对（不自动覆盖/删除）: {cloud_path}")
                log.warning("adopt orphan %s kept+held (cloud same-name exists, size=%d)", cloud_path, size)
                continue
            if self.journal.ensure(cloud_path, fp, size):
                adopted.append(cloud_path)
                if size > ORPHAN_AUTO_MAX:
                    # 旧会话留下的超大镜像（实测有个 7.7 GB 的）不能让挂载一上来就传
                    self.journal.set_hold(cloud_path, True)
                    self._status(f"发现未登记的超大上传镜像（{size / 1024**3:.1f} GB），"
                                 f"已登记但不自动续传: {cloud_path}")
                    log.warning("adopt orphan %s size=%d held (no auto upload)", cloud_path, size)
                else:
                    self._status(f"发现未登记的上传镜像，重新排队: {cloud_path}（{size} B）")
        return adopted

    def recover_pending_uploads(self):
        """启动恢复：孤儿镜像先认领，再把未完成上传重新排队（断点续传）。"""
        try:
            self._adopt_orphan_temps()
        except Exception:
            log.exception("adopt orphan temps failed")
        recovered = 0
        for t in self.journal.pending():
            cloud_path = t.get("cloud_path")
            temp = t.get("temp")
            if not temp or not os.path.exists(temp):
                self.journal.drop(cloud_path)
                continue
            if t.get("hold") or int(t.get("size") or 0) > ORPHAN_AUTO_MAX:
                self.journal.set_hold(cloud_path, True)
                self._status(f"跳过超大镜像（{(int(t.get('size') or 0)) / 1024**3:.1f} GB，"
                             f"不自动续传）: {cloud_path}")
                continue
            with self._upload_lock:
                if cloud_path in self._uploading:
                    continue
                self._upload_latest_temp[cloud_path] = temp
                self._uploading.add(cloud_path)
            self._upload_enqueue(cloud_path)
            recovered += 1
            self._status(f"恢复未完成上传: {cloud_path}（云端已有 "
                         f"{len(t.get('parts_done') or [])} 片）")
        self._sweep_temp()          # 认领完再扫，只清真正的垃圾
        self.start_watchdog()       # 常驻盯着，防止之后再有镜像没人认领
        # 7×24 长跑：镜像缓存必须有上限，否则一个月就是几十 GB（实测 26.9GB）
        try:
            self.enforce_cache_limit(reason="mount")
        except Exception:
            log.exception("cache limit check failed at mount")
        self.start_cache_guard()
        self.start_health_log()
        return recovered

    def _sweep_temp(self):
        """清扫陈旧临时文件（>24h 且不在续传日志中），防止磁盘慢慢被撑满。"""
        now = time.time()
        keep = {t.get("temp") for t in self.journal.pending()}
        try:
            for fn in os.listdir(self.temp_dir):
                fp = os.path.join(self.temp_dir, fn)
                if fp in keep:
                    continue
                try:
                    if os.path.isfile(fp) and now - os.path.getmtime(fp) > 24 * 3600:
                        os.remove(fp)
                except OSError:
                    pass
        except OSError:
            pass

    # ---------- 暂存镜像缓存配额 ----------

    def _cache_usage(self) -> dict:
        """统计暂存目录占用：{路径: (大小, mtime)}。

        上传镜像都是平铺在 temp_dir 下的一层文件（``<ms>_<云端路径>``），
        子目录只有 journal 等元数据，不参与淘汰。
        """
        files = {}
        try:
            for name in os.listdir(self.temp_dir):
                fp = os.path.join(self.temp_dir, name)
                try:
                    if os.path.isfile(fp):
                        st = os.stat(fp)
                        files[fp] = (st.st_size, st.st_mtime)
                except OSError:
                    continue
        except OSError:
            pass
        return files

    def _cache_protected(self) -> set:
        """这些镜像绝不能删：待续传的、正被写句柄打开的、正在/待上传的。

        但「续传」保护不能是永久的：重试耗尽的任务会一直躺在 journal 里，以前会把
        它们全部当护身符，20GB 配额因此永远兜不住（实测堆到 3.69GB）。
        超过 7 天的镜像允许被配额淘汰。
        """
        protected = set()
        cutoff = time.time() - 7 * 86400
        try:
            for t in self.journal.pending():
                tp = t.get("temp")
                if not tp:
                    continue
                try:
                    if os.path.getmtime(tp) >= cutoff:
                        protected.add(tp)
                except OSError:
                    protected.add(tp)
        except Exception:
            log.debug("cache: journal.pending failed", exc_info=True)
        try:
            for ctx in list(self._opens.values()):
                if getattr(ctx, "temp_path", None):
                    protected.add(ctx.temp_path)
        except Exception:
            pass
        with self._upload_lock:
            protected |= {p for p in self._upload_latest_temp.values() if p}
        return protected

    def enforce_cache_limit(self, limit: int | None = None, reason: str = "periodic") -> int:
        """暂存镜像总量超过配额时，按「最久未访问」淘汰，返回删除的文件数。

        ``_sweep_temp`` 只清 24 小时前的孤儿，长期跑下来镜像还是会堆到几十 GB
        （实测 26.9GB）；这里按配额兜底，且绝不碰还在队列里/正在写的镜像。
        """
        limit = cache_limit_bytes() if limit is None else limit
        files = self._cache_usage()
        total = sum(size for size, _ in files.values())
        if total <= limit:
            return 0
        protected = self._cache_protected()
        now = time.time()
        # 刚落的镜像可能正在写（写句柄还没关），给 60 秒宽限
        try:
            temp_owner = {t.get("temp"): t.get("cloud_path")
                          for t in self.journal.pending()
                          if t.get("temp") and t.get("cloud_path")}
        except Exception:
            temp_owner = {}
        candidates = sorted(
            (mtime, fp, size) for fp, (size, mtime) in files.items()
            if fp not in protected and now - mtime > 60)
        removed = freed = 0
        for _mtime, fp, size in candidates:
            if total <= limit:
                break
            try:
                os.remove(fp)
            except OSError as exc:
                log.debug("cache evict failed %s: %s", fp, exc)
                continue
            total -= size
            removed += 1
            freed += size
            owner = temp_owner.get(fp)
            if owner:
                # 镜像被配额淘汰：续传记录也摘掉，否则 journal 永远指向不存在的文件
                try:
                    self.journal.drop(owner)
                except Exception:
                    pass
        log.info("缓存清理(%s): 删除 %d 个文件，释放 %s，剩余 %s / 上限 %s",
                 reason, removed, fmt_gb(freed), fmt_gb(total), fmt_gb(limit))
        if removed:
            self._status(f"缓存清理：删除 {removed} 个旧镜像，释放 {fmt_gb(freed)}"
                         f"（剩余 {fmt_gb(total)}）")
        return removed

    def _cache_loop(self):
        while not self._cache_stop.wait(CACHE_CHECK_PERIOD):
            if self.stopping:
                return
            try:
                self.enforce_cache_limit(reason="periodic")
            except Exception:
                log.exception("cache limit check failed")
            try:
                self._trim_caches()
            except Exception:
                log.exception("memory cache trim failed")

    def start_cache_guard(self):
        if self._cache_thread is not None or self.stopping:
            return
        self._cache_thread = threading.Thread(
            target=self._cache_loop, name="cache-guard", daemon=True)
        self._cache_thread.start()
        log.info("cache guard started (limit=%s temp=%s)",
                 fmt_gb(cache_limit_bytes()), self.temp_dir)

    # ---------- 每日健康日志 ----------

    def _health_loop(self):
        # 先等一小时再写第一行：启动瞬间的数字没意义
        while not self._health_stop.wait(HEALTH_PERIOD):
            if self.stopping:
                return
            try:
                write_health_line(self, self.temp_dir)
            except Exception:
                log.exception("health log failed")

    def start_health_log(self):
        if self._health_thread is not None or self.stopping:
            return
        self._health_thread = threading.Thread(
            target=self._health_loop, name="health-log", daemon=True)
        self._health_thread.start()
        log.info("health log started (%s, every %.0fs)", health_log_path(), HEALTH_PERIOD)

    # ---------- 生命周期 ----------

    def flush_open_uploads(self, reason: str = "unmount", min_age: float = 0.0):
        """把「还开着的脏句柄」登记并排队，别让写到一半的内容静默丢失。

        2026-10-30 事故：局域网 SMB 源 Ctrl+V 进来 16.7 MB，镜像已经落盘，
        但 close() 没走到调度（远端 Explorer/SMB 会话把句柄留着不关），
        于是 journal 空、日志空、云端没有。卸载/退出时补一次，看门狗也会
        每 WATCHDOG_PERIOD 秒补一次（只用静默够久的，避免拿写到一半的镜像去传）。

        min_age：0 = 立刻补（卸载/退出用）；-1 = 按大小自动分档
        （<256 MB 等 15 s、≥256 MB 等 60 s，看门狗用）；>0 = 指定秒数。
        """
        n = 0
        try:
            ctxs = list(self._opens.values())
        except Exception:
            ctxs = []
        for ctx in ctxs:
            try:
                if not ctx.writable or not getattr(ctx, "dirty", False) or ctx.entry.is_dir:
                    continue
                if not ctx.temp_path or not os.path.exists(ctx.temp_path):
                    continue
                if self._is_staging_name(ctx.path):
                    continue    # 归档临时名：等 rename 后再传（见 _schedule_upload）
                # 已经在传 / 已排队的同一个镜像不要重复登记（看门狗每 10 秒来一次）
                with self._upload_lock:
                    if ctx.path in self._uploading:
                        continue
                    if self._upload_latest_temp.get(ctx.path) == ctx.temp_path:
                        continue
                if min_age < 0:
                    try:
                        size = os.path.getsize(ctx.temp_path)
                    except OSError:
                        continue
                    age = (WATCHDOG_BIG_AGE if size >= WATCHDOG_BIG_SIZE
                           else WATCHDOG_SMALL_AGE)
                else:
                    age = min_age
                if age > 0:
                    try:
                        if time.time() - os.path.getmtime(ctx.temp_path) < age:
                            continue        # 还在写，等它静默
                    except OSError:
                        continue
                # 同一句柄、同一份内容只补登记一次：上传完成后 latest_temp 会被清掉，
                # 但 ctx 仍处于 dirty（句柄没关），不记住指纹就会每 10 秒重传一遍。
                try:
                    st = os.stat(ctx.temp_path)
                    stamp = (st.st_size, st.st_mtime_ns)
                except OSError:
                    continue
                if getattr(ctx, "_flush_stamp", None) == stamp:
                    continue
                ctx._flush_stamp = stamp
                self._note_pending_upload(ctx)
                self._schedule_upload(ctx)
                n += 1
            except Exception:
                log.exception("flush open upload failed: %s", getattr(ctx, "path", "?"))
        if n:
            log.info("flush_open_uploads(%s): 补登记 %d 个未收尾的上传", reason, n)
            if reason == "watchdog":
                self._status(f"检测到 {n} 个已写完但没收到关闭通知的文件，开始上传")
            else:
                self._status(f"卸载前补登记 {n} 个未完成的上传，后台继续传")
        return n

    def _reap_stalled_uploads(self):
        """回收「卡死」的上传：超过 UPLOAD_STALL_SEC 没有进度的，强制释放并发位。

        2026-11-05 事故：两个 worker 卡在网络/文件调用里，`_upload_active` 一直是 2，
        `_upload_pump` 认为没空位，后续几百个片全排在队列里，界面 0 B/s。
        这里把并发位抢回来，让队列继续走；卡死的路径 60 秒后重新排队。
        """
        now = time.time()
        stalled = []
        with self._upload_q_lock:
            for p in list(self._upload_active_set):
                ts = self._upload_last_ts.get(p)
                if ts and now - ts > UPLOAD_STALL_SEC:
                    stalled.append(p)
        for p in stalled:
            log.warning("upload 卡死超过 %d 秒, 释放并发位: %s", UPLOAD_STALL_SEC, p)
            tid = self._upload_tid.get(p)
            if tid:
                try:
                    self.transfers.finish(tid, False, "上传卡住（%d 分钟无进度），稍后重排" % (UPLOAD_STALL_SEC // 60))
                except Exception:
                    pass
            with self._upload_q_lock:
                if p in self._upload_active_set:
                    self._upload_active_set.discard(p)
                    self._upload_active = max(0, self._upload_active - 1)
            self._stalled_uploads[p] = now
        if stalled:
            self._upload_pump()
        # 卡死的路径等 60 秒再重排（旧线程可能还在，避免两个线程同时传同一个文件）
        retry = [p for p, ts in list(self._stalled_uploads.items()) if now - ts > 60]
        for p in retry:
            self._stalled_uploads.pop(p, None)
            log.info("重新排队卡死的上传: %s", p)
            self._upload_enqueue(p)
        return len(stalled)

    def _reconcile_board(self) -> int:
        """面板里还挂着「等待中/上传中」、但上传队列里早已没有的任务：标失败并清映射。

        幽灵行的来源：文件写完后排队，随后被改名/覆盖取消、镜像被配额淘汰、
        或者工作线程拿到空 temp 直接返回——这些情况原来只把行留在面板上，
        数字永远不减（用户看到「251 个等待中」其实一个都没在传）。
        """
        n = 0
        with self._upload_q_lock:
            queued = set(self._upload_q_set)
            active = set(self._upload_active_set)
        with self._upload_lock:
            items = list(self._upload_tid.items())
            latest = dict(self._upload_latest_temp)
            paused = set(self._upload_paused)
        for path, tid in items:
            if path in queued or path in active or path in paused:
                continue
            temp = latest.get(path)
            if temp and os.path.exists(temp):
                continue
            self.transfers.finish(tid, False, "任务已失效（不在上传队列）")
            with self._upload_lock:
                if self._upload_tid.get(path) == tid:
                    self._upload_tid.pop(path, None)
            n += 1
        if n:
            log.info("reconcile board: 清理 %d 条僵尸任务行", n)
        return n

    def _prune_journal_missing(self) -> int:
        """续传日志里本地镜像已经不在的条目：运行时也清掉，别让「未完成」数字虚高。"""
        gone = 0
        for t in self.journal.pending():
            temp = t.get("temp")
            if temp and os.path.exists(temp):
                continue
            cloud_path = t.get("cloud_path")
            if not cloud_path:
                continue
            try:
                self.journal.drop(cloud_path)
                gone += 1
            except Exception:
                log.exception("journal drop failed: %s", cloud_path)
        if gone:
            log.info("journal: 运行时清理 %d 条无本地镜像的续传记录", gone)
        return gone

    def _watchdog_tick(self):
        """看门狗的单次动作（独立出来便于测试）。

        两条路都走：① 暂存目录里没登记过的镜像按文件名还原云路径收编；
        ② 还开着的写句柄（局域网 SMB 拷进来后远端不及时 close 的典型情况）
        只要镜像静默够久（<256 MB 15 秒、≥256 MB 60 秒）就补登记并上传——
        否则文件就永远躺在暂存目录里。
        """
        if self.stopping:
            return 0
        started = 0
        adopted = self._adopt_orphan_temps(limit=5, min_age=45.0)
        for cloud_path in adopted:
            with self._upload_lock:
                if cloud_path in self._uploading:
                    continue
                t = self.journal.task(cloud_path) or {}
                if t.get("hold"):
                    continue
                temp = t.get("temp")
                if not temp or not os.path.exists(temp):
                    continue
                self._upload_latest_temp[cloud_path] = temp
                self._uploading.add(cloud_path)
            self._upload_enqueue(cloud_path)
            started += 1
            log.info("watchdog: 收编并上传 %s", cloud_path)
        try:
            flushed = self.flush_open_uploads("watchdog", min_age=-1.0)
        except Exception:
            log.exception("watchdog flush open uploads failed")
            flushed = 0
        started += flushed
        try:
            self._reap_stalled_uploads()
        except Exception:
            log.exception("reap stalled uploads failed")
        try:
            self._reconcile_board()
            self._prune_journal_missing()
        except Exception:
            log.exception("reconcile board / prune journal failed")
        return started

    def _watchdog_loop(self):
        """每 WATCHDOG_PERIOD 秒看一次暂存目录：静默够久且没登记的上传镜像 → 收编并续传。

        覆盖所有「close 没被调用 / 进程被强杀 / 卸载时还没 close」的丢文件场景。
        """
        beats = 0
        while not self._watchdog_stop.wait(WATCHDOG_PERIOD):
            if self.stopping:
                return
            try:
                self._watchdog_tick()
            except Exception:
                log.exception("upload watchdog tick failed")
            beats += 1
            if beats % 180 == 0:      # 每 30 分钟一行，确认看门狗还活着
                with self._upload_q_lock:
                    active, queued = self._upload_active, len(self._upload_q)
                log.info("upload watchdog alive: active=%d queue=%d stalled=%d", active, queued, len(self._stalled_uploads))

    def start_watchdog(self):
        if self._watchdog_thread is not None or self.stopping:
            return
        self._watchdog_thread = threading.Thread(
            target=self._watchdog_loop, name="up-watchdog", daemon=True)
        self._watchdog_thread.start()
        log.info("upload watchdog started (temp=%s)", self.temp_dir)

    def shutdown(self, wait=True):
        self.stopping = True
        self._watchdog_stop.set()
        self._cache_stop.set()
        self._health_stop.set()
        # 退出前把合并缓冲里的分片进度落盘（最多几条脏数据，写一次很快）
        try:
            self.journal.flush()
        except Exception:
            log.exception("journal flush failed at shutdown")
        try:
            self._upload_pool.shutdown(wait=bool(wait), cancel_futures=not bool(wait))
        except Exception:
            log.exception("upload pool shutdown failed")
        try:
            net_pool = getattr(self, "_net_pool", None)
            if net_pool is not None:
                net_pool.shutdown(wait=False, cancel_futures=True)
        except Exception:
            log.exception("net pool shutdown failed")
        threads = [
            getattr(self, "_watchdog_thread", None),
            getattr(self, "_cache_thread", None),
            getattr(self, "_health_thread", None),
        ]
        for th in threads:
            if th is not None and th.is_alive():
                try:
                    th.join(timeout=2.0)
                except Exception:
                    pass


class _FileSlice:
    """文件切片只读流（用于 PUT 分片）。

    暂停/取消是在 on_bytes 回调里判定的，但 requests 读文件时不能「半路抛出」
    ——直接抛会被这里吞掉（本次上传其实还在继续）。所以把异常记下来，由下一次
    read() 重新抛出：请求体每读一次就是 8KB 左右，暂停/取消基本立刻生效，
    不用等 100MB 的分片传完（那片可能已经白传几十 MB）。
    """

    def __init__(self, fh, remaining, on_bytes=None):
        self.fh = fh
        self.remaining = remaining
        self.on_bytes = on_bytes
        self._pending_exc = None

    def read(self, size=-1):
        if self._pending_exc is not None:
            exc, self._pending_exc = self._pending_exc, None
            raise exc
        if self.remaining <= 0:
            return b""
        n = self.remaining if size is None or size < 0 else min(size, self.remaining)
        data = self.fh.read(n)
        self.remaining -= len(data)
        if self.on_bytes is not None and data:
            try:
                self.on_bytes(len(data))
            except Exception as exc:
                # 本批字节照常返回（截断当前 read 会让 PUT 内容出错），
                # 异常丢给下一次 read，尽快中断这次请求。
                self._pending_exc = exc
        return data


def mount_cloud_disk(client: Yun139Client, mountpoint: str, label: str, temp_dir: str,
                     status_cb=None, alert_cb=None, debug=False,
                     dispatcher_count=8, mount_timeout=12.0,
                     prewarm_deadline=PREWARM_DEADLINE):
    """创建并启动挂载。返回 (fs, operations)。

    关键顺序：先预热根目录（网络等待全部在卷创建之前完成），再挂载。这样即使
    网络很慢，用户看到的只是「挂载失败」提示，而不是一个打不开且会拖死系统的盘符。
    """
    ops = Cloud139Operations(client, label, temp_dir, status_cb, alert_cb=alert_cb)
    try:
        ops.prewarm(prewarm_deadline)
    except NetTimeout as exc:
        ops.shutdown(wait=False)
        raise Yun139Error("PREWARM", f"挂载前读取目录失败：{exc}，请检查网络后重试") from None
    except Exception:
        ops.shutdown(wait=False)
        raise

    fs = FileSystem(
        mountpoint,
        ops,
        dispatcher_count=dispatcher_count,  # 派发线程不宜过多：网络等待占满后易假死
        mount_timeout=mount_timeout,
        sector_size=512,
        sectors_per_allocation_unit=1,
        volume_creation_time=filetime_now(),
        volume_serial_number=0,
        file_info_timeout=1000,
        case_sensitive_search=0,
        case_preserved_names=1,
        unicode_on_disk=1,
        persistent_acls=1,
        post_cleanup_when_modified_only=1,
        um_file_context_is_user_context2=1,
        pass_query_directory_file_name=1,
        file_system_name="Cloud139Mount",
        debug=debug,
    )
    try:
        fs.start()
    except Exception:
        ops.shutdown(wait=False)
        raise
    return fs, ops

def clear_account_cache(dirpath: str):
    """清空一个账号的暂存镜像（仅允许 token_store.APP_DIR 下的 mount_temp_* 目录）。

    保留 upload_queue.json（里面还有镜像的任务仍可续传）。
    返回 (删除文件数, 释放字节数)。
    """
    import token_store

    base = os.path.abspath(str(token_store.APP_DIR))
    target = os.path.abspath(str(dirpath or ""))
    try:
        common = os.path.commonpath([base, target])
    except ValueError:
        raise ValueError(f"拒绝清理非法挂载缓存目录: {dirpath!r}")
    if common != base or target == base or not os.path.basename(target).startswith("mount_temp_"):
        raise ValueError(f"拒绝清理非挂载缓存目录: {dirpath!r}")
    if not os.path.isdir(target):
        return 0, 0
    removed = 0
    freed = 0
    try:
        for entry in os.scandir(target):
            if not entry.is_file() or entry.name == "upload_queue.json":
                continue
            try:
                size = entry.stat().st_size
                os.remove(entry.path)
                removed += 1
                freed += size
            except OSError:
                pass
    except OSError:
        pass
    jp = os.path.join(target, "upload_queue.json")
    try:
        with open(jp, "r", encoding="utf-8") as f:
            data = json.load(f)
        tasks = data.get("tasks") or []
        keep = [t for t in tasks
                if (t.get("temp") and os.path.exists(t.get("temp")))]
        if len(keep) != len(tasks):
            tmp = jp + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"tasks": keep}, f, ensure_ascii=False)
            os.replace(tmp, jp)
    except Exception:
        pass
    return removed, freed
