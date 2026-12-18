# -*- coding: utf-8 -*-
"""camera_backup.py — 移动爱家监控回放自动备份引擎（直传移动云盘通道，无需挂载盘）。

在原 CMCC-SHEXIANGTOU-CTOU `pb_archive.py` 实战逻辑基础上升级：
- 彻底摆脱 WinFsp 挂载盘与本地二次拷贝，下载并封装 MP4 后直接通过
  `DirectTransferEngine`（移动云盘 `/hcy` PC 通道）执行 SHA256 秒传 / 分片直传；
- 拿到云端 `fileId` 即刻确认落云并清理本地临时文件；
- 保留全部生产级可靠性策略：
  * 连续归档 (continuous) & 整日冷备份 (cold) 双模式 + 每日定时自动冷备份 + 跨天漏传补齐
  * 区间覆盖 >=80% 去重（免疫平台段起点漂移）
  * ffmpeg `-rw_timeout 30s` + 180s 无进度看门狗 + 慢流 4x/8x 自动延长重试
  * HEVC `hvc1` 标签 + G.711/PCM 自动转 AAC + `+faststart`
  * 断片判定（>=15% 且 >=60s 按实际归档并标 partial，支持一键重下且仅更大才覆盖）
  * 云端直接 `list_dir` 复查缺失 & 直接 `trash` 清理过期日期目录 & 直传带宽测速
"""
from __future__ import annotations

import csv
import json
import logging
import os
import queue
import re
import shutil
import subprocess
import threading
import time
import urllib.request
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Callable, Optional
from urllib.parse import urljoin, urlsplit

import requests

try:
    import certifi  # type: ignore
except Exception:  # pragma: no cover - certifi 随 requests 安装，缺失时回退系统默认 CA
    certifi = None

from direct_transfer import (
    DirectTransferEngine,
    TransferCancelled,
    TransferPaused,
    _norm_cloud_path,
)
from dingtalk_notifier import DingTalkNotifier, render_daily_markdown
from yun139_client import TokenExpiredError, Yun139Error, sanitize_log_text

log = logging.getLogger("camera_backup")

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/155.0.0.0 Safari/537.36"
)
CREATE_NO_WINDOW = 0x08000000 if os.name == "nt" else 0
BELOW_NORMAL_PRIORITY_CLASS = 0x00004000
# 云电脑专项：拉流/转封装子进程降低优先级，避免抢占远程桌面 vCPU
LOW_PRIORITY_CREATE_FLAGS = (CREATE_NO_WINDOW | BELOW_NORMAL_PRIORITY_CLASS) if os.name == "nt" else 0
_DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

DEFAULT_CONFIG = {
    "enabled": True,
    "mode": "continuous",             # continuous=时刻自动归档 / cold=整日冷备份
    "paused": False,
    "target_account": "",             # 接收备份的移动云盘账号（空=自动选第一个已登录账号）
    "cloud_root_dir": "摄像头回放",    # 云端保存根目录，实际路径 /<cloud_root_dir>/<设备>/<日期>/
    "retain_days": 3,                 # 摄像头云存储保留天数（精确到秒过期）
    "safe_minutes": 10,               # 安全期（分钟）：录完 10 分钟立刻抓取，确保爱家云端已完全生成落盘，仍留足 ~71.8h 抢救窗口
    "slice_min": 30,                  # 每片分钟数（5-1440，3天云存强烈建议 30 分钟）
    "overlap_sec": 2,                 # 相邻切片前后各重叠 2 秒，彻底消除关键帧边界丢秒
    "scan_min": 3,                    # 扫描与补漏周期（分钟）
    "retry_max": 3,                   # 常规重试阈值（3天有效期内仍按退避持续重试，绝不放弃）
    "retry_delay_min": 3,             # 初始失败重试退避（分钟，指数退避上限 30 分钟）
    "keep_local_hours": 24,           # 残留临时 .ts 清理时长
    "tmp_max_gb": 5,                  # 拉流临时目录 archive_tmp 大小上限（GB）
    "cache_max_gb": 10,               # 待上传本地防崩溃缓存池 pending_uploads 上限（GB）
    "min_free_gb": 5,                 # 本地磁盘最小剩余空间保护（GB）
    "margin_hours": 0,                # 全窗口扫到 72h-3min，一秒都不提前放弃
    "deep_margin_hours": 0,           # 深扫同样扫到 72h-3min
    "day_auto": True,                 # 冷备份模式：每日定时整日冷备份
    "day_hour": 1,                    # 每日自动冷备份小时（0-23）
    "day_lag": 1,                     # 备份几天前（1=昨天）
    "cold_repair_min": 10,            # 冷备份模式查漏重试间隔（分钟）
    "upload_schedule_enabled": False, # 是否开启定时窗口自动上传（关闭=随时后台直传）
    "upload_start_hour": 0,           # 定时上传开始小时（0-23）
    "upload_end_hour": 8,             # 定时上传结束小时（0-23，支持跨午夜如 23->7）
    "upload_emergency_pct": 85,       # 非上传时段本地缓存超过此百分比自动临时放行防撑爆（0=关闭）
    "upload_limit_mbs": 0.0,          # 全局上传限速（MB/s，0=不限速；云电脑推荐预留约25%上行余量）
    "upload_workers": 2,              # 云盘后台直传并发数（1-4 路，默认 2 路）
    "tmp_dir": "",                    # 自定义临时目录（空=数据目录/archive_tmp）
    "devices": [],                    # 空=全部有云存储的摄像头
    "cloud_keep_days": 30,            # 云盘保留天数（0=永不删除）
    "order_mode": "time",             # time=按最临近过期优先轮转 / camera=按摄像头顺序
    "workers": 2,                     # 同时拉流转封装并发路数（1-6）
    "speedtest_url": "https://yun.mcloud.139.com/hongseyunpan/2.43G.zip",
    "speedtest_seconds": 8,
    "speedtest_upload_mb": 40,        # 直传上传测速大小（MB）
}

LOG_MAX_BYTES = 5 * 1024 * 1024
STATE_MAX_DONE = 20000
STATE_MAX_FAIL = 5000
LOG_READ_MAX_RECORDS = 50000

CONFIG_RANGES = {
    "retain_days": (1, 30),
    "safe_minutes": (2, 1440),
    "slice_min": (5, 1440),
    "overlap_sec": (0, 10),
    "scan_min": (1, 1440),
    "retry_max": (0, 20),
    "retry_delay_min": (1, 1440),
    "keep_local_hours": (0, 168),
    "tmp_max_gb": (1, 50),
    "cache_max_gb": (2, 200),
    "min_free_gb": (1, 1024),
    "cloud_keep_days": (0, 365),
    "workers": (1, 6),
    "upload_workers": (1, 4),
    "upload_limit_mbs": (0.0, 500.0),
    "speedtest_seconds": (3, 30),
    "speedtest_upload_mb": (5, 200),
    "margin_hours": (0, 24),
    "deep_margin_hours": (0, 12),
    "day_hour": (0, 23),
    "day_lag": (1, 3),
    "cold_repair_min": (0, 180),
    "upload_start_hour": (0, 23),
    "upload_end_hour": (0, 23),
    "upload_emergency_pct": (0, 99),
}


def find_ffmpeg() -> str:
    """定位可用的 ffmpeg.exe（优先 imageio-ffmpeg，再查程序目录与 PATH）。"""
    try:
        import imageio_ffmpeg  # type: ignore

        p = imageio_ffmpeg.get_ffmpeg_exe()
        if p and os.path.isfile(p):
            return p
    except Exception:
        pass
    import sys

    bases = [
        getattr(sys, "_MEIPASS", None),
        os.path.dirname(os.path.abspath(__file__)),
        os.path.dirname(sys.executable),
    ]
    for b in bases:
        if not b:
            continue
        cand = os.path.join(b, "ffmpeg.exe" if os.name == "nt" else "ffmpeg")
        if os.path.isfile(cand):
            return cand
    found = shutil.which("ffmpeg")
    if found and os.path.isfile(found):
        return found
    return ""


def _fmt(ts, fmt="%m-%d %H:%M:%S") -> str:
    return time.strftime(fmt, time.localtime(ts))


def _safe_name(s: str, fallback: str = "device") -> str:
    s = (s or "").strip()
    out = []
    for ch in s:
        if ch in '<>:"/\\|?*' or ord(ch) < 32:
            out.append("_")
        else:
            out.append(ch)
    s = "".join(out).strip(" .")
    return (s or fallback)[:60]


def _free_bytes(path: str) -> int:
    try:
        return int(shutil.disk_usage(path).free)
    except Exception:
        return 0


def speedtest_download(url: str, seconds: float = 8.0, max_bytes: int = 800 * 1024 * 1024) -> dict:
    """下载测速（强制直连不走死代理）。"""
    t0 = time.time()
    n = 0
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
    with _DIRECT_OPENER.open(req, timeout=15) as r:
        while True:
            chunk = r.read(256 * 1024)
            if not chunk:
                break
            n += len(chunk)
            el = time.time() - t0
            if el >= seconds or n >= max_bytes:
                break
    el = max(0.001, time.time() - t0)
    return {
        "ok": True,
        "mbps": round(n / el / 1048576.0, 2),
        "bytes": n,
        "secs": round(el, 2),
        "url": url,
    }


def recommend_cache_and_concurrency(
    down_mbs: float,
    up_mbs: float,
    cameras: int = 1,
    gb_per_hour_per_cam: float = 0.45,
    slice_min: int = 30,
    disk_free_gb: float = 0.0,
    retain_days: int = 3,
    crash_tolerance_hours: int = 24,
    upload_window_hours: int = 24,
) -> dict:
    """一键智能推荐核心算法：综合摄像头数、实测码率、云存天数、崩溃发现容忍时长、定时上传窗口与带宽。

    核心目标：即使软件崩溃 `crash_tolerance_hours`（如 24 小时）后才发现，仍能把最老临期录像
    第一时间全速抢救到本地防崩溃缓存池，再由后台实时/定时通道从容传完，做到一秒不漏。
    """
    import math

    cams = max(1, min(64, int(cameras or 1)))
    down = max(0.1, float(down_mbs or 0.1))
    up = max(0.1, float(up_mbs or 0.1))
    gb_h = max(0.05, float(gb_per_hour_per_cam or 0.45))
    s_min = max(5, min(1440, int(slice_min or 30)))
    r_days = max(1, min(30, int(retain_days or 3)))
    crash_h = max(1, min(r_days * 24 - 1, int(crash_tolerance_hours or 24)))
    up_win_h = max(1, min(24, int(upload_window_hours or 24)))

    eff_down = down * 0.85
    if up < 1.0:
        upload_limit_mbs = round(max(0.5, up * 0.75), 1)
    else:
        upload_limit_mbs = round(max(1.0, up * 0.75), 1)
    eff_up = min(up * 0.80, upload_limit_mbs)
    if up <= 0.1:
        eff_up = 0.08

    produce_gb_hour = cams * gb_h
    produce_gb_day = produce_gb_hour * 24.0
    retain_total_gb = produce_gb_day * r_days
    produce_mbs = produce_gb_hour * 1024.0 / 3600.0
    slice_mb = gb_h * 1024.0 * (s_min / 60.0)

    # 考虑定时上传窗口后的「日均可上传容量」（统一使用与 upload_limit_mbs 对齐后的 eff_up）
    daily_upload_cap_gb = eff_up * 3600.0 * up_win_h / 1024.0
    up_ratio = daily_upload_cap_gb / max(0.01, produce_gb_day)
    down_ratio = eff_down / max(0.001, produce_mbs)

    # 崩溃 crash_h 小时后重启：需要补追的总量、抢救落盘耗时、距离 72h 过期还剩多少小时
    catchup_gb = produce_gb_hour * crash_h
    survival_left_h = max(1.0, r_days * 24.0 - crash_h)
    # 移动爱家 HLS 单路实测约 2.5–3.0 MB/s；按 2.8 MB/s 估算可并发的拉流路数
    by_down = max(1, min(6, int(round(eff_down / 2.8)) or 1))
    by_up = max(2 if cams >= 4 else 1, min(6, int(round(eff_up / 1.5)) + 1))
    workers = max(1, min(6, cams, by_down, max(by_up, 2 if crash_h >= 12 else 1)))
    real_pull_mbs = min(eff_down, workers * 3.0)
    catchup_dl_hours = (catchup_gb * 1024.0) / max(0.1, real_pull_mbs * 3600.0)

    # 推荐上传并发：多摄像头高上行用 3 路聚合，应对云盘单连接限速；单摄像头低上行 1 路即可
    if cams == 1 and up < 2.0:
        upload_workers = 1
    elif cams >= 6 and up >= 4.0:
        upload_workers = 3
    else:
        upload_workers = 2

    # 拉流临时缓存 (archive_tmp)：按白天峰值切片安全基线估算，防夜间低码率样本误判
    eff_slice_mb = max(slice_mb, 250.0 * (s_min / 30.0))
    tmp_max_gb = max(4, min(50, int(math.ceil(workers * eff_slice_mb * 4.5 / 1024.0)) + 1))

    # 崩溃保护待上传缓存池 (pending_uploads)：
    # ① 定时上传模式：非上传时段 (24 - up_win_h) 小时全量录像必须装得下（×1.25 余量）
    idle_upload_h = max(0, 24 - up_win_h)
    sched_need_gb = produce_gb_hour * idle_upload_h * 1.25
    # ② 崩溃补追抢救期：全速拉流领先上传的净积压（确保先抢救完本地不卡住下载！）
    net_pull_lead_mbs = max(0.0, real_pull_mbs - (eff_up if up_win_h == 24 else 0.0))
    rescue_burst_gb = min(catchup_gb, net_pull_lead_mbs * catchup_dl_hours * 3600.0 / 1024.0) + produce_gb_hour * 4.0

    if up_ratio < 1.0 or down_ratio < 1.0:
        level = "danger"
        if up_ratio < 1.0:
            extra_hint = (
                f"（当前每天仅允许上传 {up_win_h} 小时，最多可传 {daily_upload_cap_gb:.1f} GB/天，小于日产 {produce_gb_day:.1f} GB/天；"
                f"请改用「全天随时后台上传」或延长定时上传时段！）"
                if up_win_h < 24
                else f"（有效上行 {eff_up:.2f} MB/s < 总产流 {produce_mbs:.2f} MB/s，需升级上行宽带、减少摄像头或降画质）"
            )
            summary = f"严重警告：日上传能力({daily_upload_cap_gb:.1f} GB) 不足日产录像({produce_gb_day:.1f} GB)！{extra_hint}"
        else:
            summary = f"严重警告：有效下行 {eff_down:.2f} MB/s 小于总产流 {produce_mbs:.2f} MB/s，无法追上录像产出！"
        raw_cache_gb = max(catchup_gb, sched_need_gb, produce_gb_day)
    elif catchup_dl_hours >= survival_left_h * 0.7:
        level = "warn"
        summary = (
            f"抢救窗口偏紧：若崩溃 {crash_h} 小时才发现，需补追 {catchup_gb:.1f} GB（拉盘约 {catchup_dl_hours:.1f}h，"
            f"剩余保命期 {survival_left_h:.0f}h），建议开足拉流并发并预留充足本地缓存池。"
        )
        raw_cache_gb = max(rescue_burst_gb, sched_need_gb, produce_gb_hour * 12.0)
    elif up_ratio < 1.5:
        level = "warn"
        summary = (
            f"上行余量偏紧（日可传 {daily_upload_cap_gb:.1f} GB ≈ 日产的 {up_ratio:.2f} 倍）："
            f"崩溃 {crash_h}h 补追 {catchup_gb:.1f} GB 仅需 {catchup_dl_hours:.1f}h 即可抢救落盘，建议按推荐调大崩溃保护缓存池兜底。"
        )
        raw_cache_gb = max(rescue_burst_gb, sched_need_gb, produce_gb_hour * 12.0)
    else:
        level = "ok"
        summary = (
            f"配置充裕（日产 {produce_gb_day:.1f} GB · 日可传 {daily_upload_cap_gb:.1f} GB = {up_ratio:.2f} 倍余量）："
            f"即使软件崩溃 {crash_h} 小时后才发现，重启约 {catchup_dl_hours:.1f} 小时即可全部抢救落本地缓存（距过期仍余 {survival_left_h:.0f}h），稳保一秒不漏！"
        )
        effective_gbh = max(produce_gb_hour, cams * 0.18 if gb_h < 0.18 else produce_gb_hour)
        raw_cache_gb = max(rescue_burst_gb, sched_need_gb, effective_gbh * 4.0 + 4.0)

    cache_max_gb = max(10, min(200, int(math.ceil(raw_cache_gb))))
    min_free_gb = max(5, tmp_max_gb)

    disk_warning = ""
    if disk_free_gb > 0 and (cache_max_gb + min_free_gb) > disk_free_gb * 0.85:
        safe_cap = max(5, int(disk_free_gb * 0.75) - min_free_gb)
        disk_warning = (
            f"当前缓存盘仅剩 {disk_free_gb:.1f} GB，推荐缓存({cache_max_gb} GB) + 保护空间({min_free_gb} GB) 偏紧；"
            f"建议在设置中改用更大空间磁盘，或暂将缓存上限设为 {safe_cap} GB。"
        )

    if upload_workers == 3:
        upload_workers_reason = (
            f"{cams} 台摄像头 ≥6 且上行 {up:.1f} MB/s ≥4.0 MB/s：多路并发聚合上行，应对移动云盘单连接限速 → 推荐 3 路"
        )
    elif upload_workers == 1:
        upload_workers_reason = f"单摄像头且上行 {up:.1f} MB/s <2.0 MB/s：1 路直传即可满足 → 推荐 1 路"
    else:
        upload_workers_reason = f"当前 {cams} 台摄像头 · 上行 {up:.1f} MB/s：常规场景 2 路平衡稳定 → 推荐 2 路"

    return {
        "level": level,
        "summary": summary,
        "eff_down_mbs": round(eff_down, 2),
        "eff_up_mbs": round(eff_up, 2),
        "produce_mbs": round(produce_mbs, 2),
        "produce_gb_hour": round(produce_gb_hour, 2),
        "produce_gb_day": round(produce_gb_day, 1),
        "retain_total_gb": round(retain_total_gb, 1),
        "daily_upload_cap_gb": round(daily_upload_cap_gb, 1),
        "catchup_gb": round(catchup_gb, 1),
        "catchup_dl_hours": round(catchup_dl_hours, 1),
        "survival_left_h": round(survival_left_h, 1),
        "slice_mb": round(slice_mb, 1),
        "up_ratio": round(up_ratio, 2),
        "down_ratio": round(down_ratio, 2),
        "workers": workers,
        "upload_workers": upload_workers,
        "slice_min": 30,
        "safe_minutes": 10,
        "upload_limit_mbs": upload_limit_mbs,
        "tmp_max_gb": tmp_max_gb,
        "cache_max_gb": cache_max_gb,
        "min_free_gb": min_free_gb,
        "disk_warning": disk_warning,
        "reasons": {
            "workers": f"按 {eff_down:.1f} MB/s 有效下行（每路拉流约 2.8–3.0 MB/s）与 {cams} 台摄像头匹配，推荐 {workers} 路并发（补追 {catchup_gb:.1f} GB 仅需约 {catchup_dl_hours:.1f}h）",
            "upload_workers": upload_workers_reason,
            "upload_limit_mbs": f"按有效上行 {float(up_mbs or 0.0):.1f} MB/s 的 75% 限速 → 预留约 25% 上行给云电脑远程桌面与 TCP ACK",
            "tmp_max_gb": f"{workers} 路并发 × 白天峰值切片双份封装(.ts+.mp4)及重拉余量 → 推荐 {tmp_max_gb} GB",
            "cache_max_gb": (
                f"需兜住定时非上传({idle_upload_h}h={sched_need_gb:.1f} GB)与崩溃 {crash_h}h 抢救峰值 → 推荐 {cache_max_gb} GB"
                if idle_upload_h > 0
                else f"需兜住崩溃 {crash_h}h 后高速拉盘领先上传的积压峰值 → 推荐 {cache_max_gb} GB"
            ),
            "min_free_gb": f"至少保留 {min_free_gb} GB 磁盘余量防止写满系统盘",
        },
    }


def recommend_speed(down_mbps, up_mbps, cameras: int = 0) -> dict:
    """按直传测速结果推荐最优并发数（与一键智能推荐共用每路 ~2.8MB/s 口径）。"""
    out = {"workers": None, "basis": {}}
    d = float(down_mbps or 0)
    u = float(up_mbps or 0)
    if d > 0:
        w = max(1, min(4, int(round(d / 2.8)) or 1))
        if cameras:
            w = max(1, min(w, int(cameras)))
        out["workers"] = w
        out["basis"]["down"] = f"下行 {d:.1f} MB/s ÷ 每路约 2.8 MB/s"
    if u > 0:
        by_up = max(1, min(4, max(1, int(round(u / 2.0)))))
        out["workers"] = by_up if out["workers"] is None else min(out["workers"], by_up)
        if cameras:
            out["workers"] = max(1, min(out["workers"], int(cameras)))
        out["basis"]["up"] = f"云盘直传上行 {u:.1f} MB/s，建议并发 {out['workers']} 路"
    return out


class CameraBackupManager:
    """监控回放直传移动云盘自动备份调度器。"""

    def __init__(
        self,
        data_dir: str,
        yk,
        transfer_engine: DirectTransferEngine,
        ffmpeg_getter: Callable[[], str] = find_ffmpeg,
        names_getter: Optional[Callable[[], dict]] = None,
        log_cb: Optional[Callable[[str], None]] = None,
        notifier: Optional[DingTalkNotifier] = None,
    ):
        self.data_dir = data_dir
        self.yk = yk
        self.transfer = transfer_engine
        self.ff = ffmpeg_getter
        self.names = names_getter or (lambda: {})
        self.log = log_cb or (lambda msg: log.info("%s", msg))
        self.notifier = notifier or DingTalkNotifier(
            data_dir=self.data_dir,
            report_provider=self.get_daily_upload_report,
            sys_status_provider=self.get_system_status,
            log_cb=self.log,
            auto_start=False,
        )
        try:
            if getattr(self.notifier, "report_provider", None) is None:
                self.notifier.report_provider = self.get_daily_upload_report
            if getattr(self.notifier, "sys_status_provider", None) is None:
                self.notifier.sys_status_provider = self.get_system_status
            self.notifier.on_failure_notified = self._on_dingtalk_failure_notified
        except Exception:
            pass

        os.makedirs(self.data_dir, exist_ok=True)
        self.tmp_dir = os.path.join(self.data_dir, "archive_tmp")
        os.makedirs(self.tmp_dir, exist_ok=True)

        self.cfg_file = os.path.join(self.data_dir, "archive_config.json")
        self.state_file = os.path.join(self.data_dir, "archive_state.json")
        self.log_file = os.path.join(self.data_dir, "archive_log.jsonl")

        self.lock = threading.RLock()
        self.cfg = self._load_json(self.cfg_file, dict(DEFAULT_CONFIG))
        for k, v in DEFAULT_CONFIG.items():
            self.cfg.setdefault(k, v)
        self.state = self._load_json(self.state_file, {"done": {}, "fail": {}})
        self.state.setdefault("done", {})
        self.state.setdefault("fail", {})

        custom_tmp = (self.cfg.get("tmp_dir") or "").strip()
        if custom_tmp:
            try:
                os.makedirs(custom_tmp, exist_ok=True)
                self.tmp_dir = custom_tmp
            except OSError:
                pass

        self.log_lock = threading.Lock()
        self.q: queue.PriorityQueue = queue.PriorityQueue()
        self._q_seq = 0
        self.queued: set[str] = set()
        self.active: dict[int, dict] = {}
        self._inflight_reserve: dict[int, int] = {}  # worker_idx -> 预留字节数，防并发超发突破缓存上限
        self._dup_mac_suffixes: dict[str, str] = {}  # 多账号同名摄像头自动消歧后缀
        self._wlock = threading.Lock()
        self._workers: dict[int, threading.Thread] = {}
        self._worker_stop: set[int] = set()
        self._procs_lock = threading.Lock()
        self._active_procs: set = set()
        self._active_hls_dirs: set[str] = set()

        self.scanning = False
        self.last_scan = 0.0
        self.next_scan = 0.0
        self.auth_lost = False
        self.cloud_auth_lost = False
        self._last_save = 0.0
        self._last_cloud_verify_ts: float = 0.0
        self._cloud_verify_interval_sec: int = 1800
        self._cloud_verify_busy: bool = False
        self._start_ts: float = time.time()
        self.devices_seen = {"total": 0, "cloud": 0, "ts": 0}
        self._probed_per_bps: dict[str, float] = {}
        self._probed_per_src: dict[str, str] = {}
        self._probed_avg_bps: float = 0.0
        self._probed_bitrate_source: str = ""
        self.speed = {
            "ts": 0,
            "running": False,
            "phase": "",
            "down": None,
            "up": None,
            "rec": {},
            "err": "",
            "cameras": 0,
        }
        self.cloud = {"ok": 0, "missing": 0, "ts": 0}
        self.last_cleanup = 0.0
        self.cleaning = False
        self._cleanup_day = ""
        self.last_error = ""
        self.stats = {"day": time.strftime("%Y-%m-%d"), "ok": 0, "fail": 0, "bytes": 0}
        self.started = False
        self._stop = False
        self._state_dirty = False
        self._threads: list[threading.Thread] = []
        self._day_running = False
        self._day_warn_ts = 0.0
        self._day_next_try = 0.0
        self._last_repair = 0.0
        # 绑定崩溃恢复后的回写回调、上传失败回调、真实 401 通知、已归档查询与定时上传窗口门禁
        if self.transfer.on_backup_recovered_done is None:
            self.transfer.on_backup_recovered_done = self.mark_recovered_upload_done
        if getattr(self.transfer, "on_backup_upload_failed", None) is None:
            self.transfer.on_backup_upload_failed = self._on_backup_upload_failed
        if getattr(self.transfer, "on_cloud_auth_lost", None) is None:
            self.transfer.on_cloud_auth_lost = self._on_cloud_auth_lost
        self.transfer.is_backup_done = self.is_job_done
        self.transfer.backup_upload_gate = self.check_backup_upload_allowed
        try:
            if hasattr(self.transfer, "set_upload_limit_mbs"):
                self.transfer.set_upload_limit_mbs(float(self.cfg.get("upload_limit_mbs", 0.0) or 0.0))
        except Exception:
            pass
        try:
            if hasattr(self.transfer, "set_max_workers"):
                self.transfer.set_max_workers(int(self.cfg.get("upload_workers", 2) or 2))
        except Exception:
            pass

    def is_job_done(self, job_key: str) -> bool:
        with self.lock:
            return bool(job_key and job_key in (self.state.get("done") or {}))

    def check_backup_upload_allowed(self, now_hour: Optional[int] = None) -> tuple[bool, str]:
        """判断当前是否允许后台上传监控缓存（支持定时窗口 + 缓存紧急放行阀）。"""
        cfg = self.get_config()
        if not cfg.get("upload_schedule_enabled"):
            return True, ""
        st = int(cfg.get("upload_start_hour", 0) or 0) % 24
        ed = int(cfg.get("upload_end_hour", 8) or 8) % 24
        hr = time.localtime().tm_hour if now_hour is None else (int(now_hour) % 24)
        if st == ed:
            in_win = True
        elif st < ed:
            in_win = st <= hr < ed
        else:
            in_win = hr >= st or hr < ed
        if in_win:
            return True, ""
        # 紧急泄洪阀：若本地缓存池占用达到阈值，自动临时放行上传防撑爆硬盘
        epct = int(cfg.get("upload_emergency_pct", 85) or 0)
        cap_gb = int(cfg.get("cache_max_gb", 10) or 10)
        if epct > 0 and cap_gb > 0:
            used_gb = self.transfer.cache_summary().get("staged_bytes", 0) / float(1 << 30)
            if used_gb >= cap_gb * (epct / 100.0):
                return True, f"缓存已达 {epct}% 紧急放行上传"
        return False, f"定时上传等待（{st:02d}:00–{ed:02d}:00 自动传）"

    def upload_window_hours(self) -> int:
        cfg = self.get_config()
        if not cfg.get("upload_schedule_enabled"):
            return 24
        st = int(cfg.get("upload_start_hour", 0) or 0) % 24
        ed = int(cfg.get("upload_end_hour", 8) or 8) % 24
        if st == ed:
            return 24
        return (ed - st) if st < ed else (24 - st + ed)

    def _staged_backup_keys(self) -> set[str]:
        """当前已下载到本地暂存缓存、正在续传中的监控切片 key，避免扫描重复下载。"""
        out = set()
        for t in self.transfer.journal.pending_tasks(scope="backup"):
            bm = t.get("backup_meta") or {}
            jk = bm.get("job_key")
            if jk:
                out.add(jk)
        return out

    def _on_cloud_auth_lost(self, msg: str = ""):
        """直传引擎后台上传真正遇到移动云盘 401/TokenExpiredError 时的回调。"""
        self.cloud_auth_lost = True
        self.last_error = f"移动云盘登录已失效，请重新登录: {str(msg)[:120]}"
        try:
            self.notifier.notify_urgent(
                "auth",
                title="移动云盘登录态已过期",
                message=self.last_error,
            )
        except Exception:
            pass

    def _on_backup_upload_failed(self, backup_meta: dict, err_msg: str, local_path: str = ""):
        """直传后台失败回调：写入 up_fail 归档日志并触发钉钉失败告警。"""
        bm = dict(backup_meta or {})
        if not bm:
            return
        mac = bm.get("mac") or ""
        a = int(bm.get("start") or 0)
        b = int(bm.get("end") or 0)
        name = bm.get("name") or self.device_name(mac)
        day = bm.get("day") or (_fmt(a, "%Y-%m-%d") if a else _fmt(time.time(), "%Y-%m-%d"))
        slice_label = f"{_fmt(a, '%H:%M')} → {_fmt(b, '%H:%M')}" if a else "-"
        msg = sanitize_log_text(str(err_msg or ""))[:300]
        try:
            self._bump_stats("fail", 0)
        except Exception:
            pass
        self._append_log(
            {
                "ts": int(time.time()),
                "time": _fmt(time.time()),
                "day": day,
                "mac": mac,
                "name": name,
                "start": a,
                "end": b,
                "slice": slice_label,
                "bytes": 0,
                "elapsed": 0.0,
                "status": "up_fail",
                "source": bm.get("source") or ("recovered" if bm.get("recovered") else "continuous"),
                "local_path": local_path or bm.get("local_path") or "",
                "err": msg,
                "remote": "",
                "dingtalk_notified": False,
            }
        )
        self.log(f"[backup] 上传失败进入 failed_uploads 待补: {name} {slice_label}: {msg}")
        try:
            self.notifier.notify_failure(
                "up_fail", name, slice_label, msg, local_path=str(local_path or ""),
                mac=mac, start=a, end=b, day=day,
            )
        except Exception:
            pass

    def _on_dingtalk_failure_notified(self, events: list[dict]):
        """钉钉失败合并推送成功后，回写关联 archive_log 记录的 dingtalk_notified 标记。"""
        if not events:
            return
        try:
            path = self.log_file
            if not os.path.exists(path):
                return
            with self.log_lock:
                recs = []
                # 文件大小安全护栏：正常轮转下当前文件 <=5MB；异常超大时仅读取尾部有界字节，防卡死/OOM
                try:
                    fsize = os.path.getsize(path)
                except OSError:
                    return
                max_read = LOG_MAX_BYTES * 2
                with open(path, "rb") as f:
                    if fsize > max_read:
                        try:
                            f.seek(fsize - max_read)
                            f.readline()
                        except OSError:
                            return
                    for raw in f:
                        line = raw.decode("utf-8", "ignore").strip()
                        if not line:
                            continue
                        try:
                            obj = json.loads(line)
                            if isinstance(obj, dict):
                                recs.append(obj)
                        except Exception:
                            continue
                changed = False
                for rec in recs:
                    for ev in events:
                        emac = str(ev.get("mac") or "")
                        ea = int(ev.get("start") or 0)
                        eb = int(ev.get("end") or 0)
                        if emac and int(rec.get("start") or 0) == ea and int(rec.get("end") or 0) == eb and str(rec.get("mac") or "") == emac:
                            if not rec.get("dingtalk_notified"):
                                rec["dingtalk_notified"] = True
                                changed = True
                            break
                        if not emac and ev.get("slice_label") and rec.get("slice") == ev.get("slice_label"):
                            if not rec.get("dingtalk_notified"):
                                rec["dingtalk_notified"] = True
                                changed = True
                            break
                if changed:
                    tmp = path + ".tmp"
                    with open(tmp, "w", encoding="utf-8") as f:
                        for rec in recs:
                            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                        f.flush()
                        try:
                            os.fsync(f.fileno())
                        except OSError:
                            pass
                    os.replace(tmp, path)
        except Exception as exc:
            log.warning("回写钉钉通知标记失败: %s", type(exc).__name__)

    def pending_cache_bytes(self) -> int:
        """统计 pending_uploads 与 failed_uploads 两个目录的总缓存字节数。"""
        dirs = []
        for attr in ("staging_dir", "failed_dir"):
            d = getattr(self.transfer, attr, "")
            if d:
                dirs.append(os.path.abspath(d))
        if not dirs:
            dirs = [
                os.path.abspath(os.path.join(self.data_dir, "pending_uploads")),
                os.path.abspath(os.path.join(self.data_dir, "failed_uploads")),
            ]
        seen = set()
        total = 0
        for d in dirs:
            if d in seen:
                continue
            seen.add(d)
            try:
                for fn in os.listdir(d):
                    fp = os.path.join(d, fn)
                    if os.path.isfile(fp):
                        try:
                            total += os.path.getsize(fp)
                        except OSError:
                            pass
            except OSError:
                pass
        return total

    def get_system_status(self) -> dict:
        cfg = self.get_config()
        used = self.pending_cache_bytes()
        try:
            free_gb = shutil.disk_usage(self.tmp_dir).free / float(1 << 30)
        except Exception:
            free_gb = 0.0
        try:
            pending = len(self.transfer.journal.pending_tasks(scope="backup"))
        except Exception:
            pending = 0
        return {
            "disk_free_gb": round(free_gb, 1),
            "cache_used_gb": round(used / float(1 << 30), 2),
            "cache_max_gb": int(cfg.get("cache_max_gb", 10) or 10),
            "pending_tasks": pending,
            "auth_ok": bool(not self.auth_lost and not self.cloud_auth_lost),
        }

    def mark_recovered_upload_done(self, backup_meta: dict, res: dict):
        """崩溃重启自动续传完成后，将监控录像回写到 archive_state.json 与归档日志。"""
        if not backup_meta:
            return
        self.cloud_auth_lost = False
        if "移动云盘登录" in (self.last_error or ""):
            self.last_error = ""
        mac = backup_meta.get("mac") or ""
        a = int(backup_meta.get("start") or 0)
        b = int(backup_meta.get("end") or 0)
        key = backup_meta.get("job_key") or self._key(mac, a, b)
        name = backup_meta.get("name") or self.device_name(mac)
        is_recovered = bool(backup_meta.get("recovered"))
        now_ts = int(time.time())
        final_size = int(res.get("size") or 0)
        cloud_path = res.get("cloud_path") or ""
        file_id = res.get("file_id") or ""
        day = backup_meta.get("day") or (_fmt(a, "%Y-%m-%d") if a else _fmt(now_ts, "%Y-%m-%d"))
        source = "recovered" if is_recovered else (backup_meta.get("source") or "continuous")
        local_path = backup_meta.get("local_path") or res.get("local_path") or ""
        with self.lock:
            self.state["done"][key] = {
                "ts": now_ts,
                "bytes": final_size,
                "remote": cloud_path,
                "file_id": file_id,
                "account": (self.resolve_target() or {}).get("account") or "",
                "name": name,
                "dur": int(backup_meta.get("dur") or 0),
                "partial": bool(backup_meta.get("partial")),
                "cloud": "ok",
                "cloud_ts": now_ts,
                "day": day,
                "source": source,
            }
            self.state["fail"].pop(key, None)
            self._clear_covered_fails_locked(mac)
            self._state_dirty = True
        self._save_state(force=True)
        self._bump_stats("ok", final_size)
        self._append_log(
            {
                "ts": now_ts,
                "time": _fmt(now_ts),
                "day": day,
                "mac": mac,
                "name": name,
                "start": a,
                "end": b,
                "slice": f"{_fmt(a, '%m-%d %H:%M')} → {_fmt(b, '%H:%M')}" if a else "-",
                "bytes": final_size,
                "elapsed": float(backup_meta.get("elapsed") or 0.0),
                "status": "recovered" if is_recovered else "ok",
                "source": source,
                "local_path": local_path,
                "err": "",
                "remote": cloud_path,
                "file_id": file_id,
                "rapid": bool(res.get("rapid")),
                "partial": bool(backup_meta.get("partial")),
                "recovered": is_recovered,
                "dingtalk_notified": False,
            }
        )
        if is_recovered:
            self.log(f"[backup] 崩溃恢复续传完成并入账: {name} {cloud_path}")
            try:
                remaining = 0
                try:
                    remaining = len(self.transfer.journal.pending_tasks(scope="backup"))
                except Exception:
                    remaining = 0
                if remaining <= 1:
                    self.notifier.notify_success(
                        "recovery_done",
                        title="崩溃续传全部补齐",
                        message=f"{name} 已完成崩溃恢复续传并入账：{cloud_path}",
                    )
            except Exception:
                pass
        else:
            self.log(f"[backup] 直传落云完成并入账: {name} {cloud_path}")
            try:
                self.notifier.notify_success(
                    "slice_ok",
                    title="单片落云成功",
                    message=f"{name} {_fmt(a, '%Y-%m-%d %H:%M') if a else ''} → {cloud_path}",
                )
            except Exception:
                pass

    # ---------------- 持久化 ----------------

    @staticmethod
    def _load_json(path: str, default):
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return default

    def _save_cfg(self):
        with self.lock:
            tmp = self.cfg_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.cfg, f, ensure_ascii=False, indent=2)
            os.replace(tmp, self.cfg_file)

    def _register_proc(self, proc):
        with self._procs_lock:
            self._active_procs.add(proc)

    def _unregister_proc(self, proc):
        with self._procs_lock:
            self._active_procs.discard(proc)

    def _run_subprocess(self, cmd: list[str], timeout: float, creationflags: int = LOW_PRIORITY_CREATE_FLAGS,
                        env: Optional[dict] = None) -> tuple[int, bytes, bytes]:
        """统一 Popen + 登记活动进程 + 短间隔轮询，可在 stop() 时立即 terminate/kill。"""
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            creationflags=creationflags,
            env=env,
        )
        self._register_proc(proc)
        deadline = time.time() + max(0.1, float(timeout))
        try:
            while True:
                try:
                    out, err = proc.communicate(timeout=0.2)
                    return proc.returncode, out or b"", err or b""
                except subprocess.TimeoutExpired:
                    if self._stop:
                        try:
                            proc.terminate()
                        except Exception:
                            pass
                        try:
                            proc.wait(timeout=1.0)
                        except Exception:
                            try:
                                proc.kill()
                            except Exception:
                                pass
                        raise RuntimeError("已暂停")
                    if time.time() > deadline:
                        try:
                            proc.kill()
                        except Exception:
                            pass
                        try:
                            proc.wait(timeout=1.0)
                        except Exception:
                            pass
                        raise subprocess.TimeoutExpired(cmd, timeout)
        finally:
            self._unregister_proc(proc)
            if proc.poll() is None:
                try:
                    proc.kill()
                except Exception:
                    pass

    @staticmethod
    def _is_covered_by_intervals(start: int, end: int, merged_intervals: list, tol_sec: int = 2) -> bool:
        """判断 [start, end] 是否被已落云合并区间完整覆盖（短片段按中点判定，容差默认 2 秒）。"""
        try:
            s0, e0 = int(start), int(end)
            tol = max(0, int(tol_sec))
        except (TypeError, ValueError):
            return False
        if e0 <= s0:
            return False
        raw = []
        for iv in merged_intervals or []:
            try:
                a, b = int(iv[0]), int(iv[1])
            except (TypeError, ValueError, IndexError):
                continue
            if b > a:
                raw.append((a, b))
        if not raw:
            return False
        raw.sort()
        merged = []
        for a, b in raw:
            if merged and a <= merged[-1][1] + 2:
                if b > merged[-1][1]:
                    merged[-1] = (merged[-1][0], b)
            else:
                merged.append((a, b))
        if (e0 - s0) <= tol * 2:
            mid = (s0 + e0) // 2
            return any(a <= mid <= b for a, b in merged)
        need_a, need_b = s0 + tol, e0 - tol
        cur = need_a
        for a, b in merged:
            if b < cur:
                continue
            if a > cur:
                return False
            if b >= need_b:
                return True
            cur = b
        return cur >= need_b

    def _done_intervals_by_mac_locked(self, mac: str = "") -> dict:
        """调用方须持 self.lock；从 state['done'] 构建每个摄像头合并后的已落云区间（相邻间距 <=2s）。"""
        by_mac: dict[str, list[tuple[int, int]]] = {}
        for k in list((self.state.get("done") or {}).keys()):
            parts = str(k).split("|")
            if len(parts) != 3:
                continue
            kmac = parts[0]
            if mac and kmac != mac:
                continue
            try:
                a, b = int(parts[1]), int(parts[2])
            except (TypeError, ValueError):
                continue
            if b > a:
                by_mac.setdefault(kmac, []).append((a, b))
        out = {}
        for kmac, raw in by_mac.items():
            raw.sort()
            merged: list[tuple[int, int]] = []
            for a, b in raw:
                if merged and a <= merged[-1][1] + 2:
                    if b > merged[-1][1]:
                        merged[-1] = (merged[-1][0], b)
                else:
                    merged.append((a, b))
            out[kmac] = merged
        return out

    def _clear_covered_fails_locked(self, mac: str = "") -> int:
        """调用方须持 self.lock；清除已被 state['done'] 完整覆盖的失败条目，返回移除数量。"""
        done_map = self._done_intervals_by_mac_locked(mac)
        fail = self.state.get("fail") or {}
        removed = 0
        for k in list(fail.keys()):
            parts = str(k).split("|")
            if len(parts) != 3:
                continue
            kmac = parts[0]
            if mac and kmac != mac:
                continue
            try:
                a, b = int(parts[1]), int(parts[2])
            except (TypeError, ValueError):
                continue
            intervals = done_map.get(kmac) or []
            if intervals and self._is_covered_by_intervals(a, b, intervals, tol_sec=2):
                fail.pop(k, None)
                removed += 1
        if removed:
            self._state_dirty = True
        return removed

    def _save_state(self, force: bool = False):
        with self.lock:
            if not force and not self._state_dirty:
                return
            if not force and time.time() - self._last_save < 5:
                return
            tmp = self.state_file + ".tmp"
            try:
                done = self.state.get("done") or {}
                if len(done) > STATE_MAX_DONE:
                    old_keys = sorted(done, key=lambda k: int((done.get(k) or {}).get("end") or 0))
                    for k in old_keys[: len(done) - STATE_MAX_DONE]:
                        done.pop(k, None)
                fail = self.state.get("fail") or {}
                if len(fail) > STATE_MAX_FAIL:
                    old_fails = sorted(
                        fail,
                        key=lambda k: (
                            int((fail.get(k) or {}).get("last") or 0),
                            int((fail.get(k) or {}).get("ts") or 0),
                            str(k),
                        ),
                    )
                    for k in old_fails[: len(fail) - STATE_MAX_FAIL]:
                        fail.pop(k, None)
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(self.state, f, ensure_ascii=False, separators=(",", ":"))
                    f.flush()
                    try:
                        os.fsync(f.fileno())
                    except OSError:
                        pass
                os.replace(tmp, self.state_file)
            except Exception as exc:
                self._state_dirty = True
                self.log(f"[backup] save state fail: {exc}")
                if force:
                    raise
                return
            self._state_dirty = False
            self._last_save = time.time()

    def _append_log(self, rec: dict):
        try:
            rec = dict(rec or {})
            ts = int(rec.get("ts") or time.time())
            rec.setdefault("ts", ts)
            rec.setdefault("time", _fmt(ts))
            if not rec.get("day"):
                if rec.get("start"):
                    rec["day"] = _fmt(int(rec["start"]), "%Y-%m-%d")
                else:
                    rec["day"] = _fmt(ts, "%Y-%m-%d")
            rec.setdefault("source", "continuous")
            rec.setdefault("local_path", "")
            rec.setdefault("elapsed", 0.0)
            rec.setdefault("dingtalk_notified", False)
            rec.setdefault("err", "")
            rec.setdefault("remote", "")
            with self.log_lock:
                if os.path.exists(self.log_file) and os.path.getsize(self.log_file) > LOG_MAX_BYTES:
                    try:
                        os.replace(self.log_file, self.log_file + ".1")
                    except OSError:
                        pass
                with open(self.log_file, "a", encoding="utf-8") as f:
                    f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        except Exception as exc:
            self.log(f"[backup] write log fail: {exc}")

    def log_tail(self, limit: int = 200, status: str = "", mac: str = "") -> list[dict]:
        recs = []
        try:
            if os.path.exists(self.log_file):
                size = os.path.getsize(self.log_file)
                with open(self.log_file, "rb") as f:
                    if size > 524288:
                        f.seek(size - 524288)
                        f.readline()
                    data = f.read().decode("utf-8", "ignore")
                for line in data.splitlines():
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        recs.append(json.loads(line))
                    except Exception:
                        continue
        except Exception:
            pass
        if status:
            recs = [r for r in recs if r.get("status") == status]
        if mac:
            recs = [r for r in recs if r.get("mac") == mac]
        with self.lock:
            done = self.state.get("done") or {}
            for r in recs:
                if r.get("status") == "ok":
                    k = f"{r.get('mac')}|{r.get('start')}|{r.get('end')}"
                    d = done.get(k)
                    if d:
                        r["cloud"] = d.get("cloud", "ok")
                        r["partial"] = bool(d.get("partial"))
                        r["dur"] = int(d.get("dur") or 0)
                        r["file_id"] = d.get("file_id") or ""
        return recs[-max(1, int(limit)) :][::-1]

    # ---------------- 配置与直传目标检查 ----------------

    def get_config(self) -> dict:
        with self.lock:
            return dict(self.cfg)

    def set_config(self, patch: dict) -> dict:
        with self.lock:
            new_cfg = dict(self.cfg)
            for k in DEFAULT_CONFIG:
                if k not in patch:
                    continue
                v = patch[k]
                if isinstance(DEFAULT_CONFIG[k], bool):
                    new_cfg[k] = bool(v)
                elif isinstance(DEFAULT_CONFIG[k], int):
                    try:
                        v = int(v)
                    except Exception:
                        continue
                    lo, hi = CONFIG_RANGES.get(k, (None, None))
                    if lo is not None:
                        v = max(lo, min(hi, v))
                    new_cfg[k] = v
                elif isinstance(DEFAULT_CONFIG[k], float):
                    try:
                        v = float(v)
                    except (TypeError, ValueError):
                        continue
                    lo, hi = CONFIG_RANGES.get(k, (None, None))
                    if lo is not None:
                        v = max(lo, min(hi, v))
                    new_cfg[k] = max(0.0, round(v, 2))
                elif isinstance(DEFAULT_CONFIG[k], str):
                    if not isinstance(v, str):
                        continue
                    if k == "order_mode" and v not in ("time", "camera"):
                        continue
                    if k == "mode" and v not in ("continuous", "cold"):
                        continue
                    if k == "cloud_root_dir":
                        v = v.strip().strip("/\\") or "摄像头回放"
                    if k == "speedtest_url":
                        v = v.strip()
                        if not v:
                            v = DEFAULT_CONFIG["speedtest_url"]
                        elif not (v.lower().startswith("http://") or v.lower().startswith("https://")):
                            raise ValueError("测速链接必须以 http:// 或 https:// 开头")
                    new_cfg[k] = v
                elif isinstance(DEFAULT_CONFIG[k], list):
                    if isinstance(v, list):
                        new_cfg[k] = [x for x in v if isinstance(x, str)]

            retain_min = int(new_cfg.get("retain_days", 3)) * 24 * 60
            safe_min = int(new_cfg.get("safe_minutes", 10))
            keep_d = int(new_cfg.get("cloud_keep_days", 30) or 0)
            if safe_min >= retain_min:
                raise ValueError(f"安全期 {safe_min} 分钟必须小于云存储保留时长 {retain_min} 分钟")
            if keep_d > 0 and keep_d < int(new_cfg.get("retain_days", 3)):
                raise ValueError(f"云盘保留 {keep_d} 天不能小于云存储保留 {new_cfg.get('retain_days', 3)} 天")

            self.cfg = new_cfg
            self._save_cfg()
            try:
                if hasattr(self.transfer, "set_upload_limit_mbs"):
                    self.transfer.set_upload_limit_mbs(float(self.cfg.get("upload_limit_mbs", 0.0) or 0.0))
            except Exception:
                pass
            try:
                if hasattr(self.transfer, "set_max_workers"):
                    self.transfer.set_max_workers(int(self.cfg.get("upload_workers", 2) or 2))
            except Exception:
                pass
            td = (self.cfg.get("tmp_dir") or "").strip()
            if td:
                try:
                    os.makedirs(td, exist_ok=True)
                    self.tmp_dir = td
                except OSError:
                    pass
        if self.started:
            try:
                self._ensure_workers()
            except Exception:
                pass
        return self.get_config()

    def _cloud_root(self) -> str:
        name = (self.cfg.get("cloud_root_dir") or "摄像头回放").strip().strip("/\\") or "摄像头回放"
        return _norm_cloud_path("/" + name)

    def resolve_target(self) -> Optional[dict]:
        """检查直传移动云盘通道是否就绪（无需挂载盘）。"""
        want_acc = (self.cfg.get("target_account") or "").strip() or None
        client = self.transfer.client_getter(want_acc)
        if client is None and want_acc:
            client = self.transfer.client_getter(None)
        if client is None:
            return None
        return {
            "account": client.account,
            "cloud_root": self._cloud_root(),
            "client": client,
            "mode": "direct",
        }

    def _refresh_name_disambig(self, devs: list[dict]):
        """多账号/多设备同名摄像头自动消歧：若两台不同 MAC 叫同一个名字（如都叫“客厅”），自动附加后4位MAC。"""
        by_name: dict[str, list[str]] = {}
        for d in devs or []:
            mac = str(d.get("mac_id") or "").strip()
            if not mac:
                continue
            raw_nm = (self.names() or {}).get(mac) or d.get("mac_name") or mac[-8:]
            sn = _safe_name(raw_nm, fallback=mac[-6:])
            by_name.setdefault(sn, [])
            if mac not in by_name[sn]:
                by_name[sn].append(mac)
        dup_map: dict[str, str] = {}
        for sn, macs in by_name.items():
            if len(macs) > 1:
                for m in macs:
                    dup_map[m] = _safe_name(m[-4:], "dev")
        with self.lock:
            self._dup_mac_suffixes = dup_map

    def device_name(self, mac: str, dev: Optional[dict] = None) -> str:
        try:
            nm = (self.names() or {}).get(mac)
        except Exception:
            nm = None
        if not nm and dev:
            nm = dev.get("mac_name")
        if not nm:
            nm = (mac or "")[-8:]
        base = _safe_name(nm, fallback=(mac or "dev")[-6:])
        with self.lock:
            suf = self._dup_mac_suffixes.get(mac)
        if suf and not base.endswith(f"_{suf}"):
            return f"{base}_{suf}"
        return base

    def set_paused(self, flag: bool) -> dict:
        flag = bool(flag)
        with self.lock:
            self.cfg["paused"] = flag
        self._save_cfg()
        self.log("[backup] %s" % ("已暂停监控自动备份（队列保留）" if flag else "已恢复监控自动备份"))
        if not flag:
            self.next_scan = time.time()
            try:
                self._ensure_workers()
            except Exception:
                pass
        return self.status()

    def status(self) -> dict:
        with self.lock:
            cur = next((dict(j) for j in self.active.values()), None)
            qlen = self.q.qsize()
            done = len(self.state["done"])
            fail = len(self.state["fail"])
            st = dict(self.stats)
            last_scan = self.last_scan
            next_scan = self.next_scan
            cloud_ok = sum(
                1 for r in self.state["done"].values() if isinstance(r, dict) and r.get("cloud", "ok") == "ok"
            )
            cloud_missing = sum(
                1 for r in self.state["done"].values() if isinstance(r, dict) and r.get("cloud") == "missing"
            )
        target = self.resolve_target()
        tn, tb = self.tmp_usage()
        return {
            "enabled": bool(self.cfg.get("enabled")),
            "mode": str(self.cfg.get("mode") or "continuous"),
            "paused": bool(self.cfg.get("paused")),
            "running": self.started,
            "scanning": self.scanning,
            "target_ok": bool(target),
            "target_account": target["account"] if target else "",
            "cloud_root": target["cloud_root"] if target else self._cloud_root(),
            "last_scan": last_scan,
            "last_scan_str": _fmt(last_scan) if last_scan else "",
            "next_scan": next_scan,
            "next_scan_str": _fmt(next_scan) if next_scan else "",
            "day": self.day_auto_status(),
            "queue": qlen,
            "current": cur,
            "active": len(self.active),
            "speed": dict(self.speed),
            "done_total": done,
            "fail_total": fail,
            "today": st,
            "last_error": self.last_error,
            "devices": dict(self.devices_seen),
            "cloud": {"ok": cloud_ok, "missing": cloud_missing, "ts": self.cloud.get("ts", 0)},
            "auth_lost": bool(self.auth_lost),
            "cloud_auth_lost": bool(self.cloud_auth_lost),
            "tmp_files": tn,
            "tmp_gb": round(tb / float(1 << 30), 2),
            "last_cleanup_str": _fmt(self.last_cleanup) if self.last_cleanup else "",
            "cleaning": self.cleaning,
            "config": self.get_config(),
        }

    # ---------------- 切片 / 入队 / 去重 ----------------

    @staticmethod
    def split_slice(s0: int, e0: int, slice_sec: int) -> list[tuple[int, int]]:
        """切分 [s0, e0] 为连续无空洞区间；当 slice_sec>=60 且区间超过一片时，
        首次切分后所有切点对齐到本地零点起的整点时钟网格（如 :00 / :30），
        避免扫描窗口 ws 每 3 分钟前移导致切片边界整体漂移和重复入队。"""
        s0 = int(s0)
        e0 = int(e0)
        slice_sec = int(slice_sec)
        if slice_sec <= 0:
            slice_sec = 1800
        if e0 <= s0:
            return []
        if slice_sec < 60 or (e0 - s0) <= slice_sec:
            out = []
            cur = s0
            while cur < e0:
                nxt = min(cur + slice_sec, e0)
                out.append((cur, nxt))
                cur = nxt
            return out

        def _next_grid(ts: int) -> int:
            lt = time.localtime(ts)
            day0 = int(time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1)))
            offset = ts - day0
            return day0 + (offset // slice_sec + 1) * slice_sec

        out = []
        cur = s0
        nxt = _next_grid(cur)
        if nxt <= cur:
            nxt = cur + slice_sec
        first_end = min(e0, nxt)
        out.append((cur, first_end))
        cur = first_end
        while cur < e0:
            nxt = _next_grid(cur)
            if nxt <= cur:
                nxt = cur + slice_sec
            nxt = min(e0, nxt)
            out.append((cur, nxt))
            cur = nxt
        return out

    @staticmethod
    def _key(mac: str, a: int, b: int) -> str:
        return f"{mac}|{int(a)}|{int(b)}"

    def _put_job(self, job: dict):
        """按片段开始时间 a 升序入优先队列：任何时候都绝对优先抢救最早/最临近 72h 过期的录像。"""
        with self.lock:
            self._q_seq += 1
            seq = self._q_seq
        prio = int(job.get("start") or 0)
        self.q.put((prio, seq, job))

    def _fail_cooldown_seconds(self, rec: dict) -> int:
        """失败切片退避冷却时长：retry_delay_min × 2^(count-1)，60s 起，30 分钟封顶。"""
        try:
            cnt = int((rec or {}).get("count") or 0)
        except (TypeError, ValueError):
            cnt = 0
        try:
            base = max(60, int(self.cfg.get("retry_delay_min", 3) or 3) * 60)
        except (TypeError, ValueError):
            base = 180
        return int(min(1800, base * (2 ** min(max(cnt - 1, 0), 4))))

    def _in_fail_cooldown(self, mac: str, a: int, b: int, now: float) -> bool:
        """候选切片是否命中仍在冷却期的失败记录（同 key 或重叠 >=80%）。"""
        a, b = int(a), int(b)
        dur = max(1, b - a)
        with self.lock:
            items = list((self.state.get("fail") or {}).items())
        for k, rec in items:
            if not isinstance(rec, dict):
                continue
            parts = str(k).split("|")
            if len(parts) != 3 or parts[0] != mac:
                continue
            try:
                fa, fb = int(parts[1]), int(parts[2])
            except (TypeError, ValueError):
                continue
            same_key = fa == a and fb == b
            overlap = max(0, min(b, fb) - max(a, fa))
            if not same_key and (overlap / float(dur)) < 0.8:
                continue
            try:
                last = float(rec.get("last") or 0)
            except (TypeError, ValueError):
                last = 0.0
            wait = self._fail_cooldown_seconds(rec)
            if last > 0 and (now - last) < wait:
                return True
        return False

    def enqueue(self, mac: str, a: int, b: int, force: bool = False, name: str = "", source: str = "continuous") -> bool:
        key = self._key(mac, a, b)
        if not force and key in self._staged_backup_keys():
            return False
        with self.lock:
            if not force:
                if key in self.state["done"] or key in self.queued:
                    return False
                f = self.state["fail"].get(key)
                if f:
                    # 只要录像还在3天云存储有效期内，绝不放弃：按指数退避(3m→6m→12m→30m封顶)持续重试
                    wait = self._fail_cooldown_seconds(f)
                    if f.get("last") and time.time() - int(f["last"]) < wait:
                        return False
            if key in self.queued:
                return False
            self.queued.add(key)
        self._put_job({
            "key": key, "mac": mac, "start": int(a), "end": int(b), "name": name,
            "force": bool(force), "source": source or "continuous",
        })
        return True

    def _merged_covered_intervals(
        self, mac: str, cache: dict, include_inflight: bool = True
    ) -> list[tuple[int, int]]:
        """合并该摄像头「已落云(done)」+「已缓存待传(pending_uploads)」+（可选）「排队/拉流中(queued/active)」区间。"""
        cache_key = (mac, bool(include_inflight))
        merged = cache.get(cache_key)
        if merged is not None:
            return merged
        raw: list[tuple[int, int]] = []
        with self.lock:
            done_keys = list((self.state.get("done") or {}).keys())
            queued_keys = list(self.queued) if include_inflight else []
            active_rows = (
                [(v.get("mac"), v.get("start"), v.get("end")) for v in self.active.values()]
                if include_inflight
                else []
            )
        for k in done_keys:
            if not k.startswith(mac + "|"):
                continue
            p = k.split("|")
            try:
                s, e = int(p[1]), int(p[2])
                if e > s:
                    raw.append((s, e))
            except (IndexError, ValueError):
                continue
        for jk in self._staged_backup_keys():
            if not jk.startswith(mac + "|"):
                continue
            p = jk.split("|")
            try:
                s, e = int(p[1]), int(p[2])
                if e > s:
                    raw.append((s, e))
            except (IndexError, ValueError):
                continue
        if include_inflight:
            for k in queued_keys:
                if not str(k).startswith(mac + "|"):
                    continue
                p = str(k).split("|")
                try:
                    s, e = int(p[1]), int(p[2])
                    if e > s:
                        raw.append((s, e))
                except (IndexError, ValueError):
                    continue
            for amac, ast, aed in active_rows:
                if str(amac or "") != mac:
                    continue
                try:
                    s, e = int(ast), int(aed)
                    if e > s:
                        raw.append((s, e))
                except (TypeError, ValueError):
                    continue
        raw.sort()
        merged = []
        for s, e in raw:
            if not merged or s > merged[-1][1]:
                merged.append((s, e))
            else:
                merged[-1] = (merged[-1][0], max(merged[-1][1], e))
        cache[cache_key] = merged
        return merged

    def _uncovered_intervals(
        self,
        mac: str,
        a: int,
        b: int,
        cache: dict,
        min_gap_sec: int = 2,
        include_inflight: bool = True,
    ) -> list[tuple[int, int]]:
        """精确秒级差集：返回 [a, b] 中尚未被覆盖的所有空洞区间（>= min_gap_sec 即补录）。"""
        if b <= a:
            return []
        merged = self._merged_covered_intervals(mac, cache, include_inflight=include_inflight)
        gaps: list[tuple[int, int]] = []
        cur = int(a)
        end = int(b)
        for x, y in merged:
            if y <= cur:
                continue
            if x >= end:
                break
            if x > cur and (x - cur) >= min_gap_sec:
                gaps.append((cur, x))
            cur = max(cur, y)
            if cur >= end:
                break
        if end > cur and (end - cur) >= min_gap_sec:
            gaps.append((cur, end))
        return gaps

    def _covered(self, mac: str, a: int, b: int, cache: dict, include_inflight: bool = True) -> bool:
        """兼容接口：只有 100% 覆盖（无 >=2 秒空洞）才判定已覆盖。"""
        return (
            len(
                self._uncovered_intervals(
                    mac, a, b, cache, min_gap_sec=2, include_inflight=include_inflight
                )
            )
            == 0
        )

    def _disk_guard(self, extra_reserve_bytes: int = 0) -> tuple[bool, str]:
        """全链路防缓存爆炸硬熔断守卫：
        1. 同时核查拉流临时目录(tmp_dir)与待传缓存池(pending_uploads)所在磁盘剩余空间 >= min_free_gb；
        2. 核查拉流临时目录 archive_tmp 实时占用 <= tmp_max_gb（超限时先自动清理孤儿临时文件）；
        3. 核查 pending_uploads 已落盘字节 + 全部活跃拉流在途预留字节 <= cache_max_gb，杜绝并发超发。
        """
        need = int(self.cfg.get("min_free_gb", 5))
        check_dirs = [self.tmp_dir]
        for attr in ("staging_dir", "failed_dir"):
            d = getattr(self.transfer, attr, "")
            if d and os.path.abspath(d) not in {os.path.abspath(x) for x in check_dirs}:
                check_dirs.append(d)
        for d in check_dirs:
            try:
                os.makedirs(d, exist_ok=True)
                free = shutil.disk_usage(d).free / float(1 << 30)
                if free < need:
                    msg = f"本地磁盘剩余 {free:.1f} GB（{d}），低于最小保护阈值 {need} GB，已暂停拉流下载"
                    try:
                        self.notifier.notify_urgent("disk", title="本地磁盘空间不足", message=msg)
                    except Exception:
                        pass
                    return False, msg
            except OSError:
                continue

        tmp_cap_gb = float(self.cfg.get("tmp_max_gb", 5) or 5)
        if tmp_cap_gb > 0:
            _, tmp_bytes = self.tmp_usage()
            if tmp_bytes >= tmp_cap_gb * (1 << 30):
                self.cleanup_tmp(force=False)
                _, tmp_bytes = self.tmp_usage()
                if tmp_bytes >= tmp_cap_gb * (1 << 30):
                    return (
                        False,
                        f"拉流临时目录已达 {tmp_bytes / float(1 << 30):.1f} GB / 上限 {tmp_cap_gb:.0f} GB，等待转封装释放",
                    )

        cache_cap = int(self.cfg.get("cache_max_gb", 10) or 10)
        if cache_cap > 0:
            cinfo = self.transfer.cache_summary()
            staged = int(cinfo.get("staged_bytes", 0) or 0)
            try:
                staged = max(staged, self.pending_cache_bytes())
            except Exception:
                pass
            with self.lock:
                reserved = sum(self._inflight_reserve.values())
            projected_gb = (staged + reserved + max(0, int(extra_reserve_bytes))) / float(1 << 30)
            if cache_cap > 0 and staged / float(cache_cap * (1 << 30)) >= 0.85:
                try:
                    self.notifier.notify_urgent(
                        "cache",
                        title="本地缓存池占用过高（≥85%）",
                        message=f"当前本地缓存 {staged / float(1 << 30):.2f} GB / 上限 {cache_cap} GB",
                    )
                except Exception:
                    pass
            if projected_gb >= cache_cap:
                used_gb = staged / float(1 << 30)
                return (
                    False,
                    f"本地待上传缓存池已达 {used_gb:.1f} GB（含在途预留 {projected_gb:.1f} GB / 上限 {cache_cap} GB），等待直传释放空间",
                )
        return True, ""

    @staticmethod
    def _scan_window(now: float, cfg: dict, deep: bool = False) -> tuple[float, float]:
        """一秒不漏扫描窗口：录像结束 safe_minutes(默认10分钟) 后即抓，左边界直抵 72h-3min。"""
        safe_sec = max(120, int(cfg.get("safe_minutes", 10) or 10) * 60)
        we = now - safe_sec
        retain_sec = int(cfg.get("retain_days", 3)) * 86400
        back = int(cfg.get("deep_margin_hours" if deep else "margin_hours", 0) or 0) * 3600
        ws = now - max(0, retain_sec - back) + 180
        return ws, we

    def _prune_state(self, now: Optional[float] = None) -> int:
        now = now or time.time()
        keep_d = int(self.cfg.get("cloud_keep_days", 30) or 0)
        n = 0
        with self.lock:
            n += int(self._clear_covered_fails_locked())
            if keep_d > 0:
                cutoff = now - keep_d * 86400 - 86400
                done = self.state.get("done") or {}
                for k in list(done.keys()):
                    try:
                        end = int(str(k).split("|")[2])
                    except Exception:
                        continue
                    if end < cutoff:
                        done.pop(k, None)
                        n += 1
            fail = self.state.get("fail") or {}
            keep_ret = now - int(self.cfg.get("retain_days", 3) or 3) * 86400 - 86400
            for k in list(fail.keys()):
                try:
                    end = int(str(k).split("|")[2])
                except Exception:
                    fail.pop(k, None)
                    n += 1
                    continue
                if end < keep_ret:
                    fail.pop(k, None)
                    n += 1
            if len(fail) > STATE_MAX_FAIL:
                old_fails = sorted(
                    fail,
                    key=lambda k: (
                        int((fail.get(k) or {}).get("last") or 0),
                        int((fail.get(k) or {}).get("ts") or 0),
                        str(k),
                    ),
                )
                for k in old_fails[: len(fail) - STATE_MAX_FAIL]:
                    fail.pop(k, None)
                    n += 1
            if n:
                self._state_dirty = True
        if n:
            self._save_state(force=True)
        # 同步清理 archive_log.jsonl（及 .1）中超过 retain_days+1 天的过期无本地文件拉流失败
        try:
            self._cleanup_archive_log_failures(now - int(self.cfg.get("retain_days", 3) or 3) * 86400 - 86400)
        except Exception as exc:
            self.log(f"[backup] prune archive log fail: {type(exc).__name__}")
        return n

    # ---------------- 扫描 / 整日冷备份 / 查漏补缺 ----------------

    @staticmethod
    def _emit_progress(cb: Optional[Callable[[dict], None]], payload: dict):
        if not callable(cb):
            return
        try:
            cb(dict(payload))
        except Exception:
            pass

    def scan_once(self, force: bool = False, on_progress: Optional[Callable[[dict], None]] = None) -> dict:
        cfg = self.get_config()
        if not cfg.get("enabled") and not force:
            return {"ok": False, "msg": "自动备份未开启"}
        if not self.yk.logged_in():
            self.last_error = "尚未登录移动爱家摄像头账号"
            return {"ok": False, "msg": self.last_error}
        if self.auth_lost and not force:
            return {"ok": False, "msg": "移动爱家登录已失效，请重新登录"}
        with self.lock:
            if self.scanning:
                return {"ok": False, "msg": "正在扫描"}
            self.scanning = True
        try:
            self._emit_progress(on_progress, {
                "stage": "init", "current": 0, "total": 0,
                "label": "正在校验云盘直传通道与磁盘空间…",
            })
            target = self.resolve_target()
            if not target:
                self.last_error = "尚未登录移动云盘账号（直传通道未就绪）"
                return {"ok": False, "msg": self.last_error}
            ok_disk, msg_disk = self._disk_guard()
            if not ok_disk:
                self.last_error = msg_disk
                return {"ok": False, "msg": msg_disk}

            now = time.time()
            deep_ts = int(self.state.get("deep_ts") or 0)
            deep = now - deep_ts > 12 * 3600
            if deep:
                self.state["deep_ts"] = int(now)
                self._state_dirty = True
            ws, we = self._scan_window(now, cfg, deep)
            ws = min(ws, we - 600)
            if we - ws < 600:
                return {"ok": True, "queued": 0, "skipped": 0, "msg": "归档窗口不足"}
            win_str = f"{_fmt(ws, '%m-%d %H:%M')} ~ {_fmt(we, '%m-%d %H:%M')}"

            self._prune_state(now)
            slice_sec = max(60, int(cfg.get("slice_min", 30)) * 60)

            self._emit_progress(on_progress, {
                "stage": "init", "current": 0, "total": 0,
                "window_str": win_str,
                "label": "正在读取移动爱家摄像头列表…",
            })
            try:
                devs = self.yk.get_devices(force=True) or []
                self._refresh_name_disambig(devs)
            except Exception as exc:
                self.last_error = f"获取摄像头设备列表失败: {str(exc)[:120]}"
                return {"ok": False, "msg": self.last_error}

            # 云端缺失且还在窗口内的片重新排队
            with self.lock:
                for k in list(self.state["done"].keys()):
                    rec = self.state["done"].get(k)
                    if isinstance(rec, dict) and rec.get("cloud") == "missing":
                        parts = k.split("|")
                        if len(parts) == 3 and ws <= int(parts[1]) <= we:
                            self.state["done"].pop(k, None)
                            self._state_dirty = True

            only = set(cfg.get("devices") or [])
            cloud_devs = []
            n_dev = 0
            for d in devs:
                mac = d.get("mac_id")
                if not mac:
                    continue
                n_dev += 1
                if only and mac not in only:
                    continue
                if d.get("cloud_status") != 1:
                    continue
                cloud_devs.append(d)
            n_cloud = len(cloud_devs)
            pending = []
            queued = skipped = segs = cooldown_skipped = 0
            cov_cache = {}
            for idx, d in enumerate(cloud_devs, 1):
                mac = d.get("mac_id")
                nm = self.device_name(mac, d)
                self._emit_progress(on_progress, {
                    "stage": "camera", "current": idx - 1, "total": n_cloud,
                    "window_str": win_str,
                    "camera": nm,
                    "label": f"正在扫描 [{idx}/{n_cloud}] {nm}…",
                    "queued": len(pending), "skipped": skipped, "segments": segs,
                })
                try:
                    # 查询右边界直达当前时刻 now，而非安全窗口 we：正在录制的段会真实返回 e0 >= we/now，避免被误判为“已结束”而切出 3 分钟碎片
                    chs = self.yk.get_playback_channels(mac, int(ws), int(now)) or []
                except Exception as exc:
                    err_short = str(exc)[:100]
                    self.log(f"[backup] {mac[-6:]} 获取回放列表失败: {err_short}")
                    self._emit_progress(on_progress, {
                        "stage": "camera_done", "current": idx, "total": n_cloud,
                        "window_str": win_str, "camera": nm,
                        "label": f"[{idx}/{n_cloud}] {nm} 查询失败",
                        "detail": f"✗ {nm}：获取回放列表失败（{err_short}）",
                        "queued": len(pending), "skipped": skipped, "segments": segs,
                    })
                    continue
                cam_new = cam_skip = cam_segs = 0
                for ch in chs:
                    try:
                        s0 = max(int(ws), int(ch["start_time"]))
                        e0 = int(ch["end_time"])
                    except Exception:
                        continue
                    if e0 <= s0:
                        continue
                    segs += 1
                    cam_segs += 1
                    # 已结束超过安全期的完整段：裁到 e0，连最后几秒尾巴都不漏；仍在录制的段：只取 <= we 的整片
                    seg_end = e0 if e0 <= we else int(we)
                    if seg_end <= s0:
                        continue
                    uncovered = self._uncovered_intervals(mac, s0, seg_end, cov_cache, min_gap_sec=2)
                    if not uncovered:
                        sk = max(1, (seg_end - s0 + slice_sec - 1) // slice_sec)
                        skipped += sk
                        cam_skip += sk
                        continue
                    for gap_a, gap_b in uncovered:
                        for a, b in self.split_slice(gap_a, gap_b, slice_sec):
                            # 正在录制/刚停不到60秒的最后一片不足 slice_sec 时先等它录满再切；真正停录超过60秒的尾片哪怕 2 秒也立刻归档！
                            if (e0 > we or e0 >= int(we) - 60) and b == seg_end and (b - a) < slice_sec:
                                continue
                            if b - a < 1:
                                continue
                            if not force and self._in_fail_cooldown(mac, a, b, now):
                                cooldown_skipped += 1
                                continue
                            pending.append((mac, a, b, nm))
                            cam_new += 1
                self._emit_progress(on_progress, {
                    "stage": "camera_done", "current": idx, "total": n_cloud,
                    "window_str": win_str, "camera": nm,
                    "label": f"已扫描 [{idx}/{n_cloud}] {nm}",
                    "detail": (
                        f"✓ [{idx}/{n_cloud}] {nm}：{cam_segs} 段录像，发现缺失 {cam_new} 片"
                        + (f"，已覆盖 {cam_skip} 片" if cam_skip else "")
                    ),
                    "queued": len(pending), "skipped": skipped, "segments": segs,
                })

            if str(cfg.get("order_mode") or "time") == "camera":
                pending.sort(key=lambda j: (j[0], j[1]))
            else:
                pending.sort(key=lambda j: (j[1], j[0]))
            for pmac, pa, pb, pnm in pending:
                if self.enqueue(pmac, pa, pb, force=bool(force), name=pnm):
                    queued += 1

            self.last_scan = now
            self.next_scan = now + int(cfg.get("scan_min", 10)) * 60
            self.last_error = ""
            self.devices_seen = {"total": n_dev, "cloud": n_cloud, "ts": int(now)}
            self._ensure_workers()
            self.log(
                f"[backup] 扫描完成: 摄像头 {n_dev} 台(云存 {n_cloud} 台), {segs} 段录像, 新入队 {queued} 片, 队列 {self.q.qsize()}"
                + (f", 冷却跳过 {cooldown_skipped} 片" if cooldown_skipped else "")
            )
            res = {
                "ok": True,
                "queued": queued,
                "skipped": skipped,
                "segments": segs,
                "devices": n_dev,
                "devices_cloud": n_cloud,
                "cooldown_skipped": cooldown_skipped,
                "window_str": win_str,
            }
            self._emit_progress(on_progress, {
                "stage": "done", "current": n_cloud, "total": max(1, n_cloud),
                "window_str": win_str,
                "label": f"扫描补漏完成：新入队 {queued} 片，已覆盖跳过 {skipped} 片",
                "queued": queued, "skipped": skipped, "segments": segs,
                "result": res,
            })
            return res
        finally:
            with self.lock:
                self.scanning = False
                if not self.next_scan or self.next_scan < time.time():
                    self.next_scan = time.time() + max(1, int(cfg.get("scan_min", 10))) * 60

    @staticmethod
    def _day_range(date_str: str) -> tuple[int, int]:
        t = time.strptime(str(date_str or "").strip(), "%Y-%m-%d")
        a = int(time.mktime(t))
        return a, a + 86400

    def _bitrate_estimate(self) -> tuple[float, dict[str, float], str]:
        """从历史已归档记录推算全局与每台摄像头的真实码率（字节/秒）。"""
        tot_b = tot_s = 0
        per: dict[str, list[int]] = {}
        with self.lock:
            items = list((self.state.get("done") or {}).items())
        for k, rec in items:
            if not isinstance(rec, dict):
                continue
            parts = str(k).split("|")
            if len(parts) != 3:
                continue
            try:
                a, b = int(parts[1]), int(parts[2])
                n = int(rec.get("bytes") or 0)
            except (TypeError, ValueError):
                continue
            if b <= a or n <= 0:
                continue
            tot_b += n
            tot_s += b - a
            d = per.setdefault(parts[0], [0, 0])
            d[0] += n
            d[1] += b - a
        per_bps = {m: (v[0] / float(v[1])) for m, v in per.items() if v[1] > 0}
        probed = {
            str(m): float(v)
            for m, v in (getattr(self, "_probed_per_bps", {}) or {}).items()
            if v and float(v) > 0
        }
        # 只要已执行过 probe_cameras_and_bitrate（含昼夜校准/双时段采样），
        # 以 _probed_per_bps 为主口径，绝不让 state["done"] 中仅夜间切片历史反向覆盖。
        if probed:
            avg = float(getattr(self, "_probed_avg_bps", 0.0) or 0.0)
            if avg <= 0:
                avg = sum(probed.values()) / float(len(probed))
            src = str(getattr(self, "_probed_bitrate_source", "") or "").strip()
            if not src:
                srcs = [str(v) for v in (getattr(self, "_probed_per_src", {}) or {}).values() if v]
                if any("昼夜加权" in s for s in srcs):
                    src = "逐台实测（昼夜加权实测 + 爱家云回放实测）"
                elif srcs:
                    uniq = list(dict.fromkeys(srcs))
                    src = "逐台实测（" + " / ".join(uniq)[:80] + "）"
                else:
                    src = "逐台云回放实测"
            return avg, dict(probed), src
        if tot_s >= 600 and tot_b > 0:
            return tot_b / float(tot_s), per_bps, "历史归档实测码率"
        # 默认按 1080P/2K 实测均值 0.45 GB/h (~134 KB/s)
        return 0.45 * (1 << 30) / 3600.0, per_bps, "默认常规估算(0.45 GB/h)"

    def _history_per_camera_bps(self) -> dict[str, float]:
        """仅统计累计归档样本 >=600s 的单摄像头历史实测码率（字节/秒）。"""
        per: dict[str, list[int]] = {}
        with self.lock:
            items = list((self.state.get("done") or {}).items())
        for k, rec in items:
            if not isinstance(rec, dict):
                continue
            parts = str(k).split("|")
            if len(parts) != 3:
                continue
            try:
                a, b = int(parts[1]), int(parts[2])
                n = int(rec.get("bytes") or 0)
            except (TypeError, ValueError):
                continue
            if b <= a or n <= 0:
                continue
            d = per.setdefault(parts[0], [0, 0])
            d[0] += n
            d[1] += b - a
        return {m: (v[0] / float(v[1])) for m, v in per.items() if v[1] >= 600 and v[0] > 0}

    @staticmethod
    def _seg_time_bounds(seg: dict) -> tuple[int, int]:
        """兼容播放接口返回的 start_time/end_time 与 startTime/endTime 两种字段。"""
        try:
            st = int(seg.get("start_time") or seg.get("startTime") or 0)
            ed = int(seg.get("end_time") or seg.get("endTime") or 0)
        except (TypeError, ValueError, AttributeError):
            return 0, 0
        if st > 10 ** 12:
            st //= 1000
        if ed > 10 ** 12:
            ed //= 1000
        return st, ed

    @staticmethod
    def _day_night_seconds(a: int, b: int) -> tuple[int, int]:
        """把 [a, b] 切片按本地时间拆成白天(08:00–18:00)与夜间秒数。"""
        try:
            a_i, b_i = int(a), int(b)
        except (TypeError, ValueError):
            return 0, 0
        dur = max(0, b_i - a_i)
        if dur <= 0:
            return 0, 0
        day_secs = 0
        lt = time.localtime(a_i)
        try:
            cur_mid = int(time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1)))
        except (OverflowError, OSError, ValueError):
            # Windows mktime 对 1970 前/边界本地时间可能拒绝；用起始小时近似估算
            h = int(lt.tm_hour)
            day_secs = dur if 8 <= h < 18 else 0
            return max(0, min(dur, day_secs)), dur - max(0, min(dur, day_secs))
        end_ts = b_i
        while cur_mid < end_ts:
            d_s = cur_mid + 8 * 3600
            d_e = cur_mid + 18 * 3600
            ov = min(end_ts, d_e) - max(a_i, d_s)
            if ov > 0:
                day_secs += int(ov)
            try:
                nxt_lt = time.localtime(cur_mid + 86400)
                nxt_mid = int(time.mktime((nxt_lt.tm_year, nxt_lt.tm_mon, nxt_lt.tm_mday, 0, 0, 0, 0, 0, -1)))
            except (OverflowError, OSError, ValueError):
                break
            if nxt_mid <= cur_mid:
                break
            cur_mid = nxt_mid
        day_secs = max(0, min(dur, day_secs))
        return day_secs, dur - day_secs

    def _history_per_camera_stats(self) -> dict[str, dict]:
        """逐台统计历史归档的白天/夜间字节与时长，用于昼夜加权校准。"""
        per: dict[str, dict] = {}
        with self.lock:
            items = list((self.state.get("done") or {}).items())
        for k, rec in items:
            if not isinstance(rec, dict):
                continue
            parts = str(k).split("|")
            if len(parts) != 3:
                continue
            try:
                a, b = int(parts[1]), int(parts[2])
                n = int(rec.get("bytes") or 0)
            except (TypeError, ValueError):
                continue
            if b <= a or n <= 0:
                continue
            day_s, night_s = self._day_night_seconds(a, b)
            dur = float(b - a)
            day_b = float(n) * (day_s / dur) if day_s > 0 else 0.0
            night_b = float(n) * (night_s / dur) if night_s > 0 else 0.0
            d = per.setdefault(parts[0], {
                "total_bytes": 0.0, "total_secs": 0, "day_bytes": 0.0, "day_secs": 0,
                "night_bytes": 0.0, "night_secs": 0,
            })
            d["total_bytes"] += float(n)
            d["total_secs"] += int(b - a)
            d["day_bytes"] += day_b
            d["day_secs"] += day_s
            d["night_bytes"] += night_b
            d["night_secs"] += night_s
        out: dict[str, dict] = {}
        for mac, d in per.items():
            total_secs = int(d["total_secs"])
            day_secs = int(d["day_secs"])
            night_secs = int(d["night_secs"])
            d = dict(d)
            d["total_bps"] = (d["total_bytes"] / float(total_secs)) if total_secs > 0 else 0.0
            d["day_bps"] = (d["day_bytes"] / float(day_secs)) if day_secs > 0 else 0.0
            d["night_bps"] = (d["night_bytes"] / float(night_secs)) if night_secs > 0 else 0.0
            d["has_full_day"] = bool(total_secs >= 7200 and day_secs >= 1800 and d["total_bytes"] > 0)
            d["night_only"] = bool(night_secs >= 600 and day_secs < 1800 and d["night_bytes"] > 0)
            out[mac] = d
        return out

    @staticmethod
    def _parse_ffmpeg_out_time_us(stdout) -> float:
        """解析 FFmpeg -progress pipe:1 输出中的 out_time_us（微秒）并返回秒数。"""
        if not stdout:
            return 0.0
        try:
            txt = stdout.decode("utf-8", "replace") if isinstance(stdout, (bytes, bytearray)) else str(stdout)
        except Exception:
            return 0.0
        val = 0
        for line in txt.splitlines():
            line = line.strip()
            if line.startswith("out_time_us="):
                try:
                    us = int(line.split("=", 1)[1].strip())
                    if us > val:
                        val = us
                except (TypeError, ValueError):
                    continue
        return (val / 1e6) if val > 0 else 0.0

    @staticmethod
    def _classify_ffmpeg_rc_error(err_text: str) -> str:
        """rc != 0 时按脱敏 stderr 精确分类，严禁把失败误归为"样本过小"。"""
        s = sanitize_log_text(str(err_text or ""))
        low = s.lower()
        if "timed out" in low or "timeout" in low or "超时" in s:
            return "拉流超时"
        if any(k in low for k in ("tls", "ssl", "certificate", "gnutls", "handshake")) or "证书" in s:
            return "TLS证书错误"
        m = re.search(r"HTTP\s*(?:error\s*)?(\d{3})", s, re.I)
        if m:
            return f"HTTP {m.group(1)}"
        for code in ("401", "403", "404", "429", "500", "502", "503", "504"):
            if re.search(rf"(?<!\d){code}(?!\d)", s):
                return f"HTTP {code}"
        if any(k in low for k in ("connection", "refused", "reset", "i/o error", "network", "unreachable")):
            return "连接失败"
        return "FFmpeg封装失败"

    def _pull_sample_clip(self, mac: str, win_start: int, win_end: int,
                          clip_secs: int) -> tuple[float, float, str]:
        """单点采样：避开窗口末尾 10 秒申请 clip+25 秒播放列表，FFmpeg -t 精准截取；失败更早中点重试 1 次。"""
        ff = self.ff()
        if not ff:
            return 0.0, 0.0, "FFmpeg不可用"
        try:
            ws_i, we_i = int(win_start), int(win_end)
        except (TypeError, ValueError):
            return 0.0, 0.0, "无回放段"
        span = we_i - ws_i
        if span < 8:
            return 0.0, 0.0, "无回放段"
        safe_end = we_i - 10
        avail = max(0, safe_end - ws_i)
        try:
            clip_eff = max(1, min(int(clip_secs or 20), max(1, int(span) - 4), max(1, avail)))
        except (TypeError, ValueError):
            clip_eff = max(1, min(20, max(1, span - 4)))
        req_len = min(span, clip_eff + 25)
        primary_start = max(ws_i, we_i - req_len)
        if req_len >= span:
            retry_start = ws_i
        else:
            retry_start = ws_i + max(0, (span - req_len) // 2)
            if retry_start >= primary_start:
                retry_start = max(ws_i, primary_start - max(5, req_len // 2))
        starts = [primary_start, retry_start]
        last_reason = "样本过小"
        for attempt, req_start in enumerate(starts):
            req_end = min(we_i, req_start + clip_eff + 25)
            sample_ts = os.path.join(
                self.tmp_dir,
                f"_bitrate_probe_{_safe_name(mac, 'cam')}_{time.time_ns()}_{attempt}.ts",
            )
            hls_dir = None
            try:
                try:
                    pb = self.yk.create_playback(mac, int(req_start) * 1000, int(req_end) * 1000)
                except subprocess.TimeoutExpired:
                    last_reason = "拉流超时"
                    continue
                except Exception:
                    last_reason = "回放接口失败"
                    continue
                url = (pb or {}).get("url")
                if not url:
                    last_reason = "回放接口失败"
                    continue
                if self._is_hls_url(url):
                    hls_dir = os.path.join(
                        self.tmp_dir,
                        f"_hls_probe_{_safe_name(mac, 'cam')}_{time.time_ns()}_{attempt}",
                    )
                    try:
                        local_m3u8, _fetched_secs, _fetched_bytes = self._fetch_hls_to_local(
                            url, hls_dir, max_seconds=float(clip_eff), timeout=20.0
                        )
                    except Exception as exc:
                        last_reason = self._hls_reason_from_exc(exc)
                        self.log(sanitize_log_text(
                            f"[backup] HLS拉流失败 {mac}: {last_reason}"
                        ))
                        self._hls_cleanup_dir(hls_dir)
                        hls_dir = None
                        continue
                    cmd = [
                        ff, "-hide_banner", "-loglevel", "error", "-threads", "2",
                        "-allowed_extensions", "ALL", "-extension_picky", "0",
                        "-progress", "pipe:1", "-nostats",
                        "-i", local_m3u8, "-map", "0:v:0", "-map", "0:a:0?",
                        "-c", "copy", "-t", str(clip_eff),
                        "-avoid_negative_ts", "make_zero", "-threads", "2",
                        "-f", "mpegts", "-y", sample_ts,
                    ]
                else:
                    cmd = [
                        ff, "-hide_banner", "-loglevel", "error",
                        "-threads", "2",
                        "-analyzeduration", "3000000",
                        "-probesize", "3000000",
                        "-reconnect", "1",
                        "-reconnect_streamed", "1",
                        "-reconnect_delay_max", "5",
                        "-rw_timeout", "25000000",
                        "-progress", "pipe:1",
                        "-nostats",
                        *self._ffmpeg_hls_input_args(url),
                        "-user_agent", UA, "-referer", "https://video.komect.com/",
                        "-i", url,
                        "-map", "0:v:0", "-map", "0:a:0?",
                        "-c", "copy", "-t", str(clip_eff),
                        "-avoid_negative_ts", "make_zero",
                        "-threads", "2",
                        "-f", "mpegts", "-y", sample_ts,
                    ]
                try:
                    rc, out, err = self._run_subprocess(
                        cmd,
                        timeout=45,
                        creationflags=LOW_PRIORITY_CREATE_FLAGS,
                        env=self._ffmpeg_clean_env(),
                    )
                except subprocess.TimeoutExpired:
                    last_reason = "拉流超时"
                    continue
                except Exception as exc:
                    msg = str(exc).lower()
                    last_reason = "拉流超时" if ("超时" in str(exc) or "timeout" in msg or "timed out" in msg) else "拉流失败"
                    continue
                try:
                    rc = int(rc)
                except (TypeError, ValueError):
                    rc = -1
                sz = os.path.getsize(sample_ts) if os.path.isfile(sample_ts) else 0
                if rc != 0:
                    try:
                        err_raw = (
                            (err or b"").decode("utf-8", "replace")
                            if isinstance(err, (bytes, bytearray)) else str(err or "")
                        )
                    except Exception:
                        err_raw = str(err or "")
                    err_summary = sanitize_log_text(self._format_ffmpeg_error(err_raw.splitlines()))[:400]
                    last_reason = self._classify_ffmpeg_rc_error(err_raw)
                    self.log(sanitize_log_text(
                        f"[backup] ffmpeg采样失败 {mac} (rc={rc}, reason={last_reason}): {err_summary}"
                    ))
                    continue
                if sz < 32 * 1024:
                    last_reason = "样本过小"
                    continue
                dur = 0.0
                try:
                    _vc, _ac, dur = self._probe_video_codec(sample_ts)
                    dur = float(dur or 0.0)
                except Exception:
                    dur = 0.0
                if dur < 2.0:
                    dur = self._parse_ffmpeg_out_time_us(out)
                if dur < 2.0 and rc == 0 and sz >= 32 * 1024:
                    dur = float(clip_eff)
                if dur < 2.0:
                    last_reason = "样本过小"
                    continue
                return float(sz), float(dur), ""
            finally:
                if hls_dir:
                    self._hls_cleanup_dir(hls_dir)
                if os.path.exists(sample_ts):
                    try:
                        os.remove(sample_ts)
                    except OSError:
                        pass
        return 0.0, 0.0, last_reason

    def _sample_one_camera_bps(self, mac: str, name: str = "", target_secs: int = 20,
                               **kwargs) -> tuple[float, str, str]:
        """单台摄像头双时段白天精准采样，返回 (bps, source_label, fail_reason)，失败不静默。"""
        if "seconds" in kwargs and target_secs == 20:
            try:
                target_secs = int(kwargs.get("seconds") or 20)
            except (TypeError, ValueError):
                target_secs = 20
        display = name or mac

        def _fail(reason: str):
            why = sanitize_log_text(str(reason or "未知原因"))[:80]
            try:
                self.log(sanitize_log_text(f"[backup] 码率采样失败 {display}: {why}"))
            except Exception:
                pass
            return 0.0, "", why

        ff = self.ff()
        if not ff or not mac:
            return _fail("FFmpeg不可用" if not ff else "无回放段")
        try:
            dual_clip = max(8, min(25, int(target_secs or 20)))
        except (TypeError, ValueError):
            dual_clip = 20
        now = int(time.time())
        try:
            chs = self.yk.get_playback_channels(mac, now - 86400, now - 600) or []
        except Exception:
            return _fail("回放接口失败")

        segs: list[tuple[int, int]] = []
        for seg in chs:
            st, ed = self._seg_time_bounds(seg)
            if st > 0 and ed > st:
                segs.append((st, ed))
        if not segs:
            return _fail("无回放段")

        base_lt = time.localtime(now)
        today_mid = int(time.mktime((base_lt.tm_year, base_lt.tm_mon, base_lt.tm_mday, 0, 0, 0, 0, 0, -1)))

        def _intersect(win_s: int, win_e: int) -> list[tuple[int, int]]:
            out = []
            for st, ed in segs:
                s = max(st, win_s)
                e = min(ed, win_e)
                if e - s > 0:
                    out.append((s, e))
            return out

        morning: list[tuple[int, int]] = []
        afternoon: list[tuple[int, int]] = []
        wide: list[tuple[int, int]] = []
        for off in (-86400, 0):
            bd = today_mid + off
            morning.extend(_intersect(bd + 9 * 3600, bd + 12 * 3600))
            afternoon.extend(_intersect(bd + 14 * 3600, bd + 17 * 3600))
            wide.extend(_intersect(bd + 8 * 3600, bd + 18 * 3600))

        def _best(lst: list[tuple[int, int]], min_len: int = 0):
            vals = [x for x in lst if (x[1] - x[0]) >= min_len]
            return max(vals, key=lambda x: x[1]) if vals else None

        m_best = _best(morning, 35)
        a_best = _best(afternoon, 35)
        last_reason = ""
        if m_best is not None and a_best is not None:
            parts: list[tuple[float, float]] = []
            for win in (m_best, a_best):
                sz, dur, reason = self._pull_sample_clip(mac, win[0], win[1], dual_clip)
                if sz > 0 and dur > 0:
                    parts.append((sz, dur))
                elif reason:
                    last_reason = reason
            if len(parts) == 2:
                total_sz = sum(x[0] for x in parts)
                total_dur = sum(x[1] for x in parts)
                return total_sz / total_dur, f"双时段白天实测({int(round(total_dur))}秒)", ""
            if len(parts) == 1:
                total_sz, total_dur = parts[0]
                return total_sz / total_dur, f"白天实测({int(round(total_dur))}秒) · 爱家云回放实测", ""

        single_win = m_best or a_best
        src_prefix = "白天实测"
        if single_win is None:
            m_any = _best(morning)
            a_any = _best(afternoon)
            cand = [x for x in (m_any, a_any) if x is not None]
            if cand:
                single_win = max(cand, key=lambda x: x[1])
        if single_win is None:
            w_best = _best(wide)
            if w_best is not None:
                single_win = w_best
                src_prefix = "白天实测"
            else:
                single_win = max(segs, key=lambda x: x[1])
                src_prefix = "最近有效段实测"
        span = int(single_win[1] - single_win[0])
        clip_secs = min(30, max(1, span - 4))
        if clip_secs < 2:
            return _fail(last_reason or "无回放段")
        sz, dur, reason = self._pull_sample_clip(mac, single_win[0], single_win[1], clip_secs)
        if sz > 0 and dur > 0:
            return sz / dur, f"{src_prefix}({int(round(dur))}秒) · 爱家云回放实测", ""
        return _fail(reason or last_reason or "样本过小")

    def _sample_live_playback_bps(self, cloud_devs: list[dict]) -> tuple[float, str]:
        """兼容旧接口：在给定摄像头列表中找前 2 台可采样的执行单台云回放实测。"""
        for d in (cloud_devs or [])[:2]:
            mac = d.get("mac_id") if isinstance(d, dict) else ""
            if not mac:
                continue
            try:
                res = self._sample_one_camera_bps(str(mac))
            except Exception:
                continue
            if isinstance(res, (tuple, list)) and len(res) >= 2:
                bps, src = float(res[0] or 0.0), str(res[1] or "")
                if bps > 0:
                    return bps, src
        return 0.0, ""

    @staticmethod
    def _unpack_sample_result(res) -> tuple[float, str, str]:
        if isinstance(res, (tuple, list)):
            if len(res) >= 3:
                try:
                    return float(res[0] or 0.0), str(res[1] or ""), str(res[2] or "")
                except (TypeError, ValueError):
                    return 0.0, "", "采样异常"
            if len(res) == 2:
                try:
                    return float(res[0] or 0.0), str(res[1] or ""), ""
                except (TypeError, ValueError):
                    return 0.0, "", "采样异常"
        try:
            if res is not None:
                return float(res), "", ""
        except (TypeError, ValueError):
            pass
        return 0.0, "", "采样异常"

    def _invoke_sample_one(self, mac: str, name: str, target_secs: int = 20) -> tuple[float, str, str]:
        try:
            res = self._sample_one_camera_bps(mac, name=name, target_secs=target_secs)
        except TypeError:
            try:
                res = self._sample_one_camera_bps(mac)
            except Exception as exc:
                return 0.0, "", sanitize_log_text(f"{type(exc).__name__}")[:80]
        except Exception as exc:
            return 0.0, "", sanitize_log_text(f"{type(exc).__name__}")[:80]
        bps, src, reason = self._unpack_sample_result(res)
        if reason:
            reason = sanitize_log_text(str(reason))[:80]
        return bps, src, reason

    def probe_cameras_and_bitrate(self, sample_live: bool = True, progress_cb=None,
                                  force_live: bool = False) -> dict:
        """逐台检测全部云存摄像头真实码率：历史昼夜校准 + 双时段白天实测 + 自适应并发。"""
        if not self.yk.logged_in():
            return {"ok": False, "msg": "尚未登录移动爱家账号"}
        devs = self.yk.get_devices(force=True) or []
        self._refresh_name_disambig(devs)
        cloud_devs = [d for d in devs if d.get("mac_id") and d.get("cloud_status") == 1]
        self.devices_seen = {"total": len(devs), "cloud": len(cloud_devs), "ts": time.time()}
        total = len(cloud_devs)
        if total == 0:
            self._probed_per_bps = {}
            self._probed_per_src = {}
            self._probed_avg_bps = 0.0
            self._probed_bitrate_source = ""
            return {
                "ok": True,
                "total_cameras": len(devs),
                "cloud_cameras": 0,
                "bps": 0,
                "kbps": 0.0,
                "gb_per_hour": 0.0,
                "bitrate_source": "无云存摄像头",
                "per_camera": [],
                "probed_count": 0,
                "total_gb_per_hour": 0.0,
                "total_gb_per_day": 0.0,
                "probe_workers": 1,
            }

        history_stats = self._history_per_camera_stats()
        measured: dict[str, tuple[float, str, str]] = {}
        pending_names: dict[str, tuple[str, dict]] = {}
        done = 0

        def _emit_progress(name: str = ""):
            if progress_cb is not None:
                try:
                    progress_cb(done, total, name)
                except Exception:
                    pass

        for d in cloud_devs:
            mac = str(d.get("mac_id") or "")
            nm = self.device_name(mac, d)
            st = history_stats.get(mac) or {}
            if st.get("has_full_day"):
                bps_h = float(st.get("total_bps") or 0.0)
                if bps_h > 0:
                    measured[mac] = (bps_h, "历史归档实测(含白天)", nm)
                    done += 1
                    _emit_progress(nm)
                    continue
            # 夜间历史/无历史：进入实时白天补测（force_live=True 强制重新采样，不复用旧结果）
            pending_names[mac] = (nm, st)

        live_results: dict[str, tuple[float, str, str]] = {}
        live_failures: dict[str, str] = {}
        try:
            with self.lock:
                active_cnt = len(self.active)
        except Exception:
            active_cnt = 0
        workers = 1 if active_cnt > 0 else 2
        self._last_probe_workers = workers
        if pending_names:
            if sample_live:
                try:
                    with ThreadPoolExecutor(max_workers=workers) as pool:
                        futs = {
                            pool.submit(self._invoke_sample_one, mac, nm, 20): (mac, nm)
                            for mac, (nm, _st) in pending_names.items()
                        }
                        for fut in as_completed(futs):
                            mac, nm = futs[fut]
                            try:
                                bps, src, reason = fut.result()
                            except Exception:
                                bps, src, reason = 0.0, "", "采样异常"
                            if bps > 0:
                                live_results[mac] = (bps, src, reason)
                            else:
                                live_failures[mac] = reason or ""
                                # 真实采样函数内部已写 1 行脱敏日志；若被外部 mock 返回失败原因，这里补写 1 行
                                try:
                                    is_real = getattr(self._sample_one_camera_bps, "__func__", None) is CameraBackupManager._sample_one_camera_bps
                                except Exception:
                                    is_real = False
                                if reason and not is_real:
                                    self.log(sanitize_log_text(f"[backup] 码率采样失败 {nm}: {reason}"))
                            done += 1
                            _emit_progress(nm)
                except Exception:
                    for mac, (nm, _st) in pending_names.items():
                        if mac not in live_results:
                            live_failures.setdefault(mac, "采样异常")
                            done += 1
                            _emit_progress(nm)
            else:
                for _mac, (nm, _st) in pending_names.items():
                    done += 1
                    _emit_progress(nm)

        successes = [v[0] for v in measured.values() if v[0] > 0] + [
            v[0] for v in live_results.values() if v[0] > 0
        ]
        fallback_bps = (sum(successes) / len(successes)) if successes else 0.45 * (1 << 30) / 3600.0
        cache = getattr(self, "_probed_per_bps", None)
        if not isinstance(cache, dict):
            cache = {}
            self._probed_per_bps = cache

        per_camera = []
        live_count = 0
        hist_count = 0
        weighted_count = 0
        night_fallback_count = 0
        for d in cloud_devs:
            mac = str(d.get("mac_id") or "")
            nm = self.device_name(mac, d)
            st = history_stats.get(mac) or {}
            if mac in measured:
                bps, src, _ = measured[mac]
                hist_count += 1
                cache[mac] = bps
            elif mac in live_results:
                bps, src, _reason = live_results[mac]
                if st.get("night_only") and float(st.get("night_bps") or 0.0) > 0:
                    night_bps = float(st["night_bps"])
                    bps = 0.5 * bps + 0.5 * night_bps
                    src = "昼夜加权实测(白天+夜间历史)"
                    weighted_count += 1
                else:
                    live_count += 1
                cache[mac] = bps
            else:
                reason = live_failures.get(mac) or ""
                if st.get("night_only") and float(st.get("night_bps") or 0.0) > 0:
                    bps = float(st["night_bps"])
                    src = "历史归档(仅夜间)"
                    night_fallback_count += 1
                elif successes:
                    bps = fallback_bps
                    src = f"回退均值({reason})" if reason else "回退均值估算"
                else:
                    bps = 0.45 * (1 << 30) / 3600.0
                    src = f"回退均值({reason} · 默认0.45 GB/h)" if reason else "默认估算(0.45 GB/h)"
            gbh_raw = max(0.08, min(3.0, bps * 3600.0 / float(1 << 30)))
            per_camera.append(
                {
                    "mac": mac,
                    "name": nm,
                    "bps": int(round(bps)),
                    "kbps": round(bps / 1024.0, 1),
                    "gb_per_hour": round(gbh_raw, 2),
                    "gb_per_day": round(gbh_raw * 24.0, 2),
                    "source": src,
                }
            )

        valid_probe_macs = {str(x.get("mac") or "") for x in per_camera if x.get("mac")}
        for stale_mac in list(cache.keys()):
            if str(stale_mac) not in valid_probe_macs:
                cache.pop(stale_mac, None)
        for stale_mac in list((getattr(self, "_probed_per_src", {}) or {}).keys()):
            if str(stale_mac) not in valid_probe_macs:
                self._probed_per_src.pop(stale_mac, None)
        probed_count = sum(
            1 for x in per_camera
            if not str(x.get("source") or "").startswith(("回退均值", "默认估算"))
        )
        total_gbh = round(sum(float(x.get("gb_per_hour") or 0) for x in per_camera), 2)
        avg_gbh = round(total_gbh / float(total), 2) if total > 0 else 0.45
        if probed_count == total and total > 0:
            if weighted_count:
                src_label = "逐台实测（昼夜加权实测 + 历史归档/爱家云回放实测）"
            elif live_count and hist_count:
                src_label = "逐台实测（历史归档实测 + 爱家云回放实测）"
            elif live_count:
                src_label = "逐台实测（爱家云回放实测）"
            elif night_fallback_count:
                src_label = "逐台历史归档实测（仅夜间）"
            else:
                src_label = "逐台历史归档实测码率"
        elif probed_count > 0:
            src_label = "逐台实测（部分回退估算）"
        else:
            src_label = "默认常规估算(0.45 GB/h)"
        # Tab1/Tab2 统一口径：保存每台来源、成功实测均值与总体来源
        self._probed_per_src = {
            str(x.get("mac") or ""): str(x.get("source") or "")
            for x in per_camera if x.get("mac")
        }
        calibrated_success = [
            float(x.get("bps") or 0.0) for x in per_camera
            if float(x.get("bps") or 0.0) > 0
            and not str(x.get("source") or "").startswith(("回退均值", "默认估算"))
        ]
        self._probed_avg_bps = (
            sum(calibrated_success) / float(len(calibrated_success))
        ) if calibrated_success else 0.0
        self._probed_bitrate_source = src_label
        avg_bps = avg_gbh * (1 << 30) / 3600.0
        return {
            "ok": True,
            "total_cameras": len(devs),
            "cloud_cameras": total,
            "bps": int(round(avg_bps)),
            "kbps": round(avg_bps / 1024.0, 1),
            "gb_per_hour": avg_gbh,
            "bitrate_source": src_label,
            "per_camera": per_camera,
            "probed_count": probed_count,
            "total_gb_per_hour": total_gbh,
            "total_gb_per_day": round(total_gbh * 24.0, 1),
            "probe_workers": workers,
        }

    def estimate_day(self, date_str: str, macs: Optional[list[str]] = None) -> dict:
        """实测预测某一天全部云存储摄像头的总录像时长、预计占盘 GB 与未备份 GB（只查时段不下载）。"""
        if not self.yk.logged_in():
            return {"ok": False, "msg": "请先登录移动爱家摄像头账号"}
        day0, day1 = self._day_range(date_str)
        bps, per_bps, src_label = self._bitrate_estimate()
        only = set(macs or self.cfg.get("devices") or [])
        devs = self.yk.get_devices(force=True) or []
        self._refresh_name_disambig(devs)
        slice_sec = max(60, int(self.cfg.get("slice_min", 30)) * 60)
        rows = []
        tot_dur = tot_bytes = tot_slices = tot_missing = miss_bytes = 0
        for d in devs:
            mac = d.get("mac_id")
            if not mac or (only and mac not in only) or d.get("cloud_status") != 1:
                continue
            nm = self.device_name(mac, d)
            row_src = str((getattr(self, "_probed_per_src", {}) or {}).get(mac) or src_label)
            try:
                chs = self.yk.get_playback_channels(mac, int(day0), int(day1)) or []
            except Exception as exc:
                rows.append({"mac": mac, "name": nm, "error": str(exc)[:80],
                             "bitrate_source": row_src})
                continue
            dur = nslice = nmiss = miss_dur = 0
            cov: dict = {}
            for ch in chs:
                try:
                    s0 = max(day0, int(ch["start_time"]))
                    e0 = min(day1, int(ch["end_time"]))
                except Exception:
                    continue
                if e0 <= s0:
                    continue
                dur += e0 - s0
                for a, b in self.split_slice(s0, e0, slice_sec):
                    if b - a < 1:
                        continue
                    nslice += 1
                for ga, gb in self._uncovered_intervals(
                    mac, s0, e0, cov, min_gap_sec=2, include_inflight=False
                ):
                    miss_dur += gb - ga
                    nmiss += max(1, (gb - ga + slice_sec - 1) // slice_sec)
            mbps = per_bps.get(mac) or bps
            est = int(dur * mbps)
            mbytes = int(miss_dur * mbps)
            rows.append(
                {
                    "mac": mac,
                    "name": nm,
                    "segments": len(chs),
                    "duration": int(dur),
                    "bytes": est,
                    "gb": round(est / float(1 << 30), 2),
                    "gb_per_hour": round(mbps * 3600.0 / float(1 << 30), 2),
                    "slices": nslice,
                    "missing_slices": nmiss,
                    "missing_bytes": mbytes,
                    "missing_gb": round(mbytes / float(1 << 30), 2),
                    "bitrate_source": row_src,
                }
            )
            tot_dur += dur
            tot_bytes += est
            tot_slices += nslice
            tot_missing += nmiss
            miss_bytes += mbytes

        ok_rows = [r for r in rows if not r.get("error")]
        cam_n = len(ok_rows)
        self.devices_seen = {"total": len(devs), "cloud": cam_n, "ts": int(time.time())}
        avg_gb_h = round((tot_bytes / float(1 << 30)) / max(0.1, tot_dur / 3600.0), 2) if tot_dur > 0 else 0.45
        return {
            "ok": True,
            "date": date_str,
            "bitrate_source": src_label,
            "devices": rows,
            "total": {
                "devices": cam_n,
                "duration": int(tot_dur),
                "bytes": int(tot_bytes),
                "gb": round(tot_bytes / float(1 << 30), 2),
                "slices": tot_slices,
                "missing_slices": tot_missing,
                "missing_bytes": int(miss_bytes),
                "missing_gb": round(miss_bytes / float(1 << 30), 2),
                "avg_gb_per_hour_per_cam": avg_gb_h,
            },
        }

    def rescue_earliest_days(
        self,
        days: float = 2.0,
        macs: Optional[list[str]] = None,
        on_progress: Optional[Callable[[dict], None]] = None,
    ) -> dict:
        """一键紧急抢救：先把最早 N 天（默认 2 天）内尚未备份的全部临期录像按最老优先抢救到本地防崩溃缓存。"""
        if self.cfg.get("paused"):
            return {"ok": False, "msg": "当前处于暂停状态，请先点击继续"}
        if not self.yk.logged_in():
            return {"ok": False, "msg": "尚未登录移动爱家摄像头账号"}
        if not self.resolve_target():
            return {"ok": False, "msg": "尚未登录中国移动云盘账号"}
        ok_disk, msg_disk = self._disk_guard()
        if not ok_disk:
            return {"ok": False, "msg": msg_disk}

        now = time.time()
        retain_sec = max(1, int(self.cfg.get("retain_days", 3) or 3)) * 86400
        safe_sec = max(120, int(self.cfg.get("safe_minutes", 10) or 10) * 60)
        ws = now - retain_sec + 180
        slice_sec = max(60, int(self.cfg.get("slice_min", 30)) * 60)
        safe_right = now - safe_sec
        we = min(safe_right, ws + max(0.5, float(days or 2.0)) * 86400)
        if we < safe_right:
            # 受 days 截断的右边界向下对齐到本地零点起的 slice_sec 整点网格，避免在半小时中间制造残缺尾片
            try:
                lt = time.localtime(we)
                day0_local = int(time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1)))
                we = day0_local + int((int(we) - day0_local) // slice_sec) * slice_sec
            except (OverflowError, OSError, ValueError):
                we = int(int(we) // slice_sec * slice_sec)
        if we <= ws:
            return {"ok": True, "queued": 0, "skipped": 0, "msg": "该窗口内没有可抢救片段"}
        win_str = f"{_fmt(ws, '%m-%d %H:%M')} ~ {_fmt(we, '%m-%d %H:%M')}"

        only = set(macs or self.cfg.get("devices") or [])
        self._emit_progress(on_progress, {
            "stage": "init", "current": 0, "total": 0, "window_str": win_str,
            "label": "正在读取摄像头列表并规划抢救窗口…",
        })
        devs = self.yk.get_devices(force=True) or []
        self._refresh_name_disambig(devs)
        cloud_devs = [
            d for d in devs
            if d.get("mac_id") and (not only or d.get("mac_id") in only) and d.get("cloud_status") == 1
        ]
        n_cloud = len(cloud_devs)
        pending = []
        skipped = segs = 0
        cov: dict = {}
        for idx, d in enumerate(cloud_devs, 1):
            mac = d.get("mac_id")
            nm = self.device_name(mac, d)
            self._emit_progress(on_progress, {
                "stage": "camera", "current": idx - 1, "total": n_cloud,
                "window_str": win_str, "camera": nm,
                "label": f"正在扫描临期录像 [{idx}/{n_cloud}] {nm}…",
                "queued": len(pending), "skipped": skipped, "segments": segs,
            })
            try:
                chs = self.yk.get_playback_channels(mac, int(ws), int(we)) or []
            except Exception as exc:
                err_short = str(exc)[:100]
                self.log(f"[backup] 紧急抢救查询 {nm} 失败: {err_short}")
                self._emit_progress(on_progress, {
                    "stage": "camera_done", "current": idx, "total": n_cloud,
                    "window_str": win_str, "camera": nm,
                    "detail": f"✗ [{idx}/{n_cloud}] {nm}：查询失败（{err_short}）",
                    "queued": len(pending), "skipped": skipped, "segments": segs,
                })
                continue
            cam_new = cam_skip = 0
            for ch in chs:
                try:
                    s0 = max(int(ws), int(ch["start_time"]))
                    e0 = min(int(we), int(ch["end_time"]))
                except Exception:
                    continue
                if e0 <= s0:
                    continue
                segs += 1
                uncovered = self._uncovered_intervals(mac, s0, e0, cov, min_gap_sec=2)
                if not uncovered:
                    sk = max(1, (e0 - s0 + slice_sec - 1) // slice_sec)
                    skipped += sk
                    cam_skip += sk
                    continue
                for ga, gb in uncovered:
                    for a, b in self.split_slice(ga, gb, slice_sec):
                        if b - a < 1:
                            continue
                        pending.append((mac, a, b, nm))
                        cam_new += 1
            self._emit_progress(on_progress, {
                "stage": "camera_done", "current": idx, "total": n_cloud,
                "window_str": win_str, "camera": nm,
                "label": f"已扫描 [{idx}/{n_cloud}] {nm}",
                "detail": f"✓ [{idx}/{n_cloud}] {nm}：发现待抢救 {cam_new} 片，已覆盖 {cam_skip} 片",
                "queued": len(pending), "skipped": skipped, "segments": segs,
            })

        # 严格从最早（最先过期）开始抢救
        pending.sort(key=lambda j: (j[1], j[0]))
        queued = 0
        for pmac, pa, pb, pnm in pending:
            if self.enqueue(pmac, pa, pb, force=True, name=pnm, source="rescue"):
                queued += 1
        self._ensure_workers()
        self.log(
            f"[backup] 紧急抢救最早 {days:g} 天（{win_str}）："
            f"入队 {queued} 片（跳过已备份/已缓存 {skipped} 片）"
        )
        res = {
            "ok": True,
            "queued": queued,
            "skipped": skipped,
            "segments": segs,
            "window_str": win_str,
        }
        self._emit_progress(on_progress, {
            "stage": "done", "current": n_cloud, "total": max(1, n_cloud),
            "window_str": win_str,
            "label": f"紧急抢救扫描完成：新入队 {queued} 片，跳过已备份 {skipped} 片",
            "queued": queued, "skipped": skipped, "segments": segs, "result": res,
        })
        return res

    def _is_beyond_retain(self, start_ts: int, margin_sec: int = 180) -> bool:
        """按云存储保留天数精确到秒判断：超过 retain_days（含边界缓冲秒）的录像绝不拉流。"""
        ret_sec = int(self.cfg.get("retain_days", 3) or 0) * 86400
        if ret_sec <= 0 or not start_ts:
            return False
        try:
            a = int(start_ts)
        except (TypeError, ValueError):
            return False
        return (a + ret_sec) <= (time.time() + max(0, int(margin_sec or 0)))

    def backup_day(
        self,
        date_str: str,
        macs: Optional[list[str]] = None,
        on_progress: Optional[Callable[[dict], None]] = None,
    ) -> dict:
        if self.cfg.get("paused"):
            return {"ok": False, "msg": "已暂停备份，请先点击继续"}
        if not self.yk.logged_in():
            return {"ok": False, "msg": "尚未登录移动爱家账号"}
        if not self.resolve_target():
            return {"ok": False, "msg": "尚未登录移动云盘账号"}
        ok_disk, msg_disk = self._disk_guard()
        if not ok_disk:
            return {"ok": False, "msg": msg_disk}
        day0, day1 = self._day_range(date_str)
        now = time.time()
        ret_sec = int(self.cfg.get("retain_days", 3) or 0) * 86400
        if ret_sec > 0:
            min_valid = int(now - ret_sec + 180)
            if day1 <= min_valid:
                return {"ok": True, "date": date_str, "queued": 0, "skipped": 0, "segments": 0, "msg": "该日期已超过云存保留期，无可拉流录像"}
            day0 = max(day0, min_valid)
        only = set(macs or self.cfg.get("devices") or [])
        devs = self.yk.get_devices(force=True) or []
        self._refresh_name_disambig(devs)
        cloud_devs = [
            d for d in devs
            if d.get("mac_id") and (not only or d.get("mac_id") in only) and d.get("cloud_status") == 1
        ]
        n_cloud = len(cloud_devs)
        slice_sec = max(60, int(self.cfg.get("slice_min", 30)) * 60)
        queued = skipped = segs = 0
        pending = []
        for idx, d in enumerate(cloud_devs, 1):
            mac = d.get("mac_id")
            nm = self.device_name(mac, d)
            self._emit_progress(on_progress, {
                "stage": "camera", "current": idx - 1, "total": n_cloud,
                "window_str": date_str, "camera": nm,
                "label": f"正在扫描 {date_str} [{idx}/{n_cloud}] {nm}…",
                "queued": len(pending), "skipped": skipped, "segments": segs,
            })
            try:
                chs = self.yk.get_playback_channels(mac, int(day0), int(day1)) or []
            except Exception as exc:
                err_short = str(exc)[:100]
                self.log(f"[backup] 整日备份 {nm} 查询失败: {err_short}")
                self._emit_progress(on_progress, {
                    "stage": "camera_done", "current": idx, "total": n_cloud,
                    "window_str": date_str, "camera": nm,
                    "detail": f"✗ {date_str} [{idx}/{n_cloud}] {nm}：查询失败（{err_short}）",
                    "queued": len(pending), "skipped": skipped, "segments": segs,
                })
                continue
            cov = {}
            cam_new = cam_skip = 0
            for ch in chs:
                try:
                    s0 = max(day0, int(ch["start_time"]))
                    e0 = min(day1, int(ch["end_time"]))
                except Exception:
                    continue
                if e0 <= s0:
                    continue
                segs += 1
                uncovered = self._uncovered_intervals(mac, s0, e0, cov, min_gap_sec=2)
                if not uncovered:
                    sk = max(1, (e0 - s0 + slice_sec - 1) // slice_sec)
                    skipped += sk
                    cam_skip += sk
                    continue
                for gap_a, gap_b in uncovered:
                    for a, b in self.split_slice(gap_a, gap_b, slice_sec):
                        if b - a < 1:
                            continue
                        pending.append((mac, a, b, nm))
                        cam_new += 1
            self._emit_progress(on_progress, {
                "stage": "camera_done", "current": idx, "total": n_cloud,
                "window_str": date_str, "camera": nm,
                "label": f"已扫描 {date_str} [{idx}/{n_cloud}] {nm}",
                "detail": f"✓ {date_str} [{idx}/{n_cloud}] {nm}：发现缺失 {cam_new} 片，已覆盖 {cam_skip} 片",
                "queued": len(pending), "skipped": skipped, "segments": segs,
            })
        # 默认始终按最早时间优先排队（离 72 小时过期最近的先抢救）
        if str(self.cfg.get("order_mode") or "time") == "camera":
            pending.sort(key=lambda j: (j[0], j[1]))
        else:
            pending.sort(key=lambda j: (j[1], j[0]))
        for pmac, pa, pb, pnm in pending:
            if self.enqueue(pmac, pa, pb, force=True, name=pnm, source="cold"):
                queued += 1
        self._ensure_workers()
        self.log(f"[backup] 整日冷备份 {date_str}: {segs} 段录像, 入队 {queued} 片, 跳过已备份 {skipped} 片")
        res = {"ok": True, "date": date_str, "queued": queued, "skipped": skipped, "segments": segs}
        self._emit_progress(on_progress, {
            "stage": "done", "current": n_cloud, "total": max(1, n_cloud),
            "window_str": date_str,
            "label": f"整日备份 {date_str} 扫描完成：新入队 {queued} 片，跳过已备份 {skipped} 片",
            "queued": queued, "skipped": skipped, "segments": segs, "result": res,
        })
        return res

    def _gap_days(self, scope: str = "yesterday") -> tuple[list[str], float, float]:
        cfg = self.cfg
        now = time.time()
        retain_sec = max(1, int(cfg.get("retain_days", 3) or 3)) * 86400
        dm = max(3600, int(cfg.get("deep_margin_hours", 6) or 0) * 3600)
        ws = now - max(0, retain_sec - dm) + 300
        if str(scope) == "now":
            we = now - 300
        else:
            lt = time.localtime(now)
            we = int(time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1))) - 300
        if we <= ws:
            we = ws + 3600
        days = []
        cur = ws
        while cur < we:
            days.append(time.strftime("%Y-%m-%d", time.localtime(cur)))
            cur += 86400
        last = time.strftime("%Y-%m-%d", time.localtime(we))
        if not days or days[-1] != last:
            days.append(last)
        return days, ws, we

    def backup_gap(
        self,
        macs: Optional[list[str]] = None,
        scope: str = "yesterday",
        on_progress: Optional[Callable[[dict], None]] = None,
    ) -> dict:
        if self.cfg.get("paused"):
            return {"ok": False, "msg": "已暂停备份，请先点击继续"}
        if not self.resolve_target():
            return {"ok": False, "msg": "尚未登录移动云盘账号"}
        days, ws, we = self._gap_days(scope)
        win_str = f"{_fmt(ws, '%m-%d %H:%M')} ~ {_fmt(we, '%m-%d %H:%M')}"
        queued = skipped = segs = 0
        total_days = max(1, len(days))
        self._emit_progress(on_progress, {
            "stage": "init", "current": 0, "total": total_days, "window_str": win_str,
            "label": f"准备查漏补缺：共 {len(days)} 天（{', '.join(days)}）…",
        })
        for d_idx, ds in enumerate(days, 1):
            def _sub_cb(ev, _d_idx=d_idx, _ds=ds):
                if ev.get("stage") == "done":
                    return
                sub_cur = int(ev.get("current") or 0)
                sub_tot = max(1, int(ev.get("total") or 1))
                overall = (_d_idx - 1) * 100 + int(sub_cur * 100 / sub_tot)
                payload = dict(ev)
                payload["current"] = overall
                payload["total"] = total_days * 100
                payload["window_str"] = win_str
                payload["label"] = f"第 {_d_idx}/{total_days} 天 ({_ds}) · {ev.get('label') or ''}"
                payload["queued"] = queued + int(ev.get("queued") or 0)
                payload["skipped"] = skipped + int(ev.get("skipped") or 0)
                payload["segments"] = segs + int(ev.get("segments") or 0)
                self._emit_progress(on_progress, payload)
            try:
                r = self.backup_day(ds, macs, on_progress=_sub_cb if on_progress else None)
                if r.get("ok"):
                    queued += int(r.get("queued") or 0)
                    skipped += int(r.get("skipped") or 0)
                    segs += int(r.get("segments") or 0)
            except Exception as exc:
                self.log(f"[backup] 查漏补缺 {ds} 失败: {str(exc)[:100]}")
                self._emit_progress(on_progress, {
                    "stage": "day_error", "current": d_idx * 100, "total": total_days * 100,
                    "window_str": win_str, "detail": f"✗ {ds} 扫描失败：{str(exc)[:100]}",
                    "queued": queued, "skipped": skipped, "segments": segs,
                })
        self.log(f"[backup] 查漏补缺 {win_str}: 入队 {queued} 片, 跳过 {skipped} 片")
        res = {"ok": True, "queued": queued, "skipped": skipped, "segments": segs, "days": days, "window_str": win_str}
        self._emit_progress(on_progress, {
            "stage": "done", "current": total_days * 100, "total": total_days * 100,
            "window_str": win_str,
            "label": f"查漏补缺完成：新入队 {queued} 片，跳过已备份 {skipped} 片",
            "queued": queued, "skipped": skipped, "segments": segs, "result": res,
        })
        return res

    def redownload(self, key: str) -> dict:
        parts = str(key or "").split("|")
        if len(parts) != 3:
            return {"ok": False, "msg": "key 格式应为 mac|start|end"}
        mac, a, b = parts[0], int(parts[1]), int(parts[2])
        if b <= a:
            return {"ok": False, "msg": "时间段无效"}
        if self._is_beyond_retain(a, margin_sec=60):
            return {"ok": False, "msg": "该片段已超过云存保留期，云端录像已过期无法拉流"}
        k = self._key(mac, a, b)
        name = self.device_name(mac)
        with self.lock:
            self.state["done"].pop(k, None)
            self.state["fail"].pop(k, None)
            self._state_dirty = True
        self._save_state(force=True)
        if not self.enqueue(mac, a, b, force=True, name=name):
            return {"ok": False, "msg": "该片段已在队列中"}
        self._ensure_workers()
        self.log(f"[backup] 重下片段: {name} {_fmt(a, '%m-%d %H:%M')} → {_fmt(b, '%H:%M')}")
        return {"ok": True, "queued": 1, "key": k}

    def repair_missing(self, limit: int = 20) -> dict:
        if self.cfg.get("paused") or self.auth_lost or not self.resolve_target():
            return {"ok": False, "msg": "条件未就绪"}
        ok_disk, msg_disk = self._disk_guard()
        if not ok_disk:
            return {"ok": False, "msg": msg_disk}
        now = time.time()
        retain_sec = int(self.cfg.get("retain_days", 3)) * 86400
        dm = max(3600, int(self.cfg.get("deep_margin_hours", 6) or 0) * 3600)
        ws = now - max(0, retain_sec - dm) + 300
        we = now - 300
        jobs = []
        with self.lock:
            for k, rec in list(self.state["done"].items()):
                if not isinstance(rec, dict) or rec.get("cloud") != "missing":
                    continue
                parts = k.split("|")
                if len(parts) != 3:
                    continue
                a0, b0 = int(parts[1]), int(parts[2])
                if ws <= a0 <= we:
                    jobs.append((k, parts[0], a0, b0, rec.get("name") or ""))
        if limit and len(jobs) > limit:
            jobs = jobs[:limit]
        n = 0
        for k, mac, a0, b0, nm in jobs:
            with self.lock:
                self.state["done"].pop(k, None)
                self._state_dirty = True
            if self.enqueue(mac, a0, b0, force=True, name=nm):
                n += 1
        if n:
            self._save_state(force=True)
            self._ensure_workers()
            self._last_repair = now
        return {"ok": True, "requeued": n}

    def repair_failed(self, limit: int = 20, force: bool = False) -> dict:
        if self.cfg.get("paused") or self.auth_lost or not self.resolve_target():
            return {"ok": False, "msg": "条件未就绪"}
        now = time.time()
        retain_sec = int(self.cfg.get("retain_days", 3)) * 86400
        dm = max(3600, int(self.cfg.get("deep_margin_hours", 6) or 0) * 3600)
        ws = now - max(0, retain_sec - dm) + 300
        we = now - 300
        retry_max = int(self.cfg.get("retry_max", 3) or 3)
        wait = int(self.cfg.get("retry_delay_min", 10) or 10) * 60
        jobs = []
        with self.lock:
            fail = self.state.get("fail") or {}
            for k in list(fail.keys()):
                rec = fail.get(k) or {}
                parts = str(k).split("|")
                if len(parts) != 3:
                    fail.pop(k, None)
                    continue
                a, b = int(parts[1]), int(parts[2])
                if b < ws or a > we:
                    continue
                if not force:
                    if int(rec.get("count", 0) or 0) >= retry_max:
                        continue
                    if rec.get("last") and now - int(rec["last"]) < wait:
                        continue
                fail.pop(k, None)
                jobs.append((parts[0], a, b, rec.get("name") or ""))
                if limit and len(jobs) >= limit:
                    break
            if jobs:
                self._state_dirty = True
        for mac, a, b, nm in jobs:
            self.enqueue(mac, a, b, force=True, name=nm)
        if jobs:
            self._save_state(force=True)
            self._ensure_workers()
        return {"ok": True, "requeued": len(jobs)}

    def requeue_missing(self) -> dict:
        r1 = self.repair_missing(limit=0)
        r2 = self.repair_failed(limit=0, force=True)
        return {
            "ok": bool(r1.get("ok") or r2.get("ok")),
            "requeued": int(r1.get("requeued") or 0) + int(r2.get("requeued") or 0),
        }

    def queue_detail(self, limit: int = 200) -> list[dict]:
        rows = []
        with self.lock:
            for act in self.active.values():
                rows.append(
                    {
                        "kind": "active",
                        "key": act.get("key") or "",
                        "name": act.get("name") or "",
                        "slice": act.get("slice") or "",
                        "phase": act.get("phase") or "处理中",
                        "pct": act.get("pct") or 0,
                    }
                )
        with self.q.mutex:
            raw = [item[2] for item in sorted(self.q.queue, key=lambda x: (x[0], x[1]))[:limit]]
        for job in raw:
            a, b = int(job.get("start") or 0), int(job.get("end") or 0)
            rows.append(
                {
                    "kind": "queued",
                    "key": job.get("key") or "",
                    "name": job.get("name") or self.device_name(job.get("mac") or ""),
                    "slice": f"{_fmt(a, '%m-%d %H:%M')} → {_fmt(b, '%H:%M')}",
                    "phase": "排队等待",
                    "pct": 0,
                }
            )
        return rows[:limit]

    def cancel_queued(self, key: str = "") -> int:
        key = str(key or "").strip()
        removed = []
        with self.q.mutex:
            keep = []
            for entry in list(self.q.queue):
                job = entry[2]
                if (not key) or str(job.get("key") or "") == key:
                    removed.append(str(job.get("key") or ""))
                else:
                    keep.append(entry)
            if removed:
                import heapq

                self.q.queue.clear()
                self.q.queue.extend(keep)
                heapq.heapify(self.q.queue)
        for _ in removed:
            try:
                self.q.task_done()
            except ValueError:
                break
        with self.lock:
            for k in removed:
                self.queued.discard(k)
        return len(removed)

    # ---------------- 下载 / 转封装 / 直传上传 ----------------

    @staticmethod
    def _ffmpeg_clean_env() -> dict:
        """剥离代理环境变量，与 ydkj_core / yun139_client 保持一致强制直连。"""
        env = dict(os.environ)
        for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
            env.pop(k, None)
        return env

    @staticmethod
    def _ffmpeg_hls_input_args(url: str) -> list[str]:
        """兼容 FFmpeg 8/9（imageio-ffmpeg v9.x gnutls 构建默认开启 tls_verify 与 extension_picky）。"""
        args = [
            "-extension_picky", "0",
            "-allowed_extensions", "ALL",
            "-seg_max_retry", "3",
        ]
        if (url or "").strip().lower().startswith("https://"):
            args += ["-tls_verify", "0"]
        return args

    @staticmethod
    def _format_ffmpeg_error(errbuf: list[str]) -> str:
        """提取真正的 ffmpeg 根因报错（避免长签名 URL 把前面的 TLS/HTTP 错误挤出截断窗口）。"""
        cleaned: list[str] = []
        for raw in errbuf[-16:]:
            s = (raw or "").strip()
            if not s:
                continue
            # 脱敏并缩短超长 URL，保留域名与路径前缀以便定位节点
            s = re.sub(r"https?://([^/\s]+)/[^\s]*", r"https://\1/...", s)
            cleaned.append(s)
        if not cleaned:
            return "无 stderr 输出"
        key_lines = [
            s for s in cleaned
            if any(
                k in s.lower()
                for k in (
                    "tls", "ssl", "certificate", "http error", "server returned",
                    "403", "404", "500", "502", "503", "refused", "reset",
                    "timed out", "invalid", "i/o error", "failed", "error",
                )
            )
            and not s.startswith("Error opening input file ")
            and s != "Error opening input files"
        ]
        picked = key_lines[-4:] if key_lines else cleaned[-4:]
        return " | ".join(picked)[:300]

    # ---------------- Python 直连 HLS 引擎（绕开 FFmpeg GnuTLS 子切片证书局限） ----------------

    @staticmethod
    def _is_hls_url(url: str) -> bool:
        try:
            u = urlsplit(str(url or "").strip())
            return u.scheme.lower() in ("http", "https") and ".m3u8" in (u.path or "").lower()
        except Exception:
            return False

    @staticmethod
    def _hls_url_host(url: str) -> str:
        try:
            return urlsplit(str(url or "")).hostname or "unknown"
        except Exception:
            return "unknown"

    @staticmethod
    def _hls_default_verify():
        try:
            if certifi is not None:
                return certifi.where()
        except Exception:
            pass
        return True

    @staticmethod
    def _hls_reason_from_exc(exc) -> str:
        """把 HLS/网络异常收敛为脱敏中文原因（不含任何签名参数）。"""
        if isinstance(exc, RuntimeError):
            s = str(exc)
        else:
            s = str(exc or type(exc).__name__)
        s = sanitize_log_text(s)
        m = re.search(r"HTTP\s*(\d{3})", s, re.I)
        if m:
            return f"HTTP {m.group(1)}"
        low = s.lower()
        if "tls" in low or "ssl" in low or "证书" in s or "握手" in s:
            return "TLS握手失败"
        if "超时" in s or "timeout" in low or "timed out" in low:
            return "拉流超时"
        if "空列表" in s:
            return "HLS空列表"
        if "连接" in s or "refused" in low or "reset" in low or "connection" in low:
            return "连接失败"
        return s[:60] or "连接失败"

    def _hls_cleanup_dir(self, work_dir: str):
        if not work_dir:
            return
        try:
            shutil.rmtree(work_dir, ignore_errors=True)
        except Exception:
            pass
        try:
            with self.lock:
                self._active_hls_dirs.discard(os.path.abspath(work_dir))
        except Exception:
            pass

    def _hls_http_get(self, url: str, timeout: float = 20.0, session=None, headers=None,
                      verify_state=None, sink_path: Optional[str] = None,
                      on_chunk: Optional[Callable[[int], None]] = None,
                      check_abort: Optional[Callable[[], None]] = None):
        """独立 Session 直连 HTTPS GET：certifi 优先校验，SSLError 自动降级 verify=False 重试并脱敏日志。"""
        own_session = session is None
        sess = session
        if sess is None:
            sess = requests.Session()
        try:
            sess.trust_env = False
        except Exception:
            pass
        if verify_state is None:
            verify_state = {"verify": self._hls_default_verify(), "downgraded": False}
        req_headers = {"User-Agent": UA, "Referer": "https://video.komect.com/"}
        if headers:
            req_headers.update(headers)
        resp = None
        fp = None
        try:
            for _attempt in (0, 1):
                verify = verify_state.get("verify", self._hls_default_verify())
                if verify_state.get("downgraded"):
                    verify = False
                try:
                    if verify is False:
                        with warnings.catch_warnings():
                            warnings.simplefilter("ignore")
                            resp = sess.get(url, headers=req_headers, timeout=timeout,
                                            verify=False, stream=True)
                    else:
                        resp = sess.get(url, headers=req_headers, timeout=timeout,
                                        verify=verify, stream=True)
                    break
                except requests.exceptions.SSLError:
                    if verify is not False:
                        verify_state["verify"] = False
                        verify_state["downgraded"] = True
                        host = self._hls_url_host(url)
                        self.log(sanitize_log_text(
                            f"[backup] HLS TLS证书校验失败({host})，已切换 verify=False 重试"
                        ))
                        continue
                    raise RuntimeError("TLS握手失败")
                except requests.exceptions.Timeout:
                    raise RuntimeError("拉流超时")
                except requests.exceptions.RequestException as exc:
                    txt = str(exc).lower()
                    if any(k in txt for k in ("certificate", "ssl", "tls", "handshake")):
                        if verify is not False:
                            verify_state["verify"] = False
                            verify_state["downgraded"] = True
                            host = self._hls_url_host(url)
                            self.log(sanitize_log_text(
                                f"[backup] HLS TLS证书校验失败({host})，已切换 verify=False 重试"
                            ))
                            continue
                        raise RuntimeError("TLS握手失败")
                    if "timed out" in txt or "timeout" in txt:
                        raise RuntimeError("拉流超时")
                    raise RuntimeError("连接失败")
            if resp is None:
                raise RuntimeError("连接失败")
            status = int(getattr(resp, "status_code", getattr(resp, "status", 200)) or 200)
            if status >= 400:
                raise RuntimeError(f"HTTP {status}")
            collected = bytearray() if sink_path is None else None
            total_written = 0
            if sink_path:
                fp = open(sink_path, "wb")

            def _consume(chunk):
                nonlocal total_written
                if not chunk:
                    return
                if check_abort is not None:
                    check_abort()
                if fp is not None:
                    fp.write(chunk)
                else:
                    collected.extend(chunk)
                total_written += len(chunk)
                if on_chunk is not None:
                    on_chunk(len(chunk))

            def _consume_chunk(chunk):
                if not chunk:
                    return
                if len(chunk) <= 65536:
                    _consume(chunk)
                    return
                for off in range(0, len(chunk), 65536):
                    _consume(chunk[off:off + 65536])

            if hasattr(resp, "iter_content"):
                try:
                    it = resp.iter_content(chunk_size=65536)
                except TypeError:
                    it = resp.iter_content(65536)
                for chunk in it:
                    _consume_chunk(chunk)
            else:
                data = getattr(resp, "content", b"") or b""
                if isinstance(data, str):
                    data = data.encode("utf-8")
                for i in range(0, len(data), 65536):
                    _consume_chunk(data[i:i + 65536])
            if check_abort is not None:
                check_abort()
            if sink_path is not None:
                try:
                    if fp is not None:
                        fp.flush()
                except Exception:
                    pass
                return int(total_written)
            return bytes(collected or b"")
        finally:
            if fp is not None:
                try:
                    fp.close()
                except Exception:
                    pass
            if resp is not None:
                try:
                    resp.close()
                except Exception:
                    pass
            if own_session:
                try:
                    sess.close()
                except Exception:
                    pass

    def _fetch_hls_to_local(self, url: str, work_dir: str, max_seconds: float = 0.0,
                            timeout: float = 20.0, on_bytes=None, on_progress=None,
                            check_abort=None, headers=None, session=None) -> tuple[str, float, int]:
        """Python 直连下载未加密/标准 HLS 到本地 work_dir，返回 (local.m3u8, 已取 EXTINF 秒数, 字节数)。"""
        work_abs = os.path.abspath(str(work_dir))
        os.makedirs(work_abs, exist_ok=True)
        with self.lock:
            self._active_hls_dirs.add(work_abs)
        ok = False
        own_session = session is None
        sess = session
        try:
            if sess is None:
                sess = requests.Session()
            try:
                sess.trust_env = False
            except Exception:
                pass
            verify_state = {"verify": self._hls_default_verify(), "downgraded": False}
            base_url = url

            def _get_text(u: str) -> str:
                data = self._hls_http_get(
                    u, timeout=timeout, session=sess, headers=headers,
                    verify_state=verify_state, check_abort=check_abort,
                )
                if isinstance(data, (bytes, bytearray)):
                    return bytes(data).decode("utf-8", "replace")
                return str(data or "")

            text = _get_text(base_url)
            if "#EXT-X-STREAM-INF" in text.upper():
                variant = None
                lines = text.splitlines()
                for i, raw in enumerate(lines):
                    if raw.strip().upper().startswith("#EXT-X-STREAM-INF"):
                        for nxt in lines[i + 1:]:
                            ns = nxt.strip()
                            if not ns:
                                continue
                            if ns.startswith("#"):
                                break
                            variant = ns
                            break
                        if variant:
                            break
                if not variant:
                    raise RuntimeError("HLS空列表")
                base_url = urljoin(base_url, variant)
                text = _get_text(base_url)

            # 解析媒体播放列表（保留 EXTINF / DISCONTINUITY / KEY）
            segments = []
            pending_disc = False
            current_key = None
            last_extinf = None
            last_dur = 0.0
            for raw in text.splitlines():
                line = raw.strip()
                if not line:
                    continue
                up = line.upper()
                if up.startswith("#EXT-X-KEY"):
                    current_key = line
                    continue
                if up.startswith("#EXT-X-DISCONTINUITY"):
                    pending_disc = True
                    continue
                if up.startswith("#EXTINF:"):
                    last_extinf = line
                    try:
                        dur_txt = line.split(":", 1)[1].split(",", 1)[0].strip()
                        last_dur = float(dur_txt)
                    except Exception:
                        last_dur = 0.0
                    continue
                if line.startswith("#"):
                    continue
                seg_url = urljoin(base_url, line)
                segments.append({
                    "url": seg_url,
                    "extinf": last_extinf or "#EXTINF:0,",
                    "dur": float(last_dur or 0.0),
                    "discontinuity": bool(pending_disc),
                    "key": current_key,
                })
                pending_disc = False
                last_extinf = None
                last_dur = 0.0
            if not segments:
                raise RuntimeError("HLS空列表")

            max_sec = 0.0
            try:
                max_sec = float(max_seconds or 0.0)
            except (TypeError, ValueError):
                max_sec = 0.0
            if max_sec > 0:
                target = max_sec + 2.0
                selected = []
                acc = 0.0
                for seg in segments:
                    selected.append(seg)
                    acc += max(0.0, float(seg.get("dur") or 0.0))
                    if acc >= target:
                        break
                if not selected:
                    selected = segments[:1]
            else:
                selected = list(segments)

            # 改写并下载 KEY（如果有）
            key_cache: dict[str, str] = {}

            def _rewrite_key_line(key_line: str) -> str:
                if not key_line:
                    return key_line
                m = re.search(r'URI="([^"]*)"', key_line)
                if not m:
                    return key_line
                uri = m.group(1).strip()
                if not uri or uri.lower().startswith("data:"):
                    return key_line
                kurl = urljoin(base_url, uri)
                local_name = key_cache.get(kurl)
                if not local_name:
                    local_name = f"key_{len(key_cache)}.key"
                    kdata = self._hls_http_get(
                        kurl, timeout=timeout, session=sess, headers=headers,
                        verify_state=verify_state, check_abort=check_abort,
                    )
                    if not isinstance(kdata, (bytes, bytearray)):
                        kdata = str(kdata or "").encode("utf-8")
                    with open(os.path.join(work_abs, local_name), "wb") as kf:
                        kf.write(bytes(kdata))
                    key_cache[kurl] = local_name
                return re.sub(r'URI="[^"]*"', f'URI="{local_name}"', key_line, count=1)

            total_selected_dur = sum(max(0.0, float(s.get("dur") or 0.0)) for s in selected)
            total_bytes = 0
            done_dur = 0.0
            for idx, seg in enumerate(selected):
                if check_abort is not None:
                    check_abort()
                seg_path = os.path.join(work_abs, f"seg_{idx:04d}.ts")
                last_exc = None
                prev_total = total_bytes
                seg_ok = False
                for attempt in range(4):
                    try:
                        if os.path.exists(seg_path):
                            try:
                                os.remove(seg_path)
                            except OSError:
                                pass

                        def _inc_bytes(n):
                            nonlocal total_bytes
                            if n and n > 0:
                                total_bytes += int(n)
                                if on_bytes is not None:
                                    on_bytes(int(n))

                        got = self._hls_http_get(
                            seg["url"], timeout=timeout, session=sess, headers=headers,
                            verify_state=verify_state, sink_path=seg_path,
                            on_chunk=_inc_bytes,
                            check_abort=check_abort,
                        )

                        # 若外部替代实现直接返回 bytes 而未写文件，则补写到 seg_path
                        if not os.path.exists(seg_path) and isinstance(got, (bytes, bytearray)):
                            with open(seg_path, "wb") as sf:
                                for off in range(0, len(got), 65536):
                                    chunk = bytes(got[off:off + 65536])
                                    sf.write(chunk)
                                    total_bytes += len(chunk)
                                    if on_bytes is not None:
                                        on_bytes(len(chunk))
                        if not os.path.exists(seg_path):
                            raise RuntimeError("连接失败")
                        seg_ok = True
                        break
                    except Exception as exc:
                        msg = str(exc or "")
                        if any(k in msg for k in ("已暂停", "磁盘空间不足", "临时目录", "拉流卡住", "拉流超过总时限")):
                            raise
                        last_exc = exc
                        if attempt < 3:
                            try:
                                time.sleep([0.5, 1.5, 3.0][attempt])
                            except Exception:
                                pass
                            continue
                        break
                if not seg_ok:
                    try:
                        if os.path.exists(seg_path):
                            os.remove(seg_path)
                    except OSError:
                        pass
                    raise RuntimeError(self._hls_reason_from_exc(last_exc))
                seg_sz = os.path.getsize(seg_path)
                if total_bytes == prev_total and seg_sz > 0:
                    # 兼容替代 _hls_http_get 直接写文件但未触发 on_chunk 的情况
                    total_bytes += seg_sz
                    if on_bytes is not None:
                        on_bytes(seg_sz)
                done_dur += max(0.0, float(seg.get("dur") or 0.0))
                if on_progress is not None:
                    try:
                        on_progress(done_dur, total_selected_dur or done_dur)
                    except Exception:
                        pass

            max_dur = max([float(s.get("dur") or 0.0) for s in selected] + [1.0])
            out_lines = [
                "#EXTM3U",
                "#EXT-X-VERSION:3",
                f"#EXT-X-TARGETDURATION:{max(1, int(max_dur + 0.999))}",
                "#EXT-X-MEDIA-SEQUENCE:0",
            ]
            for idx, seg in enumerate(selected):
                if seg.get("discontinuity"):
                    out_lines.append("#EXT-X-DISCONTINUITY")
                if seg.get("key"):
                    out_lines.append(_rewrite_key_line(str(seg["key"])))
                out_lines.append(str(seg.get("extinf") or "#EXTINF:0,"))
                out_lines.append(f"seg_{idx:04d}.ts")
            out_lines.append("#EXT-X-ENDLIST")
            local_m3u8 = os.path.join(work_abs, "local.m3u8")
            with open(local_m3u8, "w", encoding="utf-8", newline="\n") as f:
                f.write("\n".join(out_lines) + "\n")
            ok = True
            return local_m3u8, float(done_dur), int(total_bytes)
        finally:
            if own_session and sess is not None:
                try:
                    sess.close()
                except Exception:
                    pass
            if not ok:
                self._hls_cleanup_dir(work_abs)

    def _download(self, job: dict, idx: int = 0) -> tuple[str, str]:
        mac, a, b = job["mac"], job["start"], job["end"]
        # 前后各留 overlap_sec(默认2秒) 重叠，确保关键帧(GOP)对齐，切片衔接处一秒不缺！
        ov = max(0, min(10, int(self.cfg.get("overlap_sec", 2) or 0)))
        req_a = max(0, int(a) - ov)
        req_b = int(b) + ov
        pb = self.yk.create_playback(mac, req_a * 1000, req_b * 1000)
        url = (pb or {}).get("url")
        if not url:
            raise RuntimeError("createPlayback 未返回流地址")
        ff = self.ff()
        if not ff:
            raise RuntimeError("找不到 ffmpeg，请安装 imageio-ffmpeg 或配置 PATH")
        ts_path = os.path.join(self.tmp_dir, f"{_safe_name(mac, 'dev')}_{a}_{b}.ts")
        dur = max(1, b - a)
        deadline = time.time() + min(dur * (8 if job.get("slow") else 4) + 300, 3 * 3600)
        is_hls = self._is_hls_url(url)
        hls_dir = None
        if is_hls:
            hls_dir = os.path.join(
                self.tmp_dir,
                f"_hls_dl_{_safe_name(mac, 'dev')}_{a}_{b}_{time.time_ns()}",
            )
            hls_state = {"bytes": 0, "last_progress": time.time(), "last_disk_chk": time.time()}

            def _on_bytes(delta: int):
                if not delta or delta <= 0:
                    return
                hls_state["bytes"] += int(delta)
                hls_state["last_progress"] = time.time()
                self.transfer.board.record_ydkj_down(int(delta))
                with self.lock:
                    if idx in self.active:
                        self.active[idx]["bytes"] = hls_state["bytes"]

            def _on_progress(done_sec: float, total_sec: float):
                hls_state["last_progress"] = time.time()
                if total_sec and total_sec > 0:
                    pct = max(0.0, min(95.0, (float(done_sec) / float(total_sec)) * 95.0))
                else:
                    pct = min(95.0, hls_state["bytes"] / float(max(1, dur)) * 95.0)
                with self.lock:
                    if idx in self.active:
                        self.active[idx]["pct"] = round(pct, 1)

            def _check_abort():
                if self._stop or self.cfg.get("paused") or (not self.cfg.get("enabled") and not job.get("force")):
                    raise RuntimeError("已暂停")
                now_t = time.time()
                if now_t > deadline:
                    raise RuntimeError("拉流超过总时限")
                if now_t - hls_state["last_progress"] > 180:
                    raise RuntimeError("拉流卡住(180s 无新数据)")
                if now_t - hls_state["last_disk_chk"] >= 5.0:
                    hls_state["last_disk_chk"] = now_t
                    try:
                        need_min = max(1.0, float(self.cfg.get("min_free_gb", 5) or 5) * 0.5)
                        free_now = shutil.disk_usage(self.tmp_dir).free / float(1 << 30)
                        if free_now < need_min:
                            raise RuntimeError(
                                f"磁盘空间不足({free_now:.1f}GB < 紧急底线{need_min:.1f}GB)，已紧急中止拉流"
                            )
                    except OSError:
                        pass
                    tmp_cap_b = float(self.cfg.get("tmp_max_gb", 5) or 5) * (1 << 30)
                    if tmp_cap_b > 0:
                        _, tmp_now = self.tmp_usage()
                        if tmp_now > tmp_cap_b * 1.25:
                            self.cleanup_tmp(force=False)
                            _, tmp_now = self.tmp_usage()
                            if tmp_now > tmp_cap_b * 1.25:
                                raise RuntimeError(
                                    f"拉流临时目录已严重超限({tmp_now / float(1 << 30):.1f}GB > 上限 {self.cfg.get('tmp_max_gb', 5)}GB×1.25)，已紧急中止当前拉流"
                                )

            try:
                local_m3u8, _fetched_secs, total_bytes = self._fetch_hls_to_local(
                    url, hls_dir, max_seconds=0, timeout=30.0,
                    on_bytes=_on_bytes, on_progress=_on_progress, check_abort=_check_abort,
                )
                if hls_state["bytes"] <= 0 and int(total_bytes or 0) > 0:
                    _on_bytes(int(total_bytes))
                with self.lock:
                    if idx in self.active:
                        self.active[idx]["pct"] = 95.0
                cmd = [
                    ff, "-hide_banner", "-loglevel", "error", "-threads", "2",
                    "-allowed_extensions", "ALL", "-extension_picky", "0",
                    "-progress", "pipe:1", "-nostats",
                    "-i", local_m3u8, "-map", "0:v:0", "-map", "0:a:0?",
                    "-c", "copy", "-t", str(dur + ov * 2 + 4),
                    "-avoid_negative_ts", "make_zero", "-threads", "2",
                    "-f", "mpegts", "-y", ts_path,
                ]
            except Exception as exc:
                self._hls_cleanup_dir(hls_dir)
                hls_dir = None
                msg = sanitize_log_text(str(exc or type(exc).__name__))
                raise RuntimeError(msg)
        else:
            cmd = [
                ff, "-hide_banner", "-loglevel", "info",
                "-threads", "2",
                "-progress", "pipe:1", "-nostats",
                *self._ffmpeg_hls_input_args(url),
                "-user_agent", UA, "-referer", "https://video.komect.com/",
                "-analyzeduration", "3000000", "-probesize", "3000000",
                "-reconnect", "1", "-reconnect_streamed", "1",
                "-reconnect_delay_max", "5",
                "-rw_timeout", "30000000",
                "-i", url,
                "-map", "0:v:0", "-map", "0:a:0?",
                "-c", "copy",
                "-t", str(dur + ov * 2 + 4),
                "-avoid_negative_ts", "make_zero",
                "-threads", "2",
                "-f", "mpegts", "-y", ts_path,
            ]
        try:
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                creationflags=LOW_PRIORITY_CREATE_FLAGS,
                env=self._ffmpeg_clean_env(),
            )
        except Exception:
            if hls_dir:
                self._hls_cleanup_dir(hls_dir)
            raise
        self._register_proc(proc)
        errbuf: list[str] = []
        last_progress = time.time()
        last_us = -1
        last_sz = 0
        last_reported_sz = 0
        last_disk_chk = time.time()

        def _report_ydkj_delta():
            nonlocal last_reported_sz
            if is_hls:
                return
            try:
                if os.path.exists(ts_path):
                    cur_sz = os.path.getsize(ts_path)
                    if cur_sz > last_reported_sz:
                        delta = cur_sz - last_reported_sz
                        last_reported_sz = cur_sz
                        self.transfer.board.record_ydkj_down(delta)
                        with self.lock:
                            if idx in self.active:
                                self.active[idx]["bytes"] = cur_sz
            except OSError:
                pass

        def _read_err():
            for line in iter(proc.stderr.readline, b""):
                errbuf.append(line.decode("utf-8", "replace").strip())
                if len(errbuf) > 400:
                    del errbuf[:200]

        t_err = threading.Thread(target=_read_err, daemon=True)
        t_err.start()

        lines: queue.Queue = queue.Queue()

        def _pump():
            try:
                for raw in iter(proc.stdout.readline, b""):
                    lines.put(raw)
            finally:
                lines.put(None)

        threading.Thread(target=_pump, daemon=True).start()
        ok = False
        try:
            while True:
                try:
                    raw = lines.get(timeout=2)
                except queue.Empty:
                    raw = b""
                if raw is None:
                    break
                if raw:
                    line = raw.decode("utf-8", "replace").strip()
                    if line.startswith("out_time_us="):
                        try:
                            us = int(line.split("=", 1)[1])
                            if us > last_us:
                                last_us = us
                                last_progress = time.time()
                            if is_hls:
                                pct = max(95.0, min(99.0, 95.0 + min(4.0, us / 1e6 / dur * 4.0)))
                            else:
                                pct = max(0.0, min(99.0, us / 1e6 / dur * 100))
                            with self.lock:
                                if idx in self.active:
                                    self.active[idx]["pct"] = round(pct, 1)
                        except Exception:
                            pass
                    elif line == "progress=end":
                        _report_ydkj_delta()
                        break
                _report_ydkj_delta()
                if self._stop or self.cfg.get("paused") or (not self.cfg.get("enabled") and not job.get("force")):
                    proc.kill()
                    raise RuntimeError("已暂停")
                # 拉流中途每 5 秒紧急核查磁盘余量 + 临时目录缓存预算，杜绝异常码率或并发写爆磁盘
                now_t = time.time()
                if now_t - last_disk_chk >= 5.0:
                    last_disk_chk = now_t
                    try:
                        need_min = max(1.0, float(self.cfg.get("min_free_gb", 5) or 5) * 0.5)
                        free_now = shutil.disk_usage(self.tmp_dir).free / float(1 << 30)
                        if free_now < need_min:
                            proc.kill()
                            raise RuntimeError(
                                f"磁盘空间不足({free_now:.1f}GB < 紧急底线{need_min:.1f}GB)，已紧急中止拉流"
                            )
                    except OSError:
                        pass
                    tmp_cap_b = float(self.cfg.get("tmp_max_gb", 5) or 5) * (1 << 30)
                    if tmp_cap_b > 0:
                        _, tmp_now = self.tmp_usage()
                        if tmp_now > tmp_cap_b * 1.25:
                            self.cleanup_tmp(force=False)
                            _, tmp_now = self.tmp_usage()
                            if tmp_now > tmp_cap_b * 1.25:
                                proc.kill()
                                raise RuntimeError(
                                    f"拉流临时目录已严重超限({tmp_now / float(1 << 30):.1f}GB > 上限 {self.cfg.get('tmp_max_gb', 5)}GB×1.25)，已紧急中止当前拉流"
                                )
                if now_t - last_progress > 180:
                    sz = os.path.getsize(ts_path) if os.path.exists(ts_path) else 0
                    if sz > last_sz + 65536:
                        last_sz = sz
                        last_progress = now_t
                if now_t > deadline or now_t - last_progress > 180:
                    proc.kill()
                    raise RuntimeError(
                        "拉流卡住(180s 无新数据)" if now_t - last_progress > 180 else "拉流超过总时限"
                    )
            if not os.path.exists(ts_path) or os.path.getsize(ts_path) < 32 * 1024:
                tail = self._format_ffmpeg_error(errbuf)
                if errbuf:
                    safe_err = sanitize_log_text(" || ".join(errbuf[-8:]))[:600]
                    self.log(f"[backup] ffmpeg stderr({mac}): {safe_err}")
                raise RuntimeError(f"下载文件过小或失败: {tail}")
            ok = True
            return ts_path, "\n".join(errbuf[-80:])
        finally:
            try:
                proc.wait(timeout=20)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            self._unregister_proc(proc)
            _report_ydkj_delta()
            t_err.join(timeout=3)
            if not ok:
                # 暂停/超时/磁盘保护/文件过小等异常退出：进程句柄释放后立即清理半成品 .ts
                try:
                    if os.path.exists(ts_path):
                        os.remove(ts_path)
                except OSError:
                    pass
            if hls_dir:
                self._hls_cleanup_dir(hls_dir)

    @staticmethod
    def _judge_duration(dur: float, span: int) -> tuple[bool, bool]:
        """判断下载到的片段完整性，返回 (ok, partial)。

        一秒不漏原则：
        - 任意有效短片（哪怕 3 秒尾片）只要 dur >= 1s 且覆盖 >=92% 均完整归档 (True, False)；
        - 长片若少超过 10 秒且低于 92%，标记 partial=True（触发优先重下补全；若仍断流再按实际归档保底）。
        """
        try:
            span = int(span or 0)
            dur = float(dur or 0)
        except (TypeError, ValueError):
            return True, False
        if dur <= 0:
            return (False, False) if span >= 5 else (True, False)
        if span <= 15 or dur >= span * 0.92 or (span - dur) <= 10:
            return True, False
        if dur >= max(3.0, span * 0.10):
            return True, True
        return False, False

    def _probe_video_codec(self, path: str) -> tuple[str, str, float]:
        ff = self.ff()
        try:
            _rc, _out, err = self._run_subprocess(
                [ff, "-hide_banner", "-i", path],
                timeout=60,
                creationflags=CREATE_NO_WINDOW,
            )
            txt = (err or b"").decode("utf-8", "replace")
        except Exception:
            return "", "", 0.0
        v = a = ""
        d = 0.0
        m = re.search(r"Video:\s*([a-zA-Z0-9_]+)", txt)
        if m:
            v = m.group(1).lower()
        m = re.search(r"Audio:\s*([a-zA-Z0-9_]+)", txt)
        if m:
            a = m.group(1).lower()
        m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", txt)
        if m:
            d = int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3))
        return v, a, d

    def _remux_mp4(self, ts_path: str, mp4_path: str) -> str:
        ff = self.ff()
        vcodec, acodec, _ = self._probe_video_codec(ts_path)
        if acodec in ("pcm_alaw", "pcm_mulaw", "pcm_s16le", "pcm_s16be"):
            cmd = [
                ff, "-hide_banner", "-loglevel", "error", "-threads", "2", "-i", ts_path,
                "-map", "0:v:0", "-map", "0:a:0?",
                "-c:v", "copy", "-c:a", "aac", "-b:a", "64k", "-ar", "44100", "-ac", "1",
            ]
        else:
            cmd = [
                ff, "-hide_banner", "-loglevel", "error", "-threads", "2", "-i", ts_path,
                "-map", "0:v:0", "-map", "0:a:0?", "-c", "copy",
            ]
        if vcodec == "hevc":
            cmd += ["-tag:v", "hvc1"]
        cmd += ["-threads", "2", "-movflags", "+faststart", "-f", "mp4", "-y", mp4_path]
        rc, _out, err_bytes = self._run_subprocess(
            cmd, timeout=900, creationflags=LOW_PRIORITY_CREATE_FLAGS
        )
        if rc != 0 or not os.path.exists(mp4_path) or os.path.getsize(mp4_path) < 32 * 1024:
            err = sanitize_log_text((err_bytes or b"").decode("utf-8", "replace")[-300:])
            raise RuntimeError(f"转封装失败: {err}")
        return mp4_path

    def _stage_mp4_for_upload(self, mp4_path: str, dev_name: str, mac: str, a: int, b: int) -> tuple[str, str, str]:
        """把转封装好的 MP4 原子移入本地暂存缓存目录 pending_uploads/，崩溃不丢文件。"""
        safe_dev = _safe_name(dev_name, "device")
        day = _fmt(a, "%Y-%m-%d")
        hm_a, hm_b = _fmt(a, "%H%M"), _fmt(b, "%H%M")
        # 正常片段用 HHMM-HHMM；短尾/精确补漏片段(<120s或同分钟)带秒 HHMMSS-HHMMSS 防重名覆盖
        if hm_a == hm_b or (b - a) < 120:
            span_name = f"{_fmt(a, '%H%M%S')}-{_fmt(b, '%H%M%S')}"
        else:
            span_name = f"{hm_a}-{hm_b}"
        fname = f"{span_name}.mp4"
        os.makedirs(self.transfer.staging_dir, exist_ok=True)
        staged_name = f"cam__{safe_dev}__{day}__{span_name}__{_safe_name(mac, 'dev')}_{int(a)}_{int(b)}.mp4"
        staged_path = os.path.join(self.transfer.staging_dir, staged_name)
        shutil.move(mp4_path, staged_path)
        return staged_path, f"{safe_dev}/{day}", fname

    def _upload_direct(
        self,
        staged_path: str,
        target: dict,
        rel_sub_dir: str,
        fname: str,
        backup_meta: dict,
        idx: int,
    ) -> dict:
        """直传通道：把本地暂存缓存里的 MP4 直接上传至移动云盘，仅落云确认后自动删除缓存。"""
        cloud_dir = f"{target['cloud_root']}/{rel_sub_dir}"

        def _on_prog(done: int, total: int):
            pct = (done * 100.0 / total) if total else 100.0
            with self.lock:
                if idx in self.active:
                    self.active[idx]["pct"] = round(pct, 1)

        def _check():
            if self._stop or self.cfg.get("paused"):
                raise TransferPaused("已暂停")

        return self.transfer.upload_file_sync(
            local_path=staged_path,
            cloud_dir_path=cloud_dir,
            cloud_name=fname,
            account=target["account"],
            scope="backup",
            overwrite_mode="skip_if_larger",
            delete_local_on_success=True,
            backup_meta=backup_meta,
            on_progress=_on_prog,
            check_interrupt=_check,
        )

    def _run_job(self, job: dict, idx: int = 0, sync_upload: bool = False) -> bool:
        """阶段1执行：拉流下载 -> 无损转封装MP4 -> 原子落入 pending_uploads 本地缓存 -> 交给阶段2异步直传。

        sync_upload=True 仅用于同步单测；正常后台运行采用两级解耦，拉流线程落完本地缓存立刻抢救下一片临期录像！
        """
        mac, a, b = job["mac"], job["start"], job["end"]
        key = job["key"]
        t0 = time.time()
        name = job.get("name") or self.device_name(mac)
        phase = "pull"

        # 精确到秒过期检查：用片段起点 start 判定，剩余不足 3 分钟直接放弃，绝不白占拉流线程
        ret_sec = int(self.cfg.get("retain_days", 3) or 0) * 86400
        if ret_sec > 0 and a and (a + ret_sec) < (time.time() + 180) and not sync_upload:
            with self.lock:
                self.queued.discard(key)
            self.log(f"[backup] 跳过已临近72小时精确过期的切片: {name} {_fmt(a, '%m-%d %H:%M')}")
            return False

        with self.lock:
            self.active[idx] = {
                "key": key,
                "mac": mac,
                "name": name,
                "start": a,
                "end": b,
                "slice": f"{_fmt(a, '%m-%d %H:%M')} → {_fmt(b, '%H:%M')}",
                "pct": 0.0,
                "phase": "拉流下载",
                "bytes": 0,
            }
        ts_path = mp4_path = staged_path = None
        try:
            target = self.resolve_target()
            if not target:
                raise RuntimeError("移动云盘账号未就绪")
            ts_path, _ = self._download(job, idx)
            with self.lock:
                if idx in self.active:
                    self.active[idx]["phase"] = "转封装MP4"
            mp4_path = ts_path[:-3] + ".mp4"
            self._remux_mp4(ts_path, mp4_path)
            try:
                if ts_path and os.path.exists(ts_path):
                    os.remove(ts_path)
                ts_path = None
            except OSError:
                pass

            _vc, _ac, _dur = self._probe_video_codec(mp4_path)
            ok_dur, partial = self._judge_duration(_dur, b - a)
            if not ok_dur:
                raise RuntimeError(f"录像时长不足: {_dur:.0f}s / 计划 {b - a}s")
            # 一秒不漏：若长片段发生明显截断(partial=True)，先尝试重下最多 2 次，保留时长最完整的那一份
            if partial and not sync_upload and int(job.get("trunc_retry") or 0) < 2:
                best_dur = float(_dur or 0)
                best_mp4 = mp4_path
                for attempt_i in range(2):
                    self.log(f"[backup] 检测到片段可能被CDN截断({best_dur:.0f}s/{b - a}s)，自动补拉第 {attempt_i + 1}/2 次以确保不缺秒")
                    ts2 = mp4_2 = None
                    try:
                        ts2, _ = self._download(job, idx)
                        mp4_2 = ts2[:-3] + f"_r{attempt_i + 1}.mp4"
                        self._remux_mp4(ts2, mp4_2)
                        _, _, dur2 = self._probe_video_codec(mp4_2)
                        if dur2 > best_dur:
                            old_best = best_mp4
                            best_mp4 = mp4_2
                            mp4_path = best_mp4
                            best_dur = dur2
                            mp4_2 = None
                            if old_best and os.path.exists(old_best):
                                try:
                                    os.remove(old_best)
                                except OSError:
                                    pass
                        ok2, part2 = self._judge_duration(best_dur, b - a)
                        if ok2 and not part2:
                            partial = False
                            break
                    except Exception:
                        break
                    finally:
                        for tmp_p in (ts2, mp4_2):
                            if tmp_p and tmp_p != best_mp4 and os.path.exists(tmp_p):
                                try:
                                    os.remove(tmp_p)
                                except OSError:
                                    pass
                mp4_path = best_mp4
                _dur = best_dur
            size = os.path.getsize(mp4_path)

            # 原子移入本地崩溃保护缓存池 pending_uploads/
            staged_path, rel_sub_dir, fname = self._stage_mp4_for_upload(mp4_path, name, mac, a, b)
            mp4_path = None

            backup_meta = {
                "job_key": key,
                "mac": mac,
                "start": a,
                "end": b,
                "name": name,
                "dur": int(_dur or 0),
                "partial": bool(partial),
                "source": job.get("source") or "continuous",
                "local_path": staged_path,
            }

            if not sync_upload:
                # 两级解耦：立刻交由直传引擎后台上传（已 fsync 写入账本），拉流线程马上抢救下一片！
                cloud_dir = f"{target['cloud_root']}/{rel_sub_dir}"
                self.transfer.enqueue_staged_backup(
                    staged_path=staged_path,
                    cloud_dir_path=cloud_dir,
                    cloud_name=fname,
                    account=target["account"],
                    backup_meta=backup_meta,
                )
                self.log(
                    f"[backup] 已落本地防崩溃缓存({size / 1048576.0:.1f} MB, 耗时 {time.time() - t0:.1f}s)，交由直传通道上传 -> {cloud_dir}/{fname}"
                )
                self.auth_lost = False
                return True

            with self.lock:
                if idx in self.active:
                    self.active[idx].update(phase="直传云盘", bytes=size, pct=0.0)
            phase = "upload"
            res = self._upload_direct(staged_path, target, rel_sub_dir, fname, backup_meta, idx)
            self.mark_recovered_upload_done(backup_meta, res)
            self.auth_lost = False
            self.cloud_auth_lost = False
            return True
        except (TransferPaused, TransferCancelled) as exc:
            with self.lock:
                self.queued.discard(key)
            if isinstance(exc, TransferPaused):
                # 若已经暂存到本地 pending_uploads，无需放回下载队列，续传账本已完整保存
                if not staged_path:
                    self._put_job(job)
                self.log(f"[backup] 任务已暂停（本地缓存与断点已保留）: {name} {key}")
            return False
        except Exception as exc:
            msg = str(exc)[:300]
            if isinstance(exc, TokenExpiredError) or (
                isinstance(exc, Yun139Error) and (exc.http_status == 401 or str(exc.code) == "401")
            ):
                self.cloud_auth_lost = True
                self.last_error = f"移动云盘登录已失效，请重新登录: {msg[:120]}"
                try:
                    self.notifier.notify_urgent("auth", title="移动云盘登录态已过期", message=self.last_error)
                except Exception:
                    pass
            elif (
                not isinstance(exc, Yun139Error)
                and not msg.startswith(("下载文件过小或失败", "转封装失败", "拉流"))
                and (
                    re.search(r"code\s*=\s*(?:1007|1009|1014)\b", msg, re.I)
                    or any(k in msg for k in ("未登录", "登录已失效", "登录失效", "未授权"))
                    or re.search(r"token\s*(?:失效|过期|无效|invalid|expired)", msg, re.I)
                )
            ):
                self.auth_lost = True
                self.last_error = f"移动爱家登录已失效: {msg[:120]}"
                try:
                    self.notifier.notify_urgent("auth", title="移动爱家登录态已过期", message=self.last_error)
                except Exception:
                    pass
            if msg == "已暂停":
                with self.lock:
                    self.queued.discard(key)
                if not staged_path:
                    self._put_job(job)
                return False
            if msg == "拉流超过总时限" and not job.get("slow"):
                job["slow"] = True
                with self.lock:
                    self.queued.discard(key)
                self._put_job(job)
                self.log(f"[backup] 拉流过慢，延长时限重试: {key}")
                return False

            env_err = any(k in msg for k in ("移动云盘账号未就绪", "No space", "空间不足", "NO_ACCOUNT"))
            with self.lock:
                f = self.state["fail"].setdefault(key, {"count": 0})
                f["count"] = 0 if env_err else int(f.get("count", 0)) + 1
                f["env"] = bool(env_err)
                f["last"] = int(time.time())
                f["err"] = msg
                f["name"] = name
                self._state_dirty = True
            self._save_state()
            self._bump_stats("fail", 0)
            is_up_fail = bool(staged_path) and phase == "upload"
            fail_status = "up_fail" if is_up_fail else "pull_fail"
            day = _fmt(a, "%Y-%m-%d") if a else _fmt(time.time(), "%Y-%m-%d")
            slice_label = f"{_fmt(a, '%m-%d %H:%M')} → {_fmt(b, '%H:%M')}" if a else "-"
            safe_msg = sanitize_log_text(msg)[:300]
            self._append_log(
                {
                    "ts": int(time.time()),
                    "time": _fmt(time.time()),
                    "day": day,
                    "mac": mac,
                    "name": name,
                    "start": a,
                    "end": b,
                    "slice": slice_label,
                    "bytes": 0,
                    "elapsed": round(time.time() - t0, 1),
                    "status": fail_status,
                    "source": job.get("source") or "continuous",
                    "local_path": staged_path if is_up_fail else "",
                    "err": safe_msg,
                    "remote": "",
                    "dingtalk_notified": False,
                }
            )
            try:
                self.notifier.notify_failure(
                    fail_status, name, slice_label, safe_msg,
                    local_path=str(staged_path or "") if is_up_fail else "",
                    mac=mac, start=a, end=b, day=day,
                )
            except Exception:
                pass
            self.log(f"[backup] 失败 {name} {key}: {msg}")
            return False
        finally:
            with self.lock:
                self.active.pop(idx, None)
                self._inflight_reserve.pop(idx, None)
                self.queued.discard(key)
            # 注意：绝不删除 staged_path！它归 pending_uploads/ 续传缓存托管，崩溃/重开可直接续传
            for p in (ts_path, mp4_path):
                if p and os.path.exists(p):
                    try:
                        os.remove(p)
                    except OSError:
                        pass

    def _bump_stats(self, kind: str, nbytes: int):
        day = _fmt(time.time(), "%Y-%m-%d")
        with self.lock:
            if self.stats.get("day") != day:
                self.stats = {"day": day, "ok": 0, "fail": 0, "bytes": 0}
            self.stats[kind] = int(self.stats.get(kind, 0)) + 1
            self.stats["bytes"] = int(self.stats.get("bytes", 0)) + int(nbytes)

    # ---------------- 上传记录与日报中心（日报聚合 / 24h 时间轴 / 重传 / CSV） ----------------

    def _read_archive_log_records(self) -> list[dict]:
        """有界读取 archive_log.jsonl(.1)，每文件最多读尾部 5MB，防止异常大文件卡死内存。"""
        recs = []
        for path in (self.log_file + ".1", self.log_file):
            try:
                if not os.path.exists(path):
                    continue
                size = os.path.getsize(path)
                with open(path, "rb") as f:
                    if size > LOG_MAX_BYTES:
                        f.seek(size - LOG_MAX_BYTES)
                        try:
                            f.readline()
                        except OSError:
                            pass
                    for raw in f:
                        line = raw.decode("utf-8", "ignore").strip()
                        if not line:
                            continue
                        try:
                            obj = json.loads(line)
                            if isinstance(obj, dict):
                                recs.append(obj)
                        except Exception:
                            continue
                if len(recs) > LOG_READ_MAX_RECORDS:
                    recs = recs[-LOG_READ_MAX_RECORDS:]
            except OSError:
                continue
        if len(recs) > LOG_READ_MAX_RECORDS:
            recs = recs[-LOG_READ_MAX_RECORDS:]
        return recs

    @staticmethod
    def _is_stale_missing_local_up_fail(rec: dict) -> bool:
        """判定本地缓存文件已被删除/丢失的失效 up_fail 僵尸记录（磁盘上仍有有效 MP4 时一律返回 False）。"""
        if not isinstance(rec, dict):
            return False
        status = str(rec.get("status") or "").strip().lower()
        if status != "up_fail":
            return False
        lp = str(rec.get("local_path") or rec.get("failed_path") or "").strip()
        try:
            if lp and os.path.isfile(lp):
                return False
        except Exception:
            pass
        err = str(rec.get("err") or "")
        if "本地文件不存在" in err or "No such file" in err or "找不到指定的文件" in err:
            return True
        return False

    @classmethod
    def _is_expired_archive_fail_record(cls, rec: dict, cutoff: float) -> bool:
        """判定可清理的归档失败记录：1) 超期且无本地文件的拉流失败；2) 本地缓存已删除的失效 up_fail。"""
        try:
            status = str((rec or {}).get("status") or "").strip().lower()
        except Exception:
            return False
        if cls._is_stale_missing_local_up_fail(rec):
            return True
        if status not in ("fail", "pull_fail"):
            return False
        try:
            lp = str((rec or {}).get("local_path") or "").strip()
            if lp and os.path.isfile(lp):
                return False
        except Exception:
            pass
        for key in ("end", "start", "ts"):
            try:
                ts = int((rec or {}).get(key) or 0)
            except (TypeError, ValueError):
                ts = 0
            if ts > 0:
                return float(ts) < float(cutoff)
        return False

    def _cleanup_archive_log_failures(self, cutoff: float) -> int:
        """原子重写 archive_log.jsonl(.1)，仅移除超期且无本地文件的失败记录。"""
        removed = 0
        try:
            cutoff = float(cutoff)
        except (TypeError, ValueError):
            return 0
        with self.log_lock:
            for path in (self.log_file + ".1", self.log_file):
                if not os.path.exists(path):
                    continue
                kept_lines = []
                changed = False
                try:
                    size = os.path.getsize(path)
                    with open(path, "rb") as f:
                        if size > LOG_MAX_BYTES * 2:
                            f.seek(size - LOG_MAX_BYTES * 2)
                            try:
                                f.readline()
                            except OSError:
                                pass
                            changed = True
                        for raw in f:
                            line = raw.decode("utf-8", "ignore").strip()
                            if not line:
                                kept_lines.append(raw)
                                continue
                            try:
                                obj = json.loads(line)
                            except Exception:
                                kept_lines.append(raw)
                                continue
                            if isinstance(obj, dict) and self._is_expired_archive_fail_record(obj, cutoff):
                                removed += 1
                                changed = True
                                continue
                            kept_lines.append(raw)
                except OSError:
                    continue
                if not changed:
                    continue
                tmp = path + ".tmp"
                try:
                    with open(tmp, "wb") as f:
                        for raw in kept_lines:
                            if not raw.endswith(b"\n"):
                                raw = raw + b"\n"
                            f.write(raw)
                        f.flush()
                        try:
                            os.fsync(f.fileno())
                        except OSError:
                            pass
                    os.replace(tmp, path)
                except OSError as exc:
                    try:
                        if os.path.exists(tmp):
                            os.remove(tmp)
                    except OSError:
                        pass
                    self.log(f"[backup] 重写归档日志失败: {type(exc).__name__}")
        return removed

    def clear_expired_fail_records(self) -> dict:
        """一键清理超过云存保留期且无本地缓存的旧拉流失败 + 本地缓存已被删除的失效 up_fail 僵尸记录。"""
        now = time.time()
        retain_days = max(1, int(self.cfg.get("retain_days", 3) or 3))
        cutoff = now - retain_days * 86400
        state_removed = 0
        with self.lock:
            fail = self.state.get("fail") or {}
            for k in list(fail.keys()):
                parts = str(k).split("|")
                if len(parts) != 3:
                    continue
                try:
                    a, b = int(parts[1]), int(parts[2])
                except (TypeError, ValueError):
                    continue
                rec = fail.get(k) or {}
                if not isinstance(rec, dict):
                    rec = {}
                lp = str(rec.get("local_path") or rec.get("failed_path") or "").strip()
                if lp and os.path.isfile(lp):
                    continue
                if self._is_stale_missing_local_up_fail(rec):
                    fail.pop(k, None)
                    state_removed += 1
                    continue
                if str(rec.get("status") or "").strip().lower() == "up_fail":
                    continue
                if (a > 0 and a < cutoff) or (b > 0 and b < cutoff):
                    fail.pop(k, None)
                    state_removed += 1
            if state_removed:
                self._state_dirty = True
        if state_removed:
            self._save_state(force=True)
        log_removed = self._cleanup_archive_log_failures(cutoff)
        total_removed = state_removed + log_removed
        return {
            "ok": True,
            "state_removed": state_removed,
            "log_removed": log_removed,
            "archive_removed": log_removed,
            "removed": total_removed,
            "cleared": total_removed,
            "cutoff": int(cutoff),
        }

    @staticmethod
    def _record_day(rec: dict) -> str:
        d = str((rec or {}).get("day") or "").strip()
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", d):
            return d
        try:
            if rec.get("start"):
                return _fmt(int(rec["start"]), "%Y-%m-%d")
            if rec.get("ts"):
                return _fmt(float(rec["ts"]), "%Y-%m-%d")
        except Exception:
            pass
        return ""

    def list_available_record_dates(self, max_days: int = 30) -> list[str]:
        dates = {time.strftime("%Y-%m-%d")}
        with self.lock:
            done_items = list((self.state.get("done") or {}).items())
        for k, rec in done_items:
            parts = str(k).split("|")
            if len(parts) == 3:
                try:
                    dates.add(_fmt(int(parts[1]), "%Y-%m-%d"))
                except Exception:
                    pass
            if isinstance(rec, dict) and rec.get("day"):
                d = str(rec.get("day"))
                if re.fullmatch(r"\d{4}-\d{2}-\d{2}", d):
                    dates.add(d)
        for rec in self._read_archive_log_records():
            d = self._record_day(rec)
            if d:
                dates.add(d)
        try:
            n = int(max_days)
        except (TypeError, ValueError):
            n = 30
        if n <= 0:
            return []
        return sorted(dates, reverse=True)[:n]

    def _failed_folder_stats(self) -> dict:
        try:
            if hasattr(self.transfer, "get_failed_folder_stats"):
                st = self.transfer.get_failed_folder_stats()
                if isinstance(st, dict):
                    return {
                        "path": st.get("path") or os.path.join(self.data_dir, "failed_uploads"),
                        "file_count": int(st.get("file_count") or 0),
                        "total_bytes": int(st.get("total_bytes") or 0),
                    }
        except Exception:
            pass
        path = getattr(self.transfer, "failed_dir", "") or os.path.join(self.data_dir, "failed_uploads")
        files = 0
        total = 0
        try:
            for fn in os.listdir(path):
                fp = os.path.join(path, fn)
                if os.path.isfile(fp):
                    files += 1
                    try:
                        total += os.path.getsize(fp)
                    except OSError:
                        pass
        except OSError:
            pass
        return {"path": path, "file_count": files, "total_bytes": total}

    def get_daily_upload_report(self, date_str: str) -> dict:
        """聚合指定日期全部上传记录，返回 KPI、按摄像头 24h 覆盖轴与逐片明细。"""
        date = str(date_str or "").strip()
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
            date = time.strftime("%Y-%m-%d")
        try:
            day0, day1 = self._day_range(date)
        except Exception:
            date = time.strftime("%Y-%m-%d")
            day0, day1 = self._day_range(date)

        def _parse_identity(local_path: str = "", cloud_name: str = "", name: str = ""):
            for cand in (os.path.basename(str(local_path or "")), str(cloud_name or "")):
                if not cand:
                    continue
                m = self.transfer._ORPHAN_RE.match(cand) if hasattr(self.transfer, "_ORPHAN_RE") else None
                if m:
                    try:
                        return (
                            str(m.group("mac") or ""),
                            int(m.group("a") or 0),
                            int(m.group("b") or 0),
                            str(m.group("dev") or name or ""),
                        )
                    except Exception:
                        pass
            return ("", 0, 0, str(name or ""))

        def _has_issue(rec: dict) -> bool:
            return str(rec.get("status") or "") in ("pull_fail", "up_fail", "fail")

        def _norm_status(st: str) -> str:
            s = str(st or "").strip()
            if s in ("ok", "recovered", "pending", "pull_fail", "up_fail"):
                return s
            if s == "fail":
                return "pull_fail"
            return "ok" if s in ("done", "success") else (s or "ok")

        # 1) 读取 archive_log.jsonl + .1，按切片 key 聚合历史记录
        logs = [r for r in self._read_archive_log_records() if self._record_day(r) == date]
        by_slice: dict[tuple, list[dict]] = {}
        for r in logs:
            mac, start, end = str(r.get("mac") or ""), int(r.get("start") or 0), int(r.get("end") or 0)
            if not start and r.get("ts"):
                start = int(r["ts"])
            if not end:
                end = start
            if start and not (day0 <= start < day1):
                continue
            key = (mac, start, end)
            by_slice.setdefault(key, []).append(r)

        # 2) 融合 archive_state["done"]
        with self.lock:
            done_items = list((self.state.get("done") or {}).items())
        for k, rec in done_items:
            parts = str(k).split("|")
            if len(parts) != 3:
                continue
            try:
                mac, start, end = parts[0], int(parts[1]), int(parts[2])
            except (TypeError, ValueError):
                continue
            if not (day0 <= start < day1):
                continue
            key = (mac, start, end)
            if key not in by_slice:
                by_slice[key] = [{
                    "ts": int((rec or {}).get("ts") or end),
                    "time": _fmt(int((rec or {}).get("ts") or end)),
                    "day": date,
                    "mac": mac,
                    "name": (rec or {}).get("name") or self.device_name(mac),
                    "start": start,
                    "end": end,
                    "slice": f"{_fmt(start, '%H:%M')} → {_fmt(end, '%H:%M')}",
                    "bytes": int((rec or {}).get("bytes") or 0),
                    "elapsed": 0.0,
                    "status": "recovered" if (rec or {}).get("recovered") else "ok",
                    "source": (rec or {}).get("source") or "continuous",
                    "local_path": (rec or {}).get("local_path") or "",
                    "remote": (rec or {}).get("remote") or "",
                    "err": "",
                    "dingtalk_notified": False,
                }]
            else:
                by_slice[key].append({
                    "ts": int((rec or {}).get("ts") or end),
                    "day": date,
                    "mac": mac,
                    "name": (rec or {}).get("name") or self.device_name(mac),
                    "start": start,
                    "end": end,
                    "slice": f"{_fmt(start, '%H:%M')} → {_fmt(end, '%H:%M')}",
                    "bytes": int((rec or {}).get("bytes") or 0),
                    "elapsed": 0.0,
                    "status": "recovered" if (rec or {}).get("recovered") else "ok",
                    "source": (rec or {}).get("source") or "continuous",
                    "local_path": "",
                    "remote": (rec or {}).get("remote") or "",
                    "err": "",
                    "dingtalk_notified": False,
                })

        # 3) 解析每个切片的最终状态（历史失败被最终成功覆盖 -> recovered）
        final: dict[tuple, dict] = {}
        for key, recs in by_slice.items():
            recs = sorted(recs, key=lambda r: (float(r.get("ts") or 0), int(r.get("start") or 0)))
            succ = [r for r in recs if _norm_status(r.get("status")) in ("ok", "recovered")]
            fails = [r for r in recs if _has_issue(r)]
            if succ:
                base = dict(succ[-1])
                succ_last_ts = float(base.get("ts") or 0)
                prior_fail = [r for r in fails if float(r.get("ts") or 0) <= succ_last_ts]
                had_recovered = any(_norm_status(r.get("status")) == "recovered" for r in succ)
                if _norm_status(base.get("status")) == "recovered" or prior_fail or had_recovered:
                    base["status"] = "recovered"
                else:
                    base["status"] = "ok"
                if prior_fail:
                    base["dingtalk_notified"] = bool(
                        base.get("dingtalk_notified") or any(r.get("dingtalk_notified") for r in prior_fail)
                    )
                base["err"] = ""
                final[key] = base
            elif fails:
                base = dict(fails[-1])
                st = _norm_status(base.get("status"))
                base["status"] = "up_fail" if st == "up_fail" or (st == "pull_fail" and base.get("local_path")) else ("pull_fail" if st != "up_fail" else "up_fail")
                if st in ("pull_fail", "up_fail"):
                    base["status"] = st
                final[key] = base

        # 3.5) 基于最终 ok/recovered 记录按摄像头构建合并后的已落云区间（相邻间距 <=2s）
        done_raw: dict[str, list[tuple[int, int]]] = {}
        for (kmac, kstart, kend), rec in final.items():
            st3 = _norm_status(rec.get("status"))
            if st3 not in ("ok", "recovered"):
                continue
            mk = kmac or str(rec.get("mac") or "")
            try:
                ks, ke = int(kstart or rec.get("start") or 0), int(kend or rec.get("end") or 0)
            except (TypeError, ValueError):
                continue
            if ke > ks:
                done_raw.setdefault(mk, []).append((ks, ke))
        done_intervals: dict[str, list[tuple[int, int]]] = {}
        for mk, raw in done_raw.items():
            raw.sort()
            merged: list[tuple[int, int]] = []
            for a, b in raw:
                if merged and a <= merged[-1][1] + 2:
                    if b > merged[-1][1]:
                        merged[-1] = (merged[-1][0], b)
                else:
                    merged.append((a, b))
            done_intervals[mk] = merged

        # 区间覆盖自动消错：已被云盘完整覆盖的旧失败（含旧版非整点切片）直接移除
        for key, rec in list(final.items()):
            st3 = _norm_status(rec.get("status"))
            if st3 not in ("pull_fail", "up_fail"):
                continue
            kmac, kstart, kend = key
            mk = kmac or str(rec.get("mac") or "")
            try:
                ks = int(kstart or rec.get("start") or 0)
                ke = int(kend or rec.get("end") or 0)
            except (TypeError, ValueError):
                continue
            if self._is_covered_by_intervals(ks, ke, done_intervals.get(mk, []), tol_sec=2):
                final.pop(key, None)

        # 4) 融合 transfer.board / 当前 queued/active 与 failed_uploads 待传失败任务
        journal_by_key = {}
        try:
            for t in self.transfer.journal.pending_tasks():
                journal_by_key[t.get("key")] = t
        except Exception:
            pass
        try:
            board_rows = self.transfer.board.snapshot(scope="backup")
        except Exception:
            board_rows = []
        for row in board_rows:
            st_board = str(row.get("state") or "")
            if st_board in ("done", "cancelled"):
                continue
            jkey = row.get("journal_key") or ""
            jt = journal_by_key.get(jkey) or {}
            bm = jt.get("backup_meta") or {}
            local_path = str(row.get("local_path") or jt.get("local_path") or "")
            mac = str(bm.get("mac") or "")
            start = int(bm.get("start") or 0)
            end = int(bm.get("end") or 0)
            name = str(bm.get("name") or "")
            if not mac or not start:
                pmac, pstart, pend, pdev = _parse_identity(local_path, row.get("name") or "", name)
                mac, start, end = mac or pmac, start or pstart, end or pend
                name = name or pdev
            if not name:
                cp_parts = [p for p in str(row.get("cloud_path") or "").strip("/").split("/") if p]
                if len(cp_parts) >= 3:
                    name = cp_parts[-3]
            if not name and mac:
                name = self.device_name(mac)
            if not name:
                name = str(row.get("name") or "")
            if not start:
                created = int(row.get("created") or 0)
                if created:
                    start = end = created
            if not start or not (day0 <= start < day1):
                continue
            if not name:
                name = self.device_name(mac)
            key = (mac, start, end)
            existing = final.get(key)
            if existing and str(existing.get("status") or "") in ("ok", "recovered"):
                continue
            new_status = "pending" if st_board in ("queued", "active", "paused") else ("up_fail" if st_board == "failed" else "")
            if not new_status:
                continue
            if new_status == "pending":
                # ① 已被 done 区间完整覆盖的 pending 切片直接跳过，绝不重复计入待传
                if self._is_covered_by_intervals(start, end, done_intervals.get(mac, []), tol_sec=2):
                    continue
                # ② 同摄像头已有重叠度 >=80% 的另一个 pending：保留较新的那条，防止 25+38>48 重复叠加
                new_ts_cmp = int(row.get("updated") or row.get("created") or time.time())
                skip_pending = False
                for ek, er in list(final.items()):
                    if ek == key:
                        continue
                    if _norm_status(er.get("status")) != "pending":
                        continue
                    if str(er.get("mac") or ek[0] or "") != mac:
                        continue
                    try:
                        es, ee = int(er.get("start") or ek[1] or 0), int(er.get("end") or ek[2] or 0)
                    except (TypeError, ValueError):
                        continue
                    if ee <= es or end <= start:
                        continue
                    overlap = max(0, min(end, ee) - max(start, es))
                    min_dur = min(end - start, ee - es)
                    if min_dur <= 0 or (overlap / float(min_dur)) < 0.8:
                        continue
                    ets = int(er.get("ts") or 0)
                    if new_ts_cmp >= ets:
                        final.pop(ek, None)
                    else:
                        skip_pending = True
                        break
                if skip_pending:
                    continue
            # 失败优先于待传；已有失败记录（日志 err 更完整）时保留并补充本地路径
            if existing and _has_issue(existing):
                if new_status == "pending":
                    continue
                if not existing.get("local_path") and local_path:
                    existing["local_path"] = local_path
                continue
            rec = {
                "ts": int(row.get("updated") or row.get("created") or time.time()),
                "time": _fmt(row.get("updated") or row.get("created") or time.time()),
                "day": date,
                "mac": mac,
                "name": name,
                "start": start,
                "end": end,
                "slice": f"{_fmt(start, '%H:%M')} → {_fmt(end, '%H:%M')}",
                "bytes": int(row.get("total") or 0),
                "elapsed": 0.0,
                "status": new_status,
                "source": bm.get("source") or ("recovered" if bm.get("recovered") else "continuous"),
                "local_path": local_path,
                "remote": row.get("cloud_path") or "",
                "err": str(row.get("error") or row.get("note") or "") if new_status != "pending" else "",
                "dingtalk_notified": bool((existing or {}).get("dingtalk_notified", False)),
            }
            if existing and new_status == "pending" and existing.get("local_path"):
                rec["local_path"] = existing.get("local_path")
            final[key] = rec

        # failed_uploads 目录中的独立失败文件（盘面兜底）
        failed_stats = self._failed_folder_stats()
        failed_dir = failed_stats.get("path") or ""
        try:
            failed_files = [fn for fn in os.listdir(failed_dir) if os.path.isfile(os.path.join(failed_dir, fn))] if failed_dir else []
        except OSError:
            failed_files = []
        for fn in failed_files:
            fp = os.path.join(failed_dir, fn)
            try:
                mtime = os.path.getmtime(fp)
                fsize = os.path.getsize(fp)
            except OSError:
                continue
            m = self.transfer._ORPHAN_RE.match(fn) if hasattr(self.transfer, "_ORPHAN_RE") else None
            if m:
                try:
                    mac = str(m.group("mac") or "")
                    start = int(m.group("a") or 0)
                    end = int(m.group("b") or 0)
                    dev = str(m.group("dev") or "")
                except Exception:
                    continue
            else:
                mac, start, end, dev = "", 0, 0, ""
            if start and not (day0 <= start < day1):
                continue
            if not start:
                if not (day0 <= mtime < day1):
                    continue
                start = end = int(mtime)
            key = (mac, start, end)
            existing = final.get(key)
            if existing and str(existing.get("status") or "") in ("ok", "recovered", "pending"):
                continue
            if existing and _has_issue(existing):
                if not existing.get("local_path"):
                    existing["local_path"] = fp
                continue
            final[key] = {
                "ts": int(mtime),
                "time": _fmt(mtime),
                "day": date,
                "mac": mac,
                "name": dev or self.device_name(mac),
                "start": start,
                "end": end,
                "slice": f"{_fmt(start, '%H:%M')} → {_fmt(end, '%H:%M')}",
                "bytes": 0,
                "elapsed": 0.0,
                "status": "up_fail",
                "source": "continuous",
                "local_path": fp,
                "remote": "",
                "err": "上传失败待补（位于 failed_uploads）",
                "dingtalk_notified": False,
            }

        # 4.5) 超 retain_days 且无本地缓存的旧拉流失败 + 本地缓存已被删除的僵尸 up_fail 统一归类为 expired（本地仍有 MP4 的 up_fail 永不过期）
        expire_cutoff = time.time() - max(1, int(self.cfg.get("retain_days", 3) or 3)) * 86400
        for key, rec in final.items():
            st_cur = _norm_status(rec.get("status"))
            if st_cur == "up_fail" and self._is_stale_missing_local_up_fail(rec):
                rec["status"] = "expired"
                rec["retry_hint"] = "本地缓存已删除，由后续扫描按整片自动补齐"
                continue
            if st_cur != "pull_fail":
                continue
            lp = str(rec.get("local_path") or "").strip()
            if lp and os.path.isfile(lp):
                continue
            try:
                st_ts = int(rec.get("start") or key[1] or 0)
                en_ts = int(rec.get("end") or key[2] or 0)
            except (TypeError, ValueError):
                st_ts = en_ts = 0
            if (st_ts > 0 and st_ts < expire_cutoff) or (en_ts > 0 and en_ts < expire_cutoff):
                rec["status"] = "expired"
                rec["retry_hint"] = "已超过爱家云存保留期，云端录像已过期删除"

        # 5) 规范化逐条记录
        records = []
        for (mac, start, end), rec in final.items():
            status = _norm_status(rec.get("status"))
            if status not in ("ok", "recovered", "pending", "pull_fail", "up_fail", "expired"):
                status = "ok"
            bytes_v = int(rec.get("bytes") or 0)
            ts_v = int(rec.get("ts") or end or start or time.time())
            name = str(rec.get("name") or self.device_name(mac))
            slice_label = rec.get("slice") or (
                f"{_fmt(start, '%H:%M')} → {_fmt(end, '%H:%M')}" if start else "-"
            )
            retry_hint = str(rec.get("retry_hint") or "").strip()
            if not retry_hint:
                if status == "expired":
                    retry_hint = "已超过爱家云存保留期，云端录像已过期删除"
                elif status in ("pull_fail", "up_fail"):
                    retry_hint = "点击「重传」可重新入队拉流/续传"
                elif status == "pending":
                    retry_hint = "等待后台上传或续传"
            records.append({
                "ts": ts_v,
                "time_str": _fmt(ts_v),
                "mac": mac,
                "name": name,
                "start": int(start or 0),
                "end": int(end or 0),
                "slice": slice_label,
                "source": str(rec.get("source") or "continuous"),
                "bytes": bytes_v,
                "elapsed": round(float(rec.get("elapsed") or 0.0), 2),
                "status": status,
                "cloud_path": str(rec.get("remote") or rec.get("cloud_path") or ""),
                "local_path": str(rec.get("local_path") or ""),
                "err": sanitize_log_text(str(rec.get("err") or ""))[:400],
                "retry_hint": retry_hint,
                "dingtalk_notified": bool(rec.get("dingtalk_notified")),
            })
        records.sort(key=lambda r: (int(r.get("end") or 0), int(r.get("start") or 0), int(r.get("ts") or 0)), reverse=True)

        # 6) 每摄像头 48 格（30 分钟/格）覆盖轴与 KPI
        now_ts = time.time()
        today = time.strftime("%Y-%m-%d", time.localtime(now_ts))
        if date == today:
            elapsed = max(0.0, now_ts - day0)
            expected_slots = 0 if elapsed <= 0 else min(48, int((elapsed + 1799.999) // 1800))
        elif date > today:
            expected_slots = 0
        else:
            expected_slots = 48

        cam_map: dict[str, dict] = {}

        def _cam(mac: str, name: str) -> dict:
            key = mac or f"unknown_{name}"
            c = cam_map.get(key)
            if c is None:
                c = {
                    "mac": mac,
                    "name": name,
                    "expected": expected_slots,
                    "ok": 0,
                    "recovered": 0,
                    "pending": 0,
                    "fail": 0,
                    "expired": 0,
                    "bytes": 0,
                    "timeline_48": ["empty"] * 48,
                }
                cam_map[key] = c
            if name and (not c["name"] or c["name"] == (mac or "")[-8:]):
                c["name"] = name
            return c

        kpi = {
            "expected": 0, "ok": 0, "recovered": 0, "pending": 0,
            "pull_fail": 0, "up_fail": 0, "total_fail": 0,
            "failed": 0, "expired": 0,
            "total_bytes": 0, "cameras_count": 0,
        }
        rank = {"empty": 0, "expired": 1, "ok": 2, "recovered": 3, "pending": 4, "fail": 5}
        for r in records:
            c = _cam(str(r.get("mac") or ""), str(r.get("name") or ""))
            st = r["status"]
            if st == "ok":
                c["ok"] += 1
                kpi["ok"] += 1
            elif st == "recovered":
                c["recovered"] += 1
                kpi["recovered"] += 1
            elif st == "pending":
                c["pending"] += 1
                kpi["pending"] += 1
            elif st == "expired":
                c["expired"] += 1
                kpi["expired"] += 1
            else:
                c["fail"] += 1
                if st == "pull_fail":
                    kpi["pull_fail"] += 1
                else:
                    kpi["up_fail"] += 1
            c["bytes"] += r["bytes"]
            kpi["total_bytes"] += r["bytes"]
            slot = None
            if r.get("start"):
                slot = int((int(r["start"]) - day0) // 1800)
            if slot is not None and 0 <= slot < 48:
                tst = "fail" if st in ("pull_fail", "up_fail") else st
                if rank.get(tst, 0) > rank.get(c["timeline_48"][slot], 0):
                    c["timeline_48"][slot] = tst

        per_camera = []
        for c in cam_map.values():
            exp = int(c["expected"])
            done_ok = int(c["ok"]) + int(c["recovered"])
            c["rate_pct"] = round(min(100.0, (done_ok * 100.0 / exp) if exp else 0.0), 1)
            per_camera.append(c)
            kpi["expected"] += exp
        per_camera.sort(
            key=lambda c: (
                0 if (c["fail"] > 0 or c["pending"] > 0 or (c["ok"] + c["recovered"]) < c["expected"]) else 1,
                -int(c["fail"]),
                -int(c["pending"]),
                str(c["name"] or ""),
            )
        )
        kpi["cameras_count"] = len(per_camera)
        kpi["total_fail"] = kpi["pull_fail"] + kpi["up_fail"]
        kpi["failed"] = kpi["total_fail"]  # 仅真正可补救的 pull_fail/up_fail，不含 expired
        return {
            "date": date,
            "available_dates": self.list_available_record_dates(),
            "kpi": kpi,
            "per_camera": per_camera,
            "records": records,
            "failed_folder": failed_stats,
        }

    def retry_failed_for_day(self, date_str: str, mac: str = "") -> int:
        """一键重传：立即重传 failed_uploads 以及清除当日拉流失败冷却重新入队。"""
        date = str(date_str or "").strip()
        try:
            day0, day1 = self._day_range(date)
        except Exception:
            return 0
        target_mac = str(mac or "").strip()
        total = 0
        try:
            if hasattr(self.transfer, "retry_all_failed_backups"):
                total += int(self.transfer.retry_all_failed_backups(mac=target_mac) or 0)
        except Exception:
            pass
        jobs = []
        with self.lock:
            fail = self.state.get("fail") or {}
            for k in list(fail.keys()):
                parts = str(k).split("|")
                if len(parts) != 3:
                    continue
                try:
                    a, b = int(parts[1]), int(parts[2])
                except (TypeError, ValueError):
                    continue
                if not (day0 <= a < day1):
                    continue
                if target_mac and parts[0] != target_mac:
                    continue
                if self._is_beyond_retain(a, margin_sec=60):
                    continue
                rec = fail.pop(k, None) or {}
                if isinstance(rec, dict) and self._is_stale_missing_local_up_fail(rec):
                    # 本地缓存已被用户手动删除的失效 up_fail：清理记录、不再按旧小片边界重新拉流（交由扫描补漏按整片补齐）
                    self._state_dirty = True
                    continue
                if isinstance(rec, dict):
                    rec.pop("fail_until", None)
                jobs.append((parts[0], a, b, rec.get("name") or ""))
                self._state_dirty = True
        if jobs:
            self._save_state()
            for jmac, a, b, nm in jobs:
                if self.enqueue(jmac, a, b, force=True, name=nm or self.device_name(jmac)):
                    total += 1
            try:
                self._ensure_workers()
            except Exception:
                pass
        return total

    def retry_single_slice(self, mac: str, start: int, end: int) -> bool:
        """重传指定切片：若在 transfer 失败队列则 resume_task，否则清冷却立即重新入队拉流。"""
        mac = str(mac or "").strip()
        try:
            a, b = int(start), int(end)
        except (TypeError, ValueError):
            return False
        key = self._key(mac, a, b)
        # 1) 查找直传失败/退避任务
        try:
            journal_by_key = {t.get("key"): t for t in self.transfer.journal.pending_tasks()}
            for row in self.transfer.board.snapshot(scope="backup"):
                if row.get("state") not in ("failed", "paused"):
                    continue
                jt = journal_by_key.get(row.get("journal_key") or "") or {}
                bm = jt.get("backup_meta") or {}
                if str(bm.get("mac") or "") == mac and int(bm.get("start") or 0) == a and int(bm.get("end") or 0) == b:
                    if self.transfer.resume_task(row["id"]):
                        return True
        except Exception:
            pass
        # 2) 拉流失败：先校验是否已超云存保留期（超期录像云端已删，绝不白拉流）
        if self._is_beyond_retain(a, margin_sec=60):
            return False
        with self.lock:
            removed = self.state.get("fail", {}).pop(key, None)
            if removed is not None:
                self._state_dirty = True
        if removed is not None:
            try:
                self._save_state()
            except Exception:
                pass
        ok = self.enqueue(mac, a, b, force=True, name=self.device_name(mac) if mac else "")
        if ok:
            try:
                self._ensure_workers()
            except Exception:
                pass
        return bool(ok)

    def export_daily_csv(self, records: list[dict], csv_path: str) -> int:
        """导出 CSV（UTF-8-BOM），返回写入的数据行数。"""
        headers = ["记录时间", "摄像头", "录像时段", "归档来源", "状态", "大小", "耗时", "云盘路径", "本地路径", "失败原因"]
        n = 0
        os.makedirs(os.path.dirname(os.path.abspath(csv_path)) or ".", exist_ok=True)
        with open(csv_path, "w", encoding="utf-8-sig", newline="") as f:
            w = csv.writer(f)
            w.writerow(headers)
            for r in records or []:
                if not isinstance(r, dict):
                    continue
                w.writerow([
                    r.get("time_str") or r.get("time") or "",
                    r.get("name") or r.get("mac") or "",
                    r.get("slice") or "",
                    r.get("source") or "",
                    r.get("status") or "",
                    int(r.get("bytes") or 0),
                    r.get("elapsed") or 0,
                    r.get("cloud_path") or "",
                    r.get("local_path") or "",
                    r.get("err") or "",
                ])
                n += 1
        return n

    # ---------------- 云端直查校验 & 云端过期清理 ----------------

    @staticmethod
    def _parse_cloud_mp4_span(date_str: str, filename: str) -> Optional[tuple[int, int]]:
        """解析云端 MP4 文件名时段：HHMM-HHMM.mp4 或 HHMMSS-HHMMSS.mp4（支持跨午夜 2330-0000）。"""
        name = os.path.basename(str(filename or "").strip())
        try:
            day0, _day1 = CameraBackupManager._day_range(str(date_str or "").strip())
        except Exception:
            return None
        m6 = re.fullmatch(r"(\d{2})(\d{2})(\d{2})-(\d{2})(\d{2})(\d{2})\.mp4", name, re.I)
        m4 = None if m6 else re.fullmatch(r"(\d{2})(\d{2})-(\d{2})(\d{2})\.mp4", name, re.I)
        if not m6 and not m4:
            return None
        try:
            if m6:
                sh, sm, ss, eh, em, es = (int(x) for x in m6.groups())
            else:
                sh, sm, ss, eh, em, es = int(m4.group(1)), int(m4.group(2)), 0, int(m4.group(3)), int(m4.group(4)), 0
        except (TypeError, ValueError):
            return None
        if not (0 <= sh <= 23 and 0 <= sm <= 59 and 0 <= ss <= 59):
            return None
        if not (0 <= eh <= 23 and 0 <= em <= 59 and 0 <= es <= 59):
            return None
        a_rel = sh * 3600 + sm * 60 + ss
        b_rel = eh * 3600 + em * 60 + es
        if b_rel <= a_rel:
            if b_rel == 0 or (a_rel >= 12 * 3600 and b_rel <= 12 * 3600):
                b_rel += 86400
            else:
                return None
        if b_rel <= a_rel:
            return None
        return day0 + a_rel, day0 + b_rel

    def verify_cloud(
        self,
        force: bool = True,
        reconcile_recent_days: Optional[int] = None,
        on_progress: Optional[Callable[[dict], None]] = None,
    ) -> dict:
        """云端双向对账：复查 done 文件真实存在性 + 反向认领云盘完整 MP4 入账并自动消除覆盖失败。"""
        target = self.resolve_target()
        if not target:
            return {
                "ok": 0, "missing": 0, "reconciled": 0, "cleared_fails": 0,
                "ts": 0, "note": "未登录移动云盘",
            }
        self._emit_progress(on_progress, {
            "stage": "init", "current": 0, "total": 0,
            "label": "正在汇总近期云盘目录列表…",
        })
        client = target["client"]
        resolver = self.transfer.get_resolver(client)
        now = int(time.time())
        keep_d = int(self.cfg.get("cloud_keep_days", 30) or 30)

        with self.lock:
            items = list((self.state.get("done") or {}).items())
            fail_items = list((self.state.get("fail") or {}).items())

        # 近期日期集合（含今天及前 N-1 天）：默认 max(retain_days+1, 4) 天
        if reconcile_recent_days is None:
            try:
                recent_n = max(int(self.cfg.get("retain_days", 3) or 3) + 1, 4)
            except (TypeError, ValueError):
                recent_n = 4
        else:
            try:
                recent_n = max(1, int(reconcile_recent_days))
            except (TypeError, ValueError):
                recent_n = 4
        recent_n = max(1, min(60, recent_n))
        recent_dates = [
            time.strftime("%Y-%m-%d", time.localtime(now - i * 86400))
            for i in range(recent_n)
        ]
        recent_set = set(recent_dates)

        # 安全设备名 -> mac / mac -> 展示名
        safe_to_mac: dict[str, str] = {}
        mac_to_name: dict[str, str] = {}
        try:
            devs = self.yk.get_devices(force=False) or []
        except Exception:
            devs = []
        try:
            self._refresh_name_disambig(devs)
        except Exception:
            pass
        for d in devs:
            if not isinstance(d, dict):
                continue
            mac = str(d.get("mac_id") or "").strip()
            if not mac:
                continue
            try:
                nm = self.device_name(mac, d)
            except Exception:
                nm = str(d.get("mac_name") or mac[-8:])
            if nm:
                safe_to_mac.setdefault(_safe_name(nm, "device"), mac)
                mac_to_name.setdefault(mac, nm)
            raw_nm = str(d.get("mac_name") or "").strip()
            if raw_nm:
                safe_to_mac.setdefault(_safe_name(raw_nm, "device"), mac)
        for k, rec in items + fail_items:
            parts = str(k).split("|")
            if len(parts) != 3:
                continue
            mac = parts[0]
            nm = str((rec or {}).get("name") or "").strip() if isinstance(rec, dict) else ""
            if not mac:
                continue
            if nm:
                safe_to_mac.setdefault(_safe_name(nm, "device"), mac)
                mac_to_name.setdefault(mac, nm)

        # 原有存在性复查：按目录分组（仅近期/保留期内 done）
        dir_groups: dict[str, list[tuple[str, dict, str]]] = {}
        for k, rec in items:
            if not isinstance(rec, dict):
                continue
            remote = _norm_cloud_path(rec.get("remote") or "")
            if remote == "/" or "/" not in remote:
                continue
            if int(rec.get("ts") or 0) < now - keep_d * 86400 - 86400:
                continue
            parent_dir, fname = remote.rsplit("/", 1)
            parent_dir = parent_dir or "/"
            dir_groups.setdefault(parent_dir, []).append((k, rec, fname))

        # 反向认领目录：done 涉及目录 + 每台已知摄像头 × 近期日期目录
        root = _norm_cloud_path(target.get("cloud_root") or "")
        reconcile_meta: dict[str, tuple[str, str]] = {}
        for k, rec in items:
            if not isinstance(rec, dict):
                continue
            remote = _norm_cloud_path(rec.get("remote") or "")
            if remote == "/" or "/" not in remote:
                continue
            parent_dir, _fname = remote.rsplit("/", 1)
            parent_dir = parent_dir or "/"
            date_guess = os.path.basename(parent_dir)
            if date_guess not in recent_set:
                continue
            parts = str(k).split("|")
            mac = parts[0] if len(parts) == 3 else ""
            if not mac:
                continue
            nm = str(rec.get("name") or "").strip()
            if nm:
                mac_to_name.setdefault(mac, nm)
                safe_to_mac.setdefault(_safe_name(nm, "device"), mac)
            reconcile_meta[parent_dir] = (mac, date_guess)
        for safe_dev, mac in safe_to_mac.items():
            for date_s in recent_dates:
                pdir = f"{root}/{safe_dev}/{date_s}" if root and root != "/" else f"/{safe_dev}/{date_s}"
                pdir = _norm_cloud_path(pdir)
                reconcile_meta.setdefault(pdir, (mac, date_s))

        all_dirs = list(dict.fromkeys(list(dir_groups.keys()) + list(reconcile_meta.keys())))
        listings: dict[str, list] = {}
        dir_failed: set[str] = set()
        folder_exists: dict[str, bool] = {}
        tot_dirs = len(all_dirs)
        for d_idx, parent_dir in enumerate(all_dirs, 1):
            self._emit_progress(on_progress, {
                "stage": "dir", "current": d_idx - 1, "total": max(1, tot_dirs),
                "label": f"正在复查云盘目录 [{d_idx}/{tot_dirs}] {parent_dir}",
            })
            try:
                folder_id = resolver.resolve_folder(parent_dir, create=False)
                if not folder_id:
                    listings[parent_dir] = []
                    folder_exists[parent_dir] = False
                    self._emit_progress(on_progress, {
                        "stage": "dir_done", "current": d_idx, "total": max(1, tot_dirs),
                        "detail": f"· [{d_idx}/{tot_dirs}] {parent_dir}：云盘尚无该目录",
                    })
                    continue
                folder_exists[parent_dir] = True
                its = resolver.list_dir(folder_id, force=force) or []
                listings[parent_dir] = [it for it in its if isinstance(it, dict)]
                mp4_cnt = sum(
                    1 for it in listings[parent_dir]
                    if it.get("type") != "folder" and str(it.get("name") or "").lower().endswith(".mp4")
                )
                self._emit_progress(on_progress, {
                    "stage": "dir_done", "current": d_idx, "total": max(1, tot_dirs),
                    "detail": f"✓ [{d_idx}/{tot_dirs}] {parent_dir}：扫描到 {mp4_cnt} 个 MP4",
                })
            except Exception as exc:
                dir_failed.add(parent_dir)
                self.log(f"[backup] 云端复查目录失败 {parent_dir}: {type(exc).__name__}")
                self._emit_progress(on_progress, {
                    "stage": "dir_done", "current": d_idx, "total": max(1, tot_dirs),
                    "detail": f"✗ [{d_idx}/{tot_dirs}] {parent_dir}：读取失败（{type(exc).__name__}）",
                })
                continue

        ok_n = missing_n = 0
        changed = False
        # 1) 复查 done 存在性
        for parent_dir, recs in dir_groups.items():
            if parent_dir in dir_failed:
                continue
            cloud_items = listings.get(parent_dir) if parent_dir in listings else None
            if cloud_items is None:
                continue
            cloud_names = set()
            for it in cloud_items:
                if it.get("type") != "folder":
                    cloud_names.add(str(it.get("name") or ""))
            for _k, rec, fname in recs:
                cur = "ok" if fname in cloud_names else "missing"
                if cur == "ok":
                    ok_n += 1
                else:
                    missing_n += 1
                if rec.get("cloud") != cur:
                    with self.lock:
                        rec["cloud"] = cur
                        rec["cloud_ts"] = now
                        self._state_dirty = True
                    changed = True

        # 2) 云盘完整文件反向认领（>=32KB .mp4）
        reconciled = 0
        with self.lock:
            local_intervals = self._done_intervals_by_mac_locked()
        for parent_dir, (mac, date_s) in reconcile_meta.items():
            if not mac or parent_dir in dir_failed or not folder_exists.get(parent_dir):
                continue
            for it in listings.get(parent_dir) or []:
                if it.get("type") == "folder" or bool(it.get("isDir")) or bool(it.get("is_dir")):
                    continue
                fname = str(it.get("name") or "")
                if not fname.lower().endswith(".mp4"):
                    continue
                try:
                    fsize = int(it.get("size") or 0)
                except (TypeError, ValueError):
                    fsize = 0
                if fsize < 32 * 1024:
                    continue
                span = self._parse_cloud_mp4_span(date_s, fname)
                if not span:
                    continue
                a, b = int(span[0]), int(span[1])
                if b <= a:
                    continue
                if self._is_covered_by_intervals(a, b, local_intervals.get(mac, []), tol_sec=2):
                    continue
                dkey = f"{mac}|{a}|{b}"
                with self.lock:
                    if dkey in (self.state.get("done") or {}):
                        continue
                    if self._is_covered_by_intervals(a, b, local_intervals.get(mac, []), tol_sec=2):
                        continue
                    nm = mac_to_name.get(mac) or self.device_name(mac)
                    remote_path = _norm_cloud_path(parent_dir.rstrip("/") + "/" + fname)
                    self.state["done"][dkey] = {
                        "ts": now,
                        "bytes": fsize,
                        "remote": remote_path,
                        "file_id": str(it.get("fileId") or it.get("file_id") or it.get("id") or ""),
                        "account": target.get("account") or "",
                        "name": nm,
                        "dur": int(b - a),
                        "partial": False,
                        "cloud": "ok",
                        "cloud_ts": now,
                        "day": date_s,
                        "source": "cloud_sync",
                    }
                    self._state_dirty = True
                local_intervals.setdefault(mac, []).append((a, b))
                local_intervals[mac].sort()
                merged_local = []
                for x, y in local_intervals[mac]:
                    if merged_local and x <= merged_local[-1][1] + 2:
                        if y > merged_local[-1][1]:
                            merged_local[-1] = (merged_local[-1][0], y)
                    else:
                        merged_local.append((x, y))
                local_intervals[mac] = merged_local
                reconciled += 1
                changed = True

        # 3) 统一清除被 done 区间覆盖的失败记录
        with self.lock:
            cleared_fails = int(self._clear_covered_fails_locked())
        if cleared_fails:
            changed = True

        if changed:
            self._save_state(force=True)
        self._last_cloud_verify_ts = time.time()
        with self.lock:
            self.cloud = {
                "ok": ok_n,
                "missing": missing_n,
                "reconciled": reconciled,
                "cleared_fails": cleared_fails,
                "ts": now,
            }
        self.log(
            f"[backup] 云端复查完成: 存在 {ok_n} 片, 缺失 {missing_n} 片, "
            f"云盘补录 {reconciled} 片, 自动消除失败 {cleared_fails} 条"
        )
        res_cloud = dict(self.cloud)
        self._emit_progress(on_progress, {
            "stage": "done", "current": max(1, tot_dirs), "total": max(1, tot_dirs),
            "label": f"云端复查完成：存在 {ok_n} 片 · 缺失 {missing_n} 片 · 补录 {reconciled} 片 · 消错 {cleared_fails} 条",
            "queued": reconciled, "skipped": ok_n, "segments": missing_n,
            "result": res_cloud,
        })
        return res_cloud

    def cleanup_short_fragments_and_repull(
        self, max_minutes: int = 10, dry_run: bool = False, safety_margin_hours: float = 2.0
    ) -> dict:
        """安全清理云盘中仍在爱家云存有效期内的短碎片小片（如 <10 分钟的 3 分钟碎片）并按 30 分钟整点重拉。

        安全底线：
        - 仅处理距离云存过期仍剩 >= safety_margin_hours（默认 2 小时）的碎片，临期/已过期碎片绝不动；
        - 云端文件只移入移动云盘回收站（client.trash），绝不永久删除；
        - 从本地 done 账本移除后自动触发 scan_once(force=True) 重新拉取完整 30 分钟切片。
        """
        max_sec = max(60, int(max_minutes or 10) * 60)
        ret_sec = max(1, int(self.cfg.get("retain_days", 3) or 3)) * 86400
        now = time.time()
        safe_cutoff = now - ret_sec + max(1800, int(float(safety_margin_hours or 2.0) * 3600))

        cands: list[tuple[str, str, int, int, dict]] = []
        with self.lock:
            done_items = list((self.state.get("done") or {}).items())
        for k, rec in done_items:
            if not isinstance(rec, dict):
                continue
            parts = str(k).split("|")
            if len(parts) != 3:
                continue
            try:
                mac, a, b = parts[0], int(parts[1]), int(parts[2])
            except (TypeError, ValueError):
                continue
            dur = b - a
            if dur <= 0 or dur >= max_sec:
                continue
            if a < safe_cutoff:
                continue
            cands.append((k, mac, a, b, dict(rec)))

        total_bytes = sum(int(r.get("bytes") or 0) for _, _, _, _, r in cands)
        days = sorted({_fmt(a, "%Y-%m-%d") for _, _, a, _, _ in cands})
        if dry_run:
            return {
                "ok": True,
                "count": len(cands),
                "bytes": total_bytes,
                "days": days,
                "max_minutes": max_minutes,
            }
        if not cands:
            return {"ok": True, "count": 0, "trashed": 0, "removed": 0, "requeued": 0, "days": []}

        target = self.resolve_target()
        if not target:
            return {"ok": False, "msg": "尚未登录中国移动云盘账号"}
        client = target["client"]
        resolver = self.transfer.get_resolver(client)

        file_ids: list[str] = []
        need_lookup: dict[str, list[tuple[str, str]]] = {}
        for k, _mac, _a, _b, rec in cands:
            fid = str(rec.get("file_id") or "").strip()
            if fid:
                file_ids.append(fid)
            else:
                remote = _norm_cloud_path(rec.get("remote") or "")
                if remote != "/" and "/" in remote:
                    pdir, fname = remote.rsplit("/", 1)
                    need_lookup.setdefault(pdir or "/", []).append((k, fname))

        for pdir, pairs in need_lookup.items():
            try:
                folder_id = resolver.resolve_folder(pdir, create=False)
                if not folder_id:
                    continue
                by_name = {
                    str(it.get("name") or ""): str(it.get("fileId") or "")
                    for it in resolver.list_dir(folder_id, force=True)
                    if it.get("type") != "folder"
                }
                for _k, fname in pairs:
                    fid = by_name.get(fname)
                    if fid:
                        file_ids.append(fid)
            except Exception:
                continue

        uniq_ids = list(dict.fromkeys([fid for fid in file_ids if fid]))
        trashed = 0
        for i in range(0, len(uniq_ids), 50):
            batch = uniq_ids[i:i + 50]
            try:
                client.trash(batch)
                trashed += len(batch)
            except Exception as exc:
                self.log(f"[backup] 移入云盘回收站失败（已跳过继续）: {sanitize_log_text(str(exc))[:120]}")

        removed = 0
        with self.lock:
            done = self.state.get("done") or {}
            for k, _mac, _a, _b, _rec in cands:
                if done.pop(k, None) is not None:
                    removed += 1
            if removed:
                self._state_dirty = True
        if removed:
            self._save_state(force=True)

        requeued = 0
        try:
            if not self.cfg.get("paused") and self.yk.logged_in():
                sres = self.scan_once(force=True)
                if isinstance(sres, dict) and sres.get("ok"):
                    requeued = int(sres.get("queued") or 0)
        except Exception:
            pass

        self.log(
            f"[backup] 碎片小片(<{max_minutes}分钟)清理完成: 移除账本 {removed} 片, "
            f"移入云盘回收站 {trashed} 个文件, 已重新入队 {requeued} 片完整切片"
        )
        return {
            "ok": True,
            "count": len(cands),
            "removed": removed,
            "trashed": trashed,
            "requeued": requeued,
            "days": days,
        }

    def _maybe_cloud_verify(self, now: Optional[float] = None) -> bool:
        """后台守护轮询：启动满 120 秒、已登录云盘、未暂停、距上次复查满 1800 秒时静默执行；防重入。"""
        try:
            now_f = float(now if now is not None else time.time())
            if self._stop:
                return False
            if self.cfg.get("paused"):
                return False
            if now_f - float(self._start_ts or 0.0) < 120.0:
                return False
            if now_f - float(self._last_cloud_verify_ts or 0.0) < float(self._cloud_verify_interval_sec or 1800):
                return False
            if self.resolve_target() is None:
                return False
            with self.lock:
                if self._cloud_verify_busy:
                    return False
                self._cloud_verify_busy = True
            try:
                self.verify_cloud(force=True)
            finally:
                self._last_cloud_verify_ts = time.time()
                with self.lock:
                    self._cloud_verify_busy = False
            return True
        except Exception:
            return False

    def _cloud_verify_loop(self):
        while not self._stop:
            for _ in range(30):
                if self._stop:
                    return
                time.sleep(1)
            try:
                self._maybe_cloud_verify()
            except Exception:
                pass

    def cleanup_cloud(self, force: bool = False) -> dict:
        """直接调用移动云盘 API 将超过 cloud_keep_days 天的日期目录移入回收站。"""
        keep = int(self.cfg.get("cloud_keep_days", 30) or 0)
        if keep <= 0:
            return {"ok": False, "msg": "云盘保留天数为 0（永不自动删除）"}
        if not self.cfg.get("enabled") and not force:
            return {"ok": False, "msg": "自动备份未开启"}
        with self.lock:
            if self.cleaning:
                return {"ok": False, "msg": "正在清理"}
            self.cleaning = True
        try:
            target = self.resolve_target()
            if not target:
                return {"ok": False, "msg": "移动云盘未登录"}
            client = target["client"]
            resolver = self.transfer.get_resolver(client)
            root_path = target["cloud_root"]
            root_id = resolver.resolve_folder(root_path, create=False)
            now = time.time()
            if not root_id:
                self.last_cleanup = now
                return {"ok": True, "dirs": 0}

            cutoff = time.strftime("%Y-%m-%d", time.localtime(now - keep * 86400))
            trash_ids: list[str] = []
            gone_prefixes: list[str] = []
            for dev_item in resolver.list_dir(root_id, force=True):
                if dev_item.get("type") != "folder":
                    continue
                dev_name = dev_item.get("name") or ""
                dev_id = dev_item.get("fileId")
                if not dev_id:
                    continue
                for day_item in resolver.list_dir(dev_id, force=True):
                    if day_item.get("type") != "folder":
                        continue
                    day_name = day_item.get("name") or ""
                    if re.match(r"^\d{4}-\d{2}-\d{2}$", day_name) and day_name < cutoff:
                        trash_ids.append(day_item["fileId"])
                        gone_prefixes.append(f"{root_path}/{dev_name}/{day_name}")

            if trash_ids:
                for i in range(0, len(trash_ids), 50):
                    client.trash(trash_ids[i : i + 50])
                resolver.invalidate(cloud_path=root_path)
                with self.lock:
                    done = self.state.get("done") or {}
                    for k, rec in list(done.items()):
                        rp = _norm_cloud_path(rec.get("remote") or "")
                        if any(rp.startswith(pre + "/") for pre in gone_prefixes):
                            done.pop(k, None)
                            self._state_dirty = True
                self._save_state(force=True)
                self._append_log(
                    {
                        "ts": int(now),
                        "time": _fmt(now),
                        "status": "deleted",
                        "mac": "",
                        "name": "云盘清理",
                        "bytes": 0,
                        "msg": f"直传 API 清理 {len(trash_ids)} 个过期日期目录（早于 {cutoff}）",
                    }
                )
                self.log(f"[backup] 云盘过期清理完成: 移入回收站 {len(trash_ids)} 个日期目录 (早于 {cutoff})")
            self.last_cleanup = time.time()
            return {"ok": True, "dirs": len(trash_ids), "cutoff": cutoff}
        finally:
            with self.lock:
                self.cleaning = False

    # ---------------- 直传带宽测速 ----------------

    def _speedtest_upload(self) -> float:
        """并发直传测速：使用随机字节 + bypass_limiter，仅按纯 HTTP PUT 阶段墙钟耗时计算聚合速率。"""
        target = self.resolve_target()
        if not target:
            raise RuntimeError("请先登录移动云盘账号")
        mb = max(5, min(200, int(self.cfg.get("speedtest_upload_mb") or 40)))
        cfg_workers = max(1, min(4, int(self.cfg.get("upload_workers", 2) or 2)))
        lanes = max(1, min(2, cfg_workers))
        lane_mb = max(20, min(25, int(round(float(mb) / lanes)) or 20))
        stamp = f"{int(time.time())}_{time.time_ns()}"
        tmp_paths: list[str] = []
        file_ids: list[str] = []
        results: list[dict] = []
        errors: list[Exception] = []
        try:
            for i in range(lanes):
                p = os.path.join(
                    self.tmp_dir,
                    f"_speedtest_{stamp}_{i}_{os.urandom(3).hex()}.bin",
                )
                with open(p, "wb") as f:
                    remain = lane_mb * 1024 * 1024
                    while remain > 0:
                        n = min(1024 * 1024, remain)
                        f.write(os.urandom(n))
                        remain -= n
                tmp_paths.append(p)

            def _one(path: str) -> dict:
                return self.transfer.upload_file_sync(
                    local_path=path,
                    cloud_dir_path="/_speedtest",
                    cloud_name=os.path.basename(path),
                    account=target["account"],
                    scope="backup",
                    overwrite_mode="overwrite",
                    bypass_limiter=True,
                )

            with ThreadPoolExecutor(max_workers=lanes) as pool:
                futs = [pool.submit(_one, p) for p in tmp_paths]
                for fut in futs:
                    try:
                        r = fut.result()
                        results.append(r)
                        fid = r.get("file_id") or ""
                        if fid:
                            file_ids.append(fid)
                    except Exception as exc:
                        errors.append(exc)
            if errors:
                raise errors[0]
            starts = []
            ends = []
            total_bytes = 0
            for r in results:
                ps = float(r.get("put_started") or 0.0)
                pf = float(r.get("put_finished") or 0.0)
                if ps > 0.0 and pf >= ps:
                    starts.append(ps)
                    ends.append(pf)
                total_bytes += int(r.get("size") or 0)
            if not starts or not ends or total_bytes <= 0:
                raise RuntimeError("测速上传未获得有效 PUT 阶段耗时（可能触发秒传或未真实传输）")
            wall = max(0.001, max(ends) - min(starts))
            mbps = round(total_bytes / wall / 1048576.0, 2)
            self.log(
                f"[backup] 移动云盘直传上传测速: 纯传输聚合速率 {mbps:.2f} MB/s · "
                f"换算带宽 {mbps * 8.0:.1f} Mbps · {lanes} 路 × {lane_mb} MB · 纯 PUT {wall:.2f}s"
            )
            return mbps
        finally:
            if file_ids:
                try:
                    target["client"].trash(file_ids)
                except Exception:
                    pass
            for p in tmp_paths:
                try:
                    if os.path.exists(p):
                        os.remove(p)
                except OSError:
                    pass

    def speedtest(self, do_upload: bool = True) -> dict:
        if self.speed.get("running"):
            return {"ok": False, "msg": "测速进行中"}
        self.speed = {
            "ts": time.time(),
            "running": True,
            "phase": "下载测速",
            "down": None,
            "up": None,
            "rec": {},
            "err": "",
            "cameras": 0,
        }
        down = up = None
        try:
            url = (self.cfg.get("speedtest_url") or DEFAULT_CONFIG["speedtest_url"]).strip()
            secs = float(self.cfg.get("speedtest_seconds") or 8)
            try:
                d = speedtest_download(url, secs)
                down = d["mbps"]
                self.speed["down"] = down
            except Exception as exc:
                self.speed["err"] = f"下载测速失败: {str(exc)[:120]}"
            if do_upload:
                self.speed["phase"] = "直传上传测速"
                try:
                    up = self._speedtest_upload()
                    self.speed["up"] = up
                except Exception as exc:
                    msg = f"上传测速失败: {str(exc)[:120]}"
                    self.speed["err"] = f"{self.speed['err']} | {msg}" if self.speed["err"] else msg
            cams = int(self.devices_seen.get("cloud") or 0) or int(self.devices_seen.get("total") or 0)
            rec = recommend_speed(down, up, cams)
            self.speed.update({"rec": rec, "cameras": cams, "ts": time.time()})
            return {"ok": True, "speed": dict(self.speed)}
        finally:
            self.speed["running"] = False
            self.speed["phase"] = ""

    # ---------------- 临时文件清理 ----------------

    def tmp_usage(self) -> tuple[int, int]:
        """递归统计拉流临时目录（含下载中的 _hls_* 分片子目录）文件数与总字节数。"""
        n = total = 0
        try:
            for root, _dirs, files in os.walk(self.tmp_dir):
                for fn in files:
                    p = os.path.join(root, fn)
                    try:
                        if os.path.isfile(p):
                            n += 1
                            total += os.path.getsize(p)
                    except OSError:
                        continue
        except OSError:
            pass
        return n, total

    @staticmethod
    def _dir_usage(path: str) -> tuple[int, int]:
        n = 0
        total = 0
        for root, _dirs, files in os.walk(path):
            for fn in files:
                fp = os.path.join(root, fn)
                try:
                    if os.path.isfile(fp):
                        n += 1
                        total += os.path.getsize(fp)
                except OSError:
                    continue
        return n, total

    def cleanup_tmp(self, force: bool = False) -> dict:
        """清理拉流临时目录孤儿 .ts/.mp4/.bin 及崩溃遗留的 _hls_* 孤儿目录：
        - 跳过当前正在活跃拉流/转封装的切片文件与 _active_hls_dirs 中登记的活动目录；
        - 非活跃孤儿文件/目录超过 30 分钟即清理（force=True 时立刻清理），防止异常崩溃导致临时目录膨胀。
        """
        orphan_ttl = 1800  # 30 分钟（活跃任务文件/目录受保护不删）
        now = time.time()
        n = freed = 0
        files = []
        with self.lock:
            active_prefixes = {
                f"{_safe_name(v.get('mac', ''), 'dev')}_{v.get('start')}_{v.get('end')}"
                for v in self.active.values()
            }
            # 清理已不存在目录的陈旧登记，避免 _active_hls_dirs 长期累积
            alive_dirs = {
                os.path.abspath(x) for x in getattr(self, "_active_hls_dirs", set())
                if os.path.isdir(str(x))
            }
            self._active_hls_dirs = set(alive_dirs)
            active_dirs = set(alive_dirs)
        try:
            names = os.listdir(self.tmp_dir)
        except OSError:
            names = []
        for fn in names:
            p = os.path.join(self.tmp_dir, fn)
            try:
                if os.path.isdir(p):
                    if not fn.startswith("_hls_"):
                        continue
                    if os.path.abspath(p) in active_dirs:
                        continue
                    st = os.stat(p)
                    mtimes = [st.st_mtime]
                    try:
                        for root, _ds, fs in os.walk(p):
                            for sub_fn in fs:
                                try:
                                    mtimes.append(os.path.getmtime(os.path.join(root, sub_fn)))
                                except OSError:
                                    pass
                    except OSError:
                        pass
                    age = now - max(mtimes)
                    if not force and age <= orphan_ttl:
                        continue
                    dn, dsz = self._dir_usage(p)
                    shutil.rmtree(p, ignore_errors=True)
                    if os.path.exists(p):
                        continue
                    n += max(1, dn)
                    freed += dsz
                    continue
                if not os.path.isfile(p):
                    continue
                if any(fn.startswith(pref) for pref in active_prefixes if pref):
                    continue
                st = os.stat(p)
                age = now - st.st_mtime
                if not force and age < 300:
                    files.append((st.st_mtime, st.st_size, p))
                    continue
                if force or age > orphan_ttl:
                    os.remove(p)
                    n += 1
                    freed += st.st_size
                else:
                    files.append((st.st_mtime, st.st_size, p))
            except OSError:
                # 单文件被占用/已消失不应中断整轮孤儿清理
                continue
        cap = int(float(self.cfg.get("tmp_max_gb", 5) or 5) * (1 << 30))
        total = sum(sz for _, sz, _ in files)
        if cap > 0 and total > cap:
            for mt, sz, p in sorted(files):
                if total <= cap:
                    break
                if now - mt < 180:
                    continue
                try:
                    os.remove(p)
                    total -= sz
                    n += 1
                    freed += sz
                except OSError:
                    pass
        return {"ok": True, "removed": n, "freed": freed}

    # ---------------- 每日定时冷备份 ----------------

    def _day_target(self, back: Optional[int] = None) -> str:
        lag = max(1, min(3, int(self.cfg.get("day_lag", 1) or 1)))
        if back is not None:
            lag = max(1, min(6, int(back)))
        return time.strftime("%Y-%m-%d", time.localtime(time.time() - lag * 86400))

    def _day_candidates(self) -> list[str]:
        lag = max(1, min(3, int(self.cfg.get("day_lag", 1) or 1)))
        retain = int(self.cfg.get("retain_days", 3) or 3) * 86400
        now = time.time()
        done = [str(x) for x in (self.state.get("day_done") or [])]
        out: list[str] = []
        for d in [str(x) for x in (self.state.get("day_todo") or [])]:
            if d in done or d in out:
                continue
            try:
                _a, _b = self._day_range(d)
            except Exception:
                continue
            if _b + retain > now:
                out.append(d)
        d = self._day_target(lag)
        if d not in done and d not in out:
            out.append(d)
        dm = max(3600, int(self.cfg.get("deep_margin_hours", 6) or 0) * 3600)
        ws = now - max(0, retain - dm) + 300
        cur = int(time.mktime(time.strptime(time.strftime("%Y-%m-%d", time.localtime(ws)), "%Y-%m-%d")))
        if cur < ws:
            cur += 86400
        while cur + 86400 <= now - 300:
            ds = time.strftime("%Y-%m-%d", time.localtime(cur))
            if ds not in done and ds not in out:
                out.append(ds)
            cur += 86400
        return out

    def day_auto_status(self) -> dict:
        cfg = self.cfg
        on = bool(cfg.get("day_auto"))
        hour = max(0, min(23, int(cfg.get("day_hour", 4) or 0)))
        target = self._day_target()
        last = str(self.state.get("day_last") or "")
        now = time.time()
        lt = time.localtime(now)
        nxt = time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, hour, 0, 0, 0, 0, -1))
        due = bool(on and lt.tm_hour >= hour and last != target)
        if due:
            nxt = now
        elif nxt <= now:
            nxt += 86400
        return {
            "auto": on,
            "hour": hour,
            "lag": int(cfg.get("day_lag", 1) or 1),
            "target": target,
            "last": last,
            "next_str": _fmt(nxt) if on else "",
            "running": bool(self._day_running),
        }

    def _day_tick(self):
        cfg = self.cfg
        if (cfg.get("mode") or "continuous") != "cold":
            return
        if not cfg.get("day_auto") or self._day_running or cfg.get("paused"):
            return
        now = time.time()
        if now < self._day_next_try:
            return
        if time.localtime(now).tm_hour < int(cfg.get("day_hour", 4) or 0):
            return
        cands = self._day_candidates()
        if not cands or not self.resolve_target() or not self.yk.logged_in():
            return
        target = cands[0]
        self._day_running = True
        try:
            todo = [str(x) for x in (self.state.get("day_todo") or [])]
            if target not in todo:
                todo.append(target)
            self.state["day_todo"] = todo[-5:]
            self._state_dirty = True
            res = self.backup_day(target)
            if res.get("ok"):
                day0, day1 = self._day_range(target)
                staged_same_day = any(
                    day0 <= int(str(k).split("|")[1]) < day1
                    for k in self._staged_backup_keys()
                    if len(str(k).split("|")) == 3
                )
                if self.q.qsize() + len(self.active) == 0 and not staged_same_day:
                    done = [str(x) for x in (self.state.get("day_done") or [])]
                    if target not in done:
                        done.append(target)
                    self.state["day_done"] = done[-10:]
                    self.state["day_todo"] = [x for x in self.state["day_todo"] if x != target]
                    self.state["day_last"] = target
                    self._state_dirty = True
                    self._save_state(force=True)
                    try:
                        self.notifier.notify_success(
                            "cold_done",
                            title="整日冷备份完成",
                            message=f"{target} 全天录像已全部归档落云并入账",
                        )
                    except Exception:
                        pass
                else:
                    self._day_next_try = now + 600
            else:
                self._day_next_try = now + 600
        finally:
            self._day_running = False

    # ---------------- 后台循环 ----------------

    def _scan_loop(self):
        for _ in range(10):
            if self._stop:
                return
            time.sleep(1)
        last_tmp = 0.0
        last_repair = 0.0
        while not self._stop:
            now = time.time()
            if now - last_tmp > 300:
                last_tmp = now
                self.cleanup_tmp()
            rep_min = int(self.cfg.get("cold_repair_min", 10) or 0)
            if (
                rep_min > 0
                and (self.cfg.get("mode") or "continuous") == "cold"
                and not self.cfg.get("paused")
                and now - last_repair >= rep_min * 60
            ):
                last_repair = now
                try:
                    self.repair_missing()
                    self.repair_failed()
                except Exception:
                    pass
            if (
                self.cfg.get("enabled")
                and not self.cfg.get("paused")
                and (self.cfg.get("mode") or "continuous") == "continuous"
                and (not self.next_scan or now >= self.next_scan)
            ):
                try:
                    self.scan_once()
                except Exception as exc:
                    self.log(f"[backup] scan loop err: {exc}")
                day = time.strftime("%Y-%m-%d")
                if day != self._cleanup_day and int(self.cfg.get("cloud_keep_days", 30) or 0) > 0:
                    try:
                        if self.cleanup_cloud().get("ok"):
                            self._cleanup_day = day
                    except Exception:
                        pass
            for _ in range(5):
                if self._stop:
                    return
                time.sleep(1)

    def _day_loop(self):
        while not self._stop:
            try:
                self._day_tick()
            except Exception:
                pass
            for _ in range(30):
                if self._stop:
                    return
                time.sleep(1)

    def _estimate_job_reserve(self, job: dict) -> int:
        """按切片实际时长与摄像头码率估算落盘体积（不再做 600MB 硬截断）。"""
        est_sec = max(1, int(job.get("end") or 0) - int(job.get("start") or 0))
        bps_est, per_bps, _src = self._bitrate_estimate()
        cam_bps = per_bps.get(job.get("mac") or "", bps_est)
        return max(32 << 20, int(est_sec * cam_bps))

    def _reserve_job_space(self, job: dict, idx: int) -> tuple[bool, str]:
        """原子预留本次切片在途空间；若单切片估算体积本身超过 cache_max_gb，
        允许在缓存池与在途预留均为空时至少放行 1 个切片，避免永久死锁。"""
        reserve_b = self._estimate_job_reserve(job)
        cap_b = max(1, int(self.cfg.get("cache_max_gb", 10) or 10)) * (1 << 30)
        with self.lock:
            extra = reserve_b
            if reserve_b >= cap_b:
                cinfo = self.transfer.cache_summary()
                staged = int(cinfo.get("staged_bytes", 0) or 0)
                other_reserved = sum(v for k, v in self._inflight_reserve.items() if k != idx)
                if staged == 0 and other_reserved == 0:
                    extra = max(1, cap_b - 1)
            ok_disk, disk_msg = self._disk_guard(extra_reserve_bytes=extra)
            if ok_disk:
                self._inflight_reserve[idx] = reserve_b
        return ok_disk, disk_msg

    def _work_loop(self, idx: int = 0):
        while not self._stop:
            with self._wlock:
                if idx in self._worker_stop:
                    self._worker_stop.discard(idx)
                    self._workers.pop(idx, None)
                    return
            try:
                _prio, _seq, job = self.q.get(timeout=2)
            except queue.Empty:
                continue
            if job is None:
                continue
            ret = int(self.cfg.get("retain_days", 3) or 0) * 86400
            start_ts = int(job.get("start") or 0)
            if ret > 0 and start_ts and (start_ts + ret) < (time.time() + 180):
                self.queued.discard(job.get("key"))
                self.q.task_done()
                continue
            if self.cfg.get("paused") or (not self.cfg.get("enabled") and not job.get("force")):
                self._put_job(job)
                self.q.task_done()
                time.sleep(2)
                continue
            # 原子预留本次切片的估算空间，避免多个拉流线程同时放行突破 cache_max_gb 上限
            ok_disk, disk_msg = self._reserve_job_space(job, idx)
            if not ok_disk:
                self.last_error = disk_msg
                self._put_job(job)
                self.q.task_done()
                time.sleep(20)
                continue
            try:
                self._run_job(job, idx)
            except Exception as exc:
                self.log(f"[backup] worker err: {exc}")
            finally:
                with self.lock:
                    self._inflight_reserve.pop(idx, None)
                try:
                    self.q.task_done()
                except Exception:
                    pass

    def _ensure_workers(self):
        want = max(1, min(6, int(self.cfg.get("workers", 2) or 1)))
        with self._wlock:
            for i in range(want):
                t = self._workers.get(i)
                if t is not None and t.is_alive():
                    self._worker_stop.discard(i)
                    continue
                th = threading.Thread(target=self._work_loop, args=(i,), daemon=True, name=f"cam-backup-{i}")
                self._workers[i] = th
                th.start()
            for i in list(self._workers.keys()):
                if i >= want:
                    self._worker_stop.add(i)

    def start(self):
        self._threads = [t for t in self._threads if t.is_alive()]
        if self.started and self._threads:
            return
        self.started = True
        self._stop = False
        self.next_scan = time.time() + 10
        self.cleanup_tmp()
        t1 = threading.Thread(target=self._scan_loop, daemon=True, name="backup-scan")
        t2 = threading.Thread(target=self._day_loop, daemon=True, name="backup-day")
        t3 = threading.Thread(target=self._cloud_verify_loop, daemon=True, name="backup-cloud-verify")
        t1.start()
        t2.start()
        t3.start()
        self._threads = [t1, t2, t3]
        self._ensure_workers()
        try:
            self.notifier.start()
        except Exception:
            pass

    def stop(self):
        self._stop = True
        self.started = False
        try:
            self._save_state(force=True)
        except Exception as exc:
            self.log(f"[backup] stop save state fail: {exc}")
        with self._procs_lock:
            procs = list(self._active_procs)
        for p in procs:
            try:
                if p.poll() is None:
                    p.terminate()
            except Exception:
                pass
        deadline = time.time() + 1.5
        while time.time() < deadline and any(p.poll() is None for p in procs):
            time.sleep(0.05)
        for p in procs:
            try:
                if p.poll() is None:
                    p.kill()
            except Exception:
                pass
        with self._procs_lock:
            self._active_procs.clear()
        with self.lock:
            self._inflight_reserve.clear()
            self._active_hls_dirs = {
                x for x in getattr(self, "_active_hls_dirs", set()) if os.path.isdir(str(x))
            }
        for t in list(self._threads):
            try:
                t.join(timeout=3.0)
            except Exception:
                pass
        self._threads = [t for t in self._threads if t.is_alive()]
        with self._wlock:
            workers = list(self._workers.values())
        for t in workers:
            try:
                t.join(timeout=3.0)
            except Exception:
                pass
        with self._wlock:
            self._workers = {i: t for i, t in self._workers.items() if t.is_alive()}
        try:
            self.notifier.stop()
        except Exception:
            pass
