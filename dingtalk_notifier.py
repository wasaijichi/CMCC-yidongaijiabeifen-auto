# -*- coding: utf-8 -*-
"""钉钉群机器人 Webhook 分类推送引擎（离线可测、便携 data 目录、凭据脱敏）。

支持：
- 钉钉官方加签（timestamp + HMAC-SHA256 + Base64 URL-encode）
- 4 类事件策略：定时日报 / 失败异常合并告警 / 系统紧急告警 / 成功事件
- 近 60 秒 18 条滑动窗口限流、夜间免打扰、30 分钟紧急告警冷却
- 推送历史 JSONL 持久化（5MB 轮转、保留最新 500 条、敏感信息脱敏）与重发
- 后台 daemon 调度线程（每 20 秒巡检一次，可 stop() 优雅退出）
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import re
import threading
import time
import uuid
from collections import deque
from typing import Callable, Optional
from urllib.parse import quote_plus

import requests

from yun139_client import sanitize_log_text

log = logging.getLogger("dingtalk")

HISTORY_MAX_BYTES = 5 * 1024 * 1024
HISTORY_KEEP = 500
RATE_LIMIT_PER_MIN = 18
RATE_WINDOW_SEC = 60.0
URGENT_COOLDOWN_SEC = 30 * 60

DEFAULT_CONFIG = {
    "enabled": False,
    "webhook_url": "",
    "secret": "",
    "keyword": "监控备份",
    # ① 定时汇总日报
    "daily_enabled": True,
    "daily_hour": 8,
    "daily_minute": 30,
    "daily_scope": "yesterday",  # yesterday / today
    "daily_include_cameras": True,
    "daily_include_failures": True,
    "daily_include_system": True,
    # ② 失败与异常告警
    "fail_pull_enabled": True,
    "fail_upload_enabled": True,
    "fail_verify_enabled": True,
    "fail_merge_minutes": 5,
    "fail_threshold": 2,
    # ③ 系统紧急告警
    "urgent_auth_enabled": True,
    "urgent_disk_enabled": True,
    "urgent_cache_enabled": True,
    "at_mobiles": "",
    "at_all": False,
    # ④ 成功事件与夜间免打扰
    "ok_cold_done_enabled": True,
    "ok_recovery_done_enabled": True,
    "ok_each_slice_enabled": False,
    "quiet_enabled": True,
    "quiet_start_hour": 23,
    "quiet_end_hour": 7,
    # 定时日报去重持久化
    "last_daily_sent_day": "",
}


def _bool(v, default=False) -> bool:
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return bool(v)
    s = str(v or "").strip().lower()
    if s in ("1", "true", "yes", "on", "y"):
        return True
    if s in ("0", "false", "no", "off", "n", ""):
        return False
    return bool(default)


def _int(v, default: int, lo: int, hi: int) -> int:
    try:
        n = int(float(v))
    except (TypeError, ValueError):
        n = int(default)
    return max(lo, min(hi, n))


def _mask_phone(phone: str) -> str:
    s = str(phone or "").strip()
    if not s:
        return ""
    if re.fullmatch(r"1[3-9]\d{9}", s):
        return s[:3] + "****" + s[-4:]
    if len(s) <= 4:
        return s[0] + "***" if s else ""
    return s[:3] + "****" + s[-4:]


def _parse_mobiles(raw) -> list[str]:
    if isinstance(raw, (list, tuple)):
        parts = [str(x).strip() for x in raw]
    else:
        parts = re.split(r"[,，;；\s]+", str(raw or "").strip())
    out = []
    for p in parts:
        p = re.sub(r"\D", "", p)
        if p and p not in out:
            out.append(p)
    return out


def _in_quiet_hours(now_ts: float, start_hour: int, end_hour: int) -> bool:
    """夜间免打扰时段判断（支持跨午夜，如 23 -> 7）。"""
    try:
        start_hour = int(start_hour) % 24
        end_hour = int(end_hour) % 24
    except (TypeError, ValueError):
        return False
    if start_hour == end_hour:
        return False
    h = time.localtime(float(now_ts)).tm_hour
    if start_hour < end_hour:
        return start_hour <= h < end_hour
    return h >= start_hour or h < end_hour


def sign_webhook_url(webhook_url: str, secret: str, ts_ms: Optional[int] = None) -> str:
    """钉钉官方加签：HMAC-SHA256(secret, f"{timestamp}\\n{secret}") -> Base64 -> URL encode。"""
    url = str(webhook_url or "")
    sec = str(secret or "")
    if not sec:
        return url
    ts = int(ts_ms) if ts_ms is not None else int(time.time() * 1000)
    string_to_sign = f"{ts}\n{sec}".encode("utf-8")
    h = hmac.new(sec.encode("utf-8"), string_to_sign, hashlib.sha256).digest()
    sign = quote_plus(base64.b64encode(h).decode("utf-8"))
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}timestamp={ts}&sign={sign}"


def _extract_url_tokens(url: str) -> list[str]:
    """从 webhook URL 提取不应出现在日志/历史里的敏感参数值。"""
    out = []
    try:
        if "?" in str(url):
            query = str(url).split("?", 1)[1]
            for part in query.split("&"):
                if "=" in part:
                    k, v = part.split("=", 1)
                    if k.strip().lower() in ("access_token", "token", "sign", "secret") and v.strip():
                        out.append(v.strip())
    except Exception:
        pass
    return out


def _name_or_placeholder(s: str) -> str:
    return str(s or "").strip()


class _OrphanHistoryError(Exception):
    pass


class DingTalkNotifier:
    """钉钉推送核心。线程安全，所有可配置状态均在 <data_dir> 下原子持久化。"""

    def __init__(
        self,
        data_dir: str,
        report_provider: Optional[Callable[[str], dict]] = None,
        sys_status_provider: Optional[Callable[[], dict]] = None,
        log_cb: Optional[Callable[[str], None]] = None,
        on_failure_notified: Optional[Callable[[list[dict]], None]] = None,
        auto_start: bool = True,
        session_factory: Optional[Callable[[], object]] = None,
        clock: Optional[Callable[[], float]] = None,
    ):
        self.data_dir = str(data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self.config_file = os.path.join(self.data_dir, "dingtalk_config.json")
        self.history_file = os.path.join(self.data_dir, "dingtalk_history.jsonl")
        self.report_provider = report_provider
        self.sys_status_provider = sys_status_provider
        self.log = log_cb or (lambda msg: log.info("%s", sanitize_log_text(msg)))
        self.on_failure_notified = on_failure_notified
        self._session_factory = session_factory
        self._clock = clock or (lambda: time.time())
        self._lock = threading.RLock()
        self._rate_ts: deque[float] = deque()
        self._fail_buffer: list[dict] = []
        self._urgent_last: dict[str, float] = {}
        self._stop_event = threading.Event()
        self._started = False
        self._thread: Optional[threading.Thread] = None
        self.last_result: dict = {}
        self._config = self._load_config()
        if auto_start:
            self.start()

    # ---------------- 配置持久化 ----------------

    def _load_config(self) -> dict:
        cfg = dict(DEFAULT_CONFIG)
        try:
            with open(self.config_file, "r", encoding="utf-8") as f:
                raw = json.load(f)
            if isinstance(raw, dict):
                for k in cfg:
                    if k in raw:
                        cfg[k] = raw[k]
        except Exception:
            pass
        return self._normalize_config(cfg)

    def _normalize_config(self, cfg: dict) -> dict:
        out = dict(DEFAULT_CONFIG)
        out.update(cfg or {})
        out["enabled"] = _bool(out.get("enabled"))
        out["webhook_url"] = str(out.get("webhook_url") or "").strip()
        out["secret"] = str(out.get("secret") or "").strip()
        out["keyword"] = str(out.get("keyword") if out.get("keyword") is not None else "监控备份").strip()
        out["daily_enabled"] = _bool(out.get("daily_enabled"), True)
        out["daily_hour"] = _int(out.get("daily_hour"), 8, 0, 23)
        out["daily_minute"] = _int(out.get("daily_minute"), 30, 0, 59)
        scope = str(out.get("daily_scope") or "yesterday").strip().lower()
        out["daily_scope"] = scope if scope in ("yesterday", "today") else "yesterday"
        out["daily_include_cameras"] = _bool(out.get("daily_include_cameras"), True)
        out["daily_include_failures"] = _bool(out.get("daily_include_failures"), True)
        out["daily_include_system"] = _bool(out.get("daily_include_system"), True)
        out["fail_pull_enabled"] = _bool(out.get("fail_pull_enabled"), True)
        out["fail_upload_enabled"] = _bool(out.get("fail_upload_enabled"), True)
        out["fail_verify_enabled"] = _bool(out.get("fail_verify_enabled"), True)
        out["fail_merge_minutes"] = _int(out.get("fail_merge_minutes"), 5, 1, 60)
        out["fail_threshold"] = _int(out.get("fail_threshold"), 2, 1, 20)
        out["urgent_auth_enabled"] = _bool(out.get("urgent_auth_enabled"), True)
        out["urgent_disk_enabled"] = _bool(out.get("urgent_disk_enabled"), True)
        out["urgent_cache_enabled"] = _bool(out.get("urgent_cache_enabled"), True)
        out["at_mobiles"] = ",".join(_parse_mobiles(out.get("at_mobiles")))
        out["at_all"] = _bool(out.get("at_all"))
        out["ok_cold_done_enabled"] = _bool(out.get("ok_cold_done_enabled"), True)
        out["ok_recovery_done_enabled"] = _bool(out.get("ok_recovery_done_enabled"), True)
        out["ok_each_slice_enabled"] = _bool(out.get("ok_each_slice_enabled"), False)
        out["quiet_enabled"] = _bool(out.get("quiet_enabled"), True)
        out["quiet_start_hour"] = _int(out.get("quiet_start_hour"), 23, 0, 23)
        out["quiet_end_hour"] = _int(out.get("quiet_end_hour"), 7, 0, 23)
        out["last_daily_sent_day"] = str(out.get("last_daily_sent_day") or "").strip()
        return out

    @staticmethod
    def _validate_config(cfg: dict):
        url = str(cfg.get("webhook_url") or "").strip()
        if not url or not (url.startswith("http://") or url.startswith("https://")):
            raise ValueError("webhook_url 不能为空且必须以 http:// 或 https:// 开头")
        return cfg

    def _atomic_write_json(self, path: str, data: dict):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        os.replace(tmp, path)

    def get_config(self) -> dict:
        with self._lock:
            return dict(self._config)

    @property
    def config(self) -> dict:
        return self.get_config()

    def save_config(self, cfg: dict) -> dict:
        """完整保存配置；webhook_url 必填且必须 http(s)。"""
        merged = self._normalize_config(cfg)
        self._validate_config(merged)
        with self._lock:
            self._atomic_write_json(self.config_file, merged)
            self._config = merged
        return dict(merged)

    def update_config(self, patch: dict) -> dict:
        with self._lock:
            cfg = dict(self._config)
        cfg.update(patch or {})
        return self.save_config(cfg)

    set_config = update_config

    # ---------------- 小工具：脱敏 / 历史 ----------------

    def _secrets(self, cfg: Optional[dict] = None) -> list[str]:
        cfg = cfg or self._config
        vals = []
        sec = str(cfg.get("secret") or "").strip()
        if sec:
            vals.append(sec)
        vals.extend(_extract_url_tokens(str(cfg.get("webhook_url") or "")))
        return [v for v in vals if v]

    def _sanitize(self, text, cfg: Optional[dict] = None, extra_secrets=()) -> str:
        s = sanitize_log_text(str(text or ""))
        for sec in list(extra_secrets or []) + self._secrets(cfg):
            if sec:
                s = s.replace(sec, "***")
        # 额外遮掉 query 形式的 access_token / sign / secret 明文
        s = re.sub(
            r"(?i)\b(access_token|token|sign|secret)=([^&\s'\"<>]+)",
            lambda m: m.group(1) + "=***",
            s,
        )
        return s

    def _read_history_records(self) -> list[dict]:
        recs = []
        path = self.history_file if os.path.exists(self.history_file) else self.history_file + ".1"
        try:
            if not os.path.exists(path):
                return recs
            with open(path, "r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        obj = json.loads(line)
                        if isinstance(obj, dict):
                            recs.append(obj)
                    except Exception:
                        continue
        except OSError:
            pass
        return recs

    def _append_history(self, rec: dict):
        line = json.dumps(rec, ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            try:
                existing = []
                try:
                    if os.path.exists(self.history_file):
                        with open(self.history_file, "r", encoding="utf-8", errors="ignore") as f:
                            existing = [ln.strip() for ln in f if ln.strip()]
                except OSError:
                    existing = []
                if os.path.exists(self.history_file) and os.path.getsize(self.history_file) > HISTORY_MAX_BYTES:
                    try:
                        os.replace(self.history_file, self.history_file + ".1")
                    except OSError:
                        pass
                    existing = existing[-HISTORY_KEEP:]
                existing.append(line)
                if len(existing) > HISTORY_KEEP:
                    existing = existing[-HISTORY_KEEP:]
                tmp = self.history_file + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.write("\n".join(existing) + ("\n" if existing else ""))
                    f.flush()
                    try:
                        os.fsync(f.fileno())
                    except OSError:
                        pass
                os.replace(tmp, self.history_file)
            except Exception as exc:
                log.warning("写入钉钉推送历史失败: %s", type(exc).__name__)

    def _record_history(
        self,
        cfg: dict,
        category: str,
        title: str,
        markdown: str,
        ok: bool,
        errcode,
        errmsg: str,
        at_mobiles: Optional[list[str]] = None,
        at_all: bool = False,
        extra_secrets=(),
    ) -> dict:
        now = float(self._clock())
        rid = f"{int(now * 1000)}-{uuid.uuid4().hex[:8]}"
        mobiles = at_mobiles if at_mobiles is not None else _parse_mobiles(cfg.get("at_mobiles"))
        rec = {
            "id": rid,
            "ts": now,
            "category": str(category or "test"),
            "title": self._sanitize(title, cfg, extra_secrets)[:300],
            "markdown": self._sanitize(markdown, cfg, extra_secrets)[:12000],
            "ok": bool(ok),
            "errcode": errcode,
            "errmsg": self._sanitize(errmsg, cfg, extra_secrets)[:500],
            "at_mobiles_masked": ",".join(_mask_phone(m) for m in mobiles),
            "at_all": bool(at_all),
        }
        self._append_history(rec)
        return rec

    def list_history(self, limit: int = 200, category: str = "") -> list[dict]:
        try:
            limit = max(1, min(HISTORY_KEEP, int(limit)))
        except (TypeError, ValueError):
            limit = 200
        recs = self._read_history_records()
        if category:
            recs = [r for r in recs if str(r.get("category") or "") == str(category)]
        recs.sort(key=lambda r: float(r.get("ts") or 0.0))
        return list(reversed(recs[-limit:]))

    def resend(self, record_id: str) -> bool:
        rid = str(record_id or "")
        rec = next((r for r in self._read_history_records() if str(r.get("id") or "") == rid), None)
        if rec is None:
            return False
        cfg = self.get_config()
        title = str(rec.get("title") or "监控备份推送")
        md = str(rec.get("markdown") or "")
        category = str(rec.get("category") or "test")
        mobiles = _parse_mobiles(cfg.get("at_mobiles")) if category == "urgent" else None
        result = self._send_markdown(
            category=category,
            title=title,
            markdown=md,
            at_mobiles=mobiles,
            at_all=bool(rec.get("at_all")) and category == "urgent",
            bypass_quiet=True,
            bypass_enabled=True,
        )
        return bool(result.get("ok"))

    # ---------------- 签名与网络 ----------------

    @staticmethod
    def sign_webhook_url(webhook_url: str, secret: str, ts_ms: Optional[int] = None) -> str:
        return sign_webhook_url(webhook_url, secret, ts_ms)

    def _make_session(self):
        if self._session_factory is not None:
            return self._session_factory()
        sess = requests.Session()
        try:
            sess.trust_env = False
        except Exception:
            pass
        return sess

    def _in_quiet(self, now: float, cfg: dict) -> bool:
        if not cfg.get("quiet_enabled"):
            return False
        return _in_quiet_hours(now, cfg.get("quiet_start_hour", 23), cfg.get("quiet_end_hour", 7))

    def _rate_take(self, now: float) -> bool:
        with self._lock:
            while self._rate_ts and now - self._rate_ts[0] >= RATE_WINDOW_SEC:
                self._rate_ts.popleft()
            if len(self._rate_ts) >= RATE_LIMIT_PER_MIN:
                return False
            self._rate_ts.append(now)
            return True

    def _send_markdown(
        self,
        category: str,
        title: str,
        markdown: str,
        at_mobiles: Optional[list[str]] = None,
        at_all: bool = False,
        bypass_quiet: bool = False,
        bypass_limit: bool = False,
        bypass_enabled: bool = False,
        extra_secrets=(),
    ) -> dict:
        cfg = self.get_config()
        now = float(self._clock())
        title = str(title or "监控备份通知")
        markdown = str(markdown or "")
        mobiles = _parse_mobiles(cfg.get("at_mobiles")) if at_mobiles is None else _parse_mobiles(at_mobiles)
        use_at_all = bool(at_all)

        if not cfg.get("enabled") and not bypass_enabled:
            self.log("钉钉推送未开启，跳过发送")
            res = {"ok": False, "errcode": "DISABLED", "errmsg": "钉钉推送未开启", "id": ""}
            self.last_result = res
            return res

        if not bypass_quiet and self._in_quiet(now, cfg):
            self.log("当前处于夜间免打扰时段，普通钉钉消息已跳过")
            rec = self._record_history(cfg, category, title, markdown, False, "QUIET_SKIPPED", "夜间免打扰跳过", mobiles, use_at_all, extra_secrets)
            res = {"ok": False, "errcode": "QUIET_SKIPPED", "errmsg": "夜间免打扰跳过", "id": rec["id"]}
            self.last_result = res
            return res

        kw = str(cfg.get("keyword") or "").strip()
        if kw and kw not in title and kw not in markdown:
            title = f"[{kw}] {title}"

        if not bypass_limit:
            if not self._rate_take(now):
                self.log(f"钉钉推送触发限流保护（>{RATE_LIMIT_PER_MIN} 条/分），已跳过本次推送")
                rec = self._record_history(
                    cfg, category, title, markdown, False, "RATE_LIMITED",
                    f"近 60 秒超过 {RATE_LIMIT_PER_MIN} 条，限流跳过",
                    mobiles, use_at_all, extra_secrets,
                )
                res = {"ok": False, "errcode": "RATE_LIMITED", "errmsg": "限流跳过", "id": rec["id"]}
                self.last_result = res
                return res

        url = str(cfg.get("webhook_url") or "").strip()
        if not url or not (url.startswith("http://") or url.startswith("https://")):
            err = "webhook_url 未配置或协议非法"
            self.log(err)
            rec = self._record_history(cfg, category, title, markdown, False, -1, err, mobiles, use_at_all, extra_secrets)
            res = {"ok": False, "errcode": -1, "errmsg": err, "id": rec["id"]}
            self.last_result = res
            return res

        signed_url = self.sign_webhook_url(url, cfg.get("secret") or "")
        payload = {
            "msgtype": "markdown",
            "markdown": {"title": title, "text": markdown},
            "at": {"atMobiles": mobiles, "isAtAll": use_at_all},
        }
        ok = False
        errcode = -1
        errmsg = ""
        sess = None
        resp = None
        try:
            sess = self._make_session()
            resp = sess.post(signed_url, json=payload, timeout=(6, 15))
            status = int(getattr(resp, "status_code", 0) or 0)
            try:
                data = resp.json()
            except Exception:
                data = None
            if isinstance(data, dict):
                errcode = data.get("errcode", -1)
                errmsg = str(data.get("errmsg") or "")
                ok = str(errcode) == "0"
            else:
                errcode = -1
                try:
                    blen = len(resp.content or b"")
                except Exception:
                    blen = 0
                errmsg = f"HTTP {status} 响应非 JSON（长度 {blen} 字节）"
        except Exception as exc:
            errcode = -1
            errmsg = f"{type(exc).__name__}: {str(exc)[:160]}"
        finally:
            try:
                if resp is not None:
                    resp.close()
            except Exception:
                pass
            try:
                if sess is not None:
                    sess.close()
            except Exception:
                pass

        rec = self._record_history(cfg, category, title, markdown, ok, errcode, errmsg, mobiles, use_at_all, extra_secrets)
        res = {"ok": ok, "errcode": errcode, "errmsg": self._sanitize(errmsg, cfg, extra_secrets), "id": rec["id"]}
        self.last_result = res
        if ok:
            self.log(f"钉钉推送成功[{category}]")
        else:
            self.log(f"钉钉推送失败[{category}]: errcode={errcode} {res['errmsg']}")
        return res

    # ---------------- 失败合并队列 ----------------

    def _failure_enabled(self, category: str, cfg: dict) -> bool:
        c = str(category or "").lower()
        if "pull" in c or "拉流" in c:
            return bool(cfg.get("fail_pull_enabled"))
        if "up" in c or "upload" in c or "上传" in c:
            return bool(cfg.get("fail_upload_enabled"))
        if "verif" in c or "校验" in c or "merge" in c:
            return bool(cfg.get("fail_verify_enabled"))
        return True

    @staticmethod
    def _failure_label(category: str) -> str:
        c = str(category or "").lower()
        if "pull" in c:
            return "拉流失败"
        if "up" in c or "upload" in c:
            return "上传失败"
        if "verif" in c:
            return "云端校验失败"
        return str(category or "异常")

    def notify_failure(self, category: str, camera_name: str, slice_label: str, reason: str, local_path: str = "",
                       mac: str = "", start: int = 0, end: int = 0, day: str = "") -> bool:
        cfg = self.get_config()
        if not self._failure_enabled(category, cfg):
            return False
        if not cfg.get("enabled"):
            return False
        ev = {
            "ts": float(self._clock()),
            "category": str(category or "fail"),
            "camera_name": str(camera_name or ""),
            "slice_label": str(slice_label or ""),
            "reason": self._sanitize(reason, cfg)[:500],
            "local_path": str(local_path or ""),
            "mac": str(mac or ""),
            "start": int(start or 0),
            "end": int(end or 0),
            "day": str(day or ""),
        }
        with self._lock:
            self._fail_buffer.append(ev)
            ready = len(self._fail_buffer) >= int(cfg.get("fail_threshold") or 2)
            if not ready and self._fail_buffer:
                window = max(1, int(cfg.get("fail_merge_minutes") or 5)) * 60.0
                ready = (ev["ts"] - float(self._fail_buffer[0]["ts"])) >= window
        if ready:
            self.flush_failures(force=False)
        return True

    def flush_failures(self, force: bool = False) -> bool:
        with self._lock:
            cfg = self.get_config()
            buf = list(self._fail_buffer)
            if not buf:
                return False
            if not force:
                window = max(1, int(cfg.get("fail_merge_minutes") or 5)) * 60.0
                now = float(self._clock())
                if len(buf) < int(cfg.get("fail_threshold") or 2) and (now - float(buf[0]["ts"])) < window:
                    return False
            self._fail_buffer = []
        if not cfg.get("enabled"):
            return False
        # 分组汇总成一张卡片
        lines = [f"### 监控备份失败汇总（{len(buf)} 条）", ""]
        for ev in buf[-20:]:
            ts_txt = time.strftime("%H:%M:%S", time.localtime(float(ev.get("ts") or 0)))
            label = self._failure_label(ev.get("category"))
            lines.append(
                f"- **{ts_txt}** · {self._sanitize(ev.get('camera_name'), cfg)} · "
                f"{self._sanitize(ev.get('slice_label'), cfg)} · {label}："
                f"{self._sanitize(ev.get('reason'), cfg)}"
            )
            if ev.get("local_path"):
                lines.append(f"  - 本地待补：`{self._sanitize(ev.get('local_path'), cfg)}`")
        md = "\n".join(lines)
        title = f"监控备份失败汇总（{len(buf)} 条）"
        res = self._send_markdown("fail_alert", title, md, bypass_quiet=False)
        if res.get("ok"):
            cb = self.on_failure_notified
            if callable(cb):
                try:
                    cb(list(buf))
                except Exception as exc:
                    log.warning("失败告警回调异常: %s", type(exc).__name__)
            return True
        return False

    flush_pending_failures = flush_failures
    _flush_failures = flush_failures

    # ---------------- 紧急 / 成功 / 测试 / 日报 ----------------

    @staticmethod
    def _urgent_kind(kind: str) -> tuple[str, str, str]:
        k = str(kind or "").strip().lower()
        if "auth" in k or "login" in k or "token" in k or "登录" in k:
            return "auth", "urgent_auth_enabled", "登录态过期"
        if "disk" in k or "space" in k or "磁盘" in k or "空间" in k:
            return "disk", "urgent_disk_enabled", "本地磁盘空间不足"
        if "cache" in k or "缓存" in k:
            return "cache", "urgent_cache_enabled", "缓存池占用过高"
        return k or "urgent", "", "系统紧急告警"

    def notify_urgent(self, kind: str, title: str = "", message: str = "", details: str = "") -> bool:
        cfg = self.get_config()
        key, flag, default_title = self._urgent_kind(kind)
        if flag and not cfg.get(flag):
            return False
        if not cfg.get("enabled"):
            return False
        now = float(self._clock())
        with self._lock:
            last = float(self._urgent_last.get(key) or 0.0)
            if last and (now - last) < URGENT_COOLDOWN_SEC:
                self.log(f"系统紧急告警[{key}]处于 30 分钟冷却，已跳过")
                return False
            self._urgent_last[key] = now
        t = title or default_title
        body = [f"### 【紧急】{t}", "", f"> 类型：{key}"]
        if message:
            body.append("")
            body.append(self._sanitize(message, cfg))
        if details:
            body.append("")
            body.append(self._sanitize(details, cfg))
        mobiles = _parse_mobiles(cfg.get("at_mobiles"))
        res = self._send_markdown(
            "urgent", f"【紧急】{t}", "\n".join(body),
            at_mobiles=mobiles, at_all=bool(cfg.get("at_all")),
            bypass_quiet=True,
        )
        return bool(res.get("ok"))

    def notify_success(self, kind: str, title: str = "", message: str = "") -> bool:
        cfg = self.get_config()
        k = str(kind or "").strip().lower()
        if k in ("cold_done", "cold", "冷备份完成"):
            flag, default_title = "ok_cold_done_enabled", "整日冷备份完成"
        elif k in ("recovery_done", "recovery", "崩溃续传完成"):
            flag, default_title = "ok_recovery_done_enabled", "崩溃续传全部补齐"
        elif k in ("slice_ok", "slice", "each_slice", "单片落云"):
            flag, default_title = "ok_each_slice_enabled", "单片落云成功"
        else:
            flag, default_title = "", title or "备份成功事件"
        if flag and not cfg.get(flag):
            return False
        if not cfg.get("enabled"):
            return False
        t = title or default_title
        md = f"### {t}\n\n{self._sanitize(message, cfg)}"
        res = self._send_markdown("ok_ev", t, md, bypass_quiet=False)
        return bool(res.get("ok"))

    def send_test(self, title: str = "监控备份 · 钉钉测试消息", message: str = "这是一条来自移动爱家监控备份助手的测试消息。") -> dict:
        md = f"### {title}\n\n{self._sanitize(message)}\n\n> 发送时间：{time.strftime('%Y-%m-%d %H:%M:%S')}"
        return self._send_markdown(
            "test", title, md, bypass_quiet=True, bypass_enabled=True,
        )

    send_test_message = send_test

    @staticmethod
    def render_daily_markdown(report: dict, sys_status: dict) -> tuple[str, str]:
        return render_daily_markdown(report, sys_status)

    def _daily_target_date(self, cfg: dict, explicit: Optional[str] = None) -> str:
        if explicit:
            return str(explicit)
        now = float(self._clock())
        if str(cfg.get("daily_scope") or "yesterday") == "today":
            return time.strftime("%Y-%m-%d", time.localtime(now))
        return time.strftime("%Y-%m-%d", time.localtime(now - 86400))

    def _mark_daily_sent(self, day_today: str):
        with self._lock:
            cfg = dict(self._config)
            cfg["last_daily_sent_day"] = str(day_today or "")
            try:
                self._atomic_write_json(self.config_file, cfg)
            except Exception as exc:
                log.warning("保存日报发送日期失败: %s", type(exc).__name__)
            self._config = cfg

    def send_daily(self, date_str: Optional[str] = None, manual: bool = False) -> bool:
        cfg = self.get_config()
        if not manual:
            if not cfg.get("enabled") or not cfg.get("daily_enabled"):
                return False
        report_date = self._daily_target_date(cfg, date_str)
        report = {}
        if callable(self.report_provider):
            try:
                report = self.report_provider(report_date) or {}
            except Exception as exc:
                self.log(f"生成钉钉日报数据失败: {type(exc).__name__}")
                return False
        else:
            report = {"date": report_date, "kpi": {}, "per_camera": [], "records": []}
        sys_status = {}
        if callable(self.sys_status_provider):
            try:
                sys_status = self.sys_status_provider() or {}
            except Exception as exc:
                self.log(f"获取系统状态失败: {type(exc).__name__}")
                sys_status = {}
        report = dict(report or {})
        if not cfg.get("daily_include_cameras", True):
            report["per_camera"] = []
        if not cfg.get("daily_include_failures", True):
            report["records"] = [
                r for r in (report.get("records") or [])
                if str((r or {}).get("status") or "") not in ("pull_fail", "up_fail", "fail")
            ]
        if not cfg.get("daily_include_system", True):
            sys_status = {}
        title, md = render_daily_markdown(report, sys_status)
        res = self._send_markdown(
            "daily", title, md, bypass_quiet=bool(manual), bypass_enabled=bool(manual),
            extra_secrets=self._secrets(cfg),
        )
        if res.get("ok"):
            today_str = time.strftime("%Y-%m-%d", time.localtime(float(self._clock())))
            self._mark_daily_sent(today_str)
            return True
        return False

    push_daily = send_daily

    def check_daily(self, now: Optional[float] = None, force: bool = False) -> bool:
        cfg = self.get_config()
        if not cfg.get("enabled") or not cfg.get("daily_enabled"):
            return False
        ts = float(self._clock() if now is None else now)
        lt = time.localtime(ts)
        due = bool(lt.tm_hour == int(cfg.get("daily_hour", 8)) and lt.tm_min == int(cfg.get("daily_minute", 30)))
        if not due and not force:
            return False
        today = time.strftime("%Y-%m-%d", lt)
        if str(cfg.get("last_daily_sent_day") or "") == today:
            return False
        return self.send_daily(manual=False)

    # ---------------- 调度线程 ----------------

    def start(self):
        with self._lock:
            if self._started:
                return
            if self._stop_event.is_set():
                self._stop_event = threading.Event()
            self._started = True
            self._thread = threading.Thread(target=self._loop, daemon=True, name="dingtalk-scheduler")
            self._thread.start()

    def stop(self):
        self._stop_event.set()
        th = self._thread
        if th is not None and th.is_alive() and th is not threading.current_thread():
            try:
                th.join(timeout=2.0)
            except Exception:
                pass
        with self._lock:
            self._started = False
            self._thread = None

    def _tick(self):
        try:
            self.flush_failures(force=False)
        except Exception:
            pass
        try:
            self.check_daily()
        except Exception:
            pass

    def _loop(self):
        while not self._stop_event.wait(20.0):
            self._tick()

    def status(self) -> dict:
        cfg = self.get_config()
        now = float(self._clock())
        with self._lock:
            while self._rate_ts and now - self._rate_ts[0] >= RATE_WINDOW_SEC:
                self._rate_ts.popleft()
            rate_count = len(self._rate_ts)
            pending = len(self._fail_buffer)
        return {
            "enabled": bool(cfg.get("enabled")),
            "in_quiet": self._in_quiet(now, cfg),
            "quiet_enabled": bool(cfg.get("quiet_enabled")),
            "rate_count": rate_count,
            "rate_limit": RATE_LIMIT_PER_MIN,
            "pending_failures": pending,
            "last_daily_sent_day": cfg.get("last_daily_sent_day") or "",
            "last_result": dict(self.last_result or {}),
        }


def render_daily_markdown(report: dict, sys_status: dict) -> tuple[str, str]:
    """日报 Markdown 模板（UI 预览与真实推送共用）。返回 (title, markdown)。"""
    report = report or {}
    sys_status = sys_status or {}
    date = str(report.get("date") or time.strftime("%Y-%m-%d"))
    title = f"监控备份日报 {date}"
    kpi = report.get("kpi") or {}
    lines = [f"### {title}", "", f"> 统计日期：{date}"]
    lines += [
        "",
        "#### 核心指标",
        f"- 应传切片：{int(kpi.get('expected') or 0)}",
        f"- 正常落云：{int(kpi.get('ok') or 0)}",
        f"- 续传 / 补传成功：{int(kpi.get('recovered') or 0)}",
        f"- 缓存待传 / 进行中：{int(kpi.get('pending') or 0)}",
        f"- 失败待补：{int(kpi.get('total_fail') or 0)}"
        f"（拉流 {int(kpi.get('pull_fail') or 0)} / 上传 {int(kpi.get('up_fail') or 0)}）",
        f"- 归档总流量：{int(kpi.get('total_bytes') or 0) / 1048576.0:.1f} MB",
        f"- 摄像头数量：{int(kpi.get('cameras_count') or 0)}",
    ]
    per_cam = report.get("per_camera") or []
    if per_cam:
        lines += [
            "",
            "#### 摄像头概览",
            "| 摄像头 | 应传 | 正常 | 补传 | 待传 | 失败 | 完成率 |",
            "|---|---:|---:|---:|---:|---:|---:|",
        ]
        for c in per_cam[:20]:
            lines.append(
                f"| {sanitize_log_text(str(c.get('name') or c.get('mac') or '-'))} | "
                f"{int(c.get('expected') or 0)} | {int(c.get('ok') or 0)} | "
                f"{int(c.get('recovered') or 0)} | {int(c.get('pending') or 0)} | "
                f"{int(c.get('fail') or 0)} | {float(c.get('rate_pct') or 0):.1f}% |"
            )
    records = report.get("records") or []
    fails = [r for r in records if str(r.get("status") or "") in ("pull_fail", "up_fail", "fail")]
    if fails:
        lines += ["", f"#### 失败与异常（{len(fails)} 条）"]
        for r in fails[:12]:
            reason = sanitize_log_text(str(r.get("err") or ""))[:160]
            lines.append(
                f"- {sanitize_log_text(str(r.get('name') or r.get('mac') or '-'))} "
                f"{sanitize_log_text(str(r.get('slice') or r.get('time_str') or '-'))}："
                f"{sanitize_log_text(str(r.get('status') or 'fail'))} {reason}"
            )
        if len(fails) > 12:
            lines.append(f"- …其余 {len(fails) - 12} 条请到软件「上传记录」查看")
    if sys_status:
        lines += ["", "#### 系统状态"]
        if "disk_free_gb" in sys_status:
            lines.append(f"- 磁盘剩余：{float(sys_status.get('disk_free_gb') or 0):.1f} GB")
        if "cache_used_gb" in sys_status:
            lines.append(
                f"- 本地缓存：{float(sys_status.get('cache_used_gb') or 0):.2f} GB"
                + (f" / {sys_status.get('cache_max_gb')} GB" if sys_status.get("cache_max_gb") else "")
            )
        if "pending_tasks" in sys_status:
            lines.append(f"- 待传 / 失败待补：{int(sys_status.get('pending_tasks') or 0)} 个")
        if "auth_ok" in sys_status:
            lines.append(f"- 登录状态：{'正常' if sys_status.get('auth_ok') else '异常 / 需重新登录'}")
    lines += ["", "> 本消息由移动爱家监控备份助手自动生成，敏感信息已脱敏。"]
    return title, "\n".join(lines)


__all__ = [
    "DingTalkNotifier",
    "DEFAULT_CONFIG",
    "render_daily_markdown",
    "sign_webhook_url",
    "HISTORY_MAX_BYTES",
    "HISTORY_KEEP",
    "RATE_LIMIT_PER_MIN",
]
