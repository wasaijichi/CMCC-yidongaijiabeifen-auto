# -*- coding: utf-8 -*-
"""移动爱家监控备份助手 —— 现代化 PySide6 (Qt 6) Windows 11 Fluent 桌面主程序。

核心特性：
1. 移动云盘直传文件管理：目录浏览、批量文件/文件夹直传上传（SHA256 秒传 + 100MB/512MB 分片断点续传）、
   Range 断点下载、新建/重命名/移入回收站，全程无需挂载盘。
2. 移动爱家监控视频自动直传备份（针对 3 天精确到秒过期深度优化）：
   - 录完默认 10 分钟即刻抓取（确保爱家云端已完全生成落盘，仍留足 ~71.8 小时缓冲）；
   - 两级解耦流水线：先抢救拉流转封装 MP4 落入本地防崩溃缓存池（pending_uploads/，默认上限 10GB），
     独立直传线程分片上传，仅拿到云盘 fileId 确认落云后才删本地缓存；
   - 软件崩溃/断电重启自动扫描缓存与续传账本，免重下、免重传已完成分片。
3. 可选 WinFsp 本地磁盘挂载：保留为独立页签，按需懒加载。
"""
from __future__ import annotations

import gc
import hashlib
import io
import logging
import os
import queue
import subprocess
import sys
import threading
import time
from logging.handlers import RotatingFileHandler
from typing import Callable, Optional

from PySide6.QtCore import QObject, QSize, Qt, QTimer, Signal
from PySide6.QtGui import QAction, QColor, QFont, QIcon, QPainter, QPainterPath, QPen, QPixmap
from PySide6.QtWidgets import (
    QApplication,
    QCheckBox,
    QComboBox,
    QDialog,
    QDoubleSpinBox,
    QFileDialog,
    QFormLayout,
    QFrame,
    QGraphicsDropShadowEffect,
    QGroupBox,
    QHBoxLayout,
    QHeaderView,
    QInputDialog,
    QLabel,
    QLineEdit,
    QListWidget,
    QListWidgetItem,
    QMainWindow,
    QMenu,
    QMessageBox,
    QPlainTextEdit,
    QProgressBar,
    QPushButton,
    QRadioButton,
    QScrollArea,
    QSpinBox,
    QStackedWidget,
    QSystemTrayIcon,
    QTableWidget,
    QTableWidgetItem,
    QTabWidget,
    QToolTip,
    QVBoxLayout,
    QWidget,
)

import token_store
import web_login
from dingtalk_notifier import DingTalkNotifier, render_daily_markdown
from camera_backup import (
    DEFAULT_CONFIG as BACKUP_DEFAULT_CONFIG,
    CameraBackupManager,
    find_ffmpeg,
    recommend_cache_and_concurrency,
)
from direct_transfer import (
    DirectTransferEngine,
    MonthlyStats,
    TransferBoard,
)
from providers import PROVIDER_139
from sf_icons import make_apple_brand_pixmap, sf_icon, sf_pixmap
from ydkj_core import YdkjAccountPool, YdkjClient
from yun139_client import Yun139Client, parse_web_cookie, sanitize_log_text

try:
    import qrcode
except ImportError:
    qrcode = None

APP_NAME = "移动爱家监控备份助手"
APP_VERSION = "1.0.8"
GITHUB_REPO_URL = "https://github.com/wasaijichi/CMCC-yidongaijiabeifen-auto"
GITHUB_AUTHOR = "Wasaijichi"
AVAILABLE_DRIVES = [chr(c) for c in range(ord("M"), ord("Z") + 1)]
QR_TTL = 60

# ---------- 数据、缓存与日志（默认固定在软件当前目录 data/） ----------
DATA_DIR = token_store.APP_DIR
LOG_DIR = DATA_DIR / "logs"
for _d in (DATA_DIR, LOG_DIR, DATA_DIR / "pending_uploads", DATA_DIR / "archive_tmp", DATA_DIR / "failed_uploads"):
    _d.mkdir(parents=True, exist_ok=True)
_UI_LOG_QUEUE: queue.Queue = queue.Queue(maxsize=1000)


class _QueueLogHandler(logging.Handler):
    def emit(self, record):
        try:
            msg = self.format(record)
            # 队列满时安全丢弃最旧一条且绝不阻塞工作线程
            while _UI_LOG_QUEUE.full():
                try:
                    _UI_LOG_QUEUE.get_nowait()
                except queue.Empty:
                    break
            try:
                _UI_LOG_QUEUE.put_nowait(msg)
            except queue.Full:
                pass
        except Exception:
            pass


_log_handlers: list[logging.Handler] = [
    RotatingFileHandler(LOG_DIR / "app.log", maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8"),
    _QueueLogHandler(),
]
if sys.stderr is not None:
    _log_handlers.append(logging.StreamHandler())
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
    handlers=_log_handlers,
)
log = logging.getLogger("app")


# ---------- Apple macOS Sequoia 风格全局样式表 ----------
FLUENT_QSS = """
* {
    font-family: "PingFang SC", "SF Pro Display", "Microsoft YaHei UI", "Segoe UI", sans-serif;
    outline: none;
}
QMainWindow, QDialog {
    background-color: #F5F5F7;
    color: #1D1D1F;
}
QWidget#Sidebar {
    background-color: #EBEBED;
    border-right: 1px solid #DFDFE4;
}
QFrame#Card {
    background-color: #FFFFFF;
    border: 1px solid #E5E5EA;
    border-radius: 12px;
}
QFrame#InfoBanner {
    background-color: #F2F8FF;
    border: 1px solid #D6E8FF;
    border-radius: 10px;
}
QFrame#CacheBanner {
    background-color: #FFFFFF;
    border: 1px solid #E5E5EA;
    border-radius: 10px;
}
QFrame#AlertBanner {
    background-color: #FFF5F5;
    border: 1px solid #FFD6D6;
    border-radius: 10px;
}
QFrame#SpeedCard {
    background-color: #FFFFFF;
    border: 1px solid #E0E0E5;
    border-radius: 10px;
}
QPushButton#NavBtn {
    text-align: left;
    padding: 8px 11px;
    border: none;
    border-radius: 8px;
    font-size: 13px;
    font-weight: 500;
    color: #3A3A3C;
    background-color: transparent;
}
QPushButton#NavBtn:hover {
    background-color: rgba(0, 0, 0, 0.045);
    color: #1D1D1F;
}
QPushButton#NavBtn[active="true"] {
    background-color: rgba(0, 122, 255, 0.12);
    color: #0066D6;
    font-weight: 600;
}
QPushButton {
    background-color: #FFFFFF;
    color: #1D1D1F;
    border: 1px solid #D2D2D7;
    border-radius: 7px;
    padding: 6px 13px;
    font-size: 12px;
    font-weight: 500;
}
QPushButton:hover {
    background-color: #F5F5F7;
    border-color: #C7C7CC;
}
QPushButton:pressed {
    background-color: #E8E8ED;
}
QPushButton:disabled {
    background-color: #F5F5F7;
    color: #AEAEB2;
    border-color: #E5E5EA;
}
QPushButton::menu-indicator {
    width: 10px;
    subcontrol-position: right center;
    right: 6px;
}
QPushButton[variant="primary"] {
    background-color: #007AFF;
    color: #FFFFFF;
    border: none;
    font-weight: 600;
}
QPushButton[variant="primary"]:hover {
    background-color: #0066D6;
}
QPushButton[variant="primary"]:pressed {
    background-color: #0055B3;
}
QPushButton[variant="soft"] {
    background-color: #EBF3FF;
    color: #007AFF;
    border: none;
    font-weight: 600;
}
QPushButton[variant="soft"]:hover {
    background-color: #DCEBFF;
}
QPushButton[variant="warn"] {
    background-color: #FFF4E5;
    color: #C93400;
    border: 1px solid #FFD8A8;
    font-weight: 600;
}
QPushButton[variant="warn"]:hover {
    background-color: #FFEAD0;
}
QPushButton[variant="success"] {
    background-color: #EAF9EE;
    color: #248A3D;
    border: 1px solid #B7EBC6;
    font-weight: 600;
}
QPushButton[variant="success"]:hover {
    background-color: #DCF5E3;
}
QPushButton[variant="danger"] {
    background-color: #FFF2F2;
    color: #D70015;
    border: 1px solid #FFD1D1;
    font-weight: 600;
}
QPushButton[variant="danger"]:hover {
    background-color: #FFE4E4;
}
QMenu {
    background-color: #FFFFFF;
    border: 1px solid #D8D8DD;
    border-radius: 9px;
    padding: 5px;
}
QMenu::item {
    padding: 6px 22px 6px 12px;
    border-radius: 6px;
    font-size: 12px;
    color: #1D1D1F;
}
QMenu::item:selected {
    background-color: #007AFF;
    color: #FFFFFF;
}
QMenu::separator {
    height: 1px;
    background: #EBEBF0;
    margin: 4px 8px;
}
QGroupBox {
    background-color: #FAFAFC;
    border: 1px solid #E5E5EA;
    border-radius: 10px;
    margin-top: 10px;
    padding-top: 10px;
    font-size: 12px;
    font-weight: 600;
    color: #1D1D1F;
}
QGroupBox::title {
    subcontrol-origin: margin;
    left: 12px;
    padding: 0 6px;
    color: #6E6E73;
}
QGroupBox:disabled {
    color: #AEAEB2;
    background-color: #F5F5F7;
}
QLineEdit, QComboBox, QSpinBox, QDoubleSpinBox {
    background-color: #FFFFFF;
    color: #1D1D1F;
    border: 1px solid #D2D2D7;
    border-radius: 7px;
    padding: 5px 10px;
    font-size: 12px;
    min-height: 18px;
}
QLineEdit:focus, QComboBox:focus, QSpinBox:focus, QDoubleSpinBox:focus {
    border: 1.5px solid #007AFF;
}
QComboBox::drop-down {
    border: none;
    width: 22px;
}
QComboBox QAbstractItemView {
    background-color: #FFFFFF;
    border: 1px solid #D2D2D7;
    border-radius: 8px;
    selection-background-color: #007AFF;
    selection-color: #FFFFFF;
    padding: 4px;
}
QTabWidget::pane {
    border: 1px solid #E5E5EA;
    border-radius: 12px;
    background-color: #FFFFFF;
    top: 4px;
}
QTabBar::tab {
    background-color: transparent;
    color: #6E6E73;
    padding: 6px 15px;
    margin-right: 4px;
    border-radius: 7px;
    font-size: 12px;
    font-weight: 500;
}
QTabBar::tab:hover {
    background-color: rgba(0, 0, 0, 0.045);
    color: #1D1D1F;
}
QTabBar::tab:selected {
    background-color: #FFFFFF;
    color: #007AFF;
    border: 1px solid #DFDFE4;
    font-weight: 600;
}
QTableWidget {
    background-color: #FFFFFF;
    border: none;
    gridline-color: transparent;
    font-size: 12px;
    color: #1D1D1F;
    selection-background-color: #EBF3FF;
    selection-color: #007AFF;
}
QTableWidget::item {
    padding: 6px 10px;
    border-bottom: 1px solid #F2F2F5;
}
QTableWidget::item:selected {
    background-color: #EBF3FF;
    color: #007AFF;
}
QHeaderView::section {
    background-color: #FAFAFC;
    color: #6E6E73;
    padding: 8px 10px;
    border: none;
    border-bottom: 1px solid #E5E5EA;
    font-size: 11px;
    font-weight: 600;
}
QProgressBar {
    background-color: #E5E5EA;
    border: none;
    border-radius: 3px;
    height: 6px;
    text-align: center;
    font-size: 10px;
    color: transparent;
}
QProgressBar::chunk {
    background-color: #007AFF;
    border-radius: 3px;
}
QProgressBar[done="true"]::chunk {
    background-color: #34C759;
}
QProgressBar[paused="true"]::chunk {
    background-color: #FF9500;
}
QProgressBar[failed="true"]::chunk {
    background-color: #FF3B30;
}
QScrollBar:vertical {
    background: transparent;
    width: 6px;
    margin: 2px;
}
QScrollBar::handle:vertical {
    background: #D1D1D6;
    border-radius: 3px;
    min-height: 28px;
}
QScrollBar::handle:vertical:hover {
    background: #AEAEB2;
}
QScrollBar::add-line:vertical, QScrollBar::sub-line:vertical,
QScrollBar::add-page:vertical, QScrollBar::sub-page:vertical {
    background: none;
    height: 0px;
}
QScrollBar:horizontal {
    background: transparent;
    height: 6px;
    margin: 2px;
}
QScrollBar::handle:horizontal {
    background: #D1D1D6;
    border-radius: 3px;
    min-width: 28px;
}
QScrollBar::add-line:horizontal, QScrollBar::sub-line:horizontal {
    width: 0px;
}
QPlainTextEdit#LogBox {
    background-color: #FAFAFC;
    color: #1D1D1F;
    border: 1px solid #E5E5EA;
    border-radius: 9px;
    padding: 10px;
    font-family: "SF Mono", "Cascadia Mono", "Consolas", monospace;
    font-size: 11px;
}
QRadioButton, QCheckBox {
    color: #1D1D1F;
    font-size: 12px;
    spacing: 6px;
}
"""


# ---------- 辅助函数 ----------

def fmt_bytes(n: float) -> str:
    val = float(n or 0)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if val < 1024 or unit == "TB":
            return f"{val:.0f} {unit}" if unit == "B" else f"{val:.1f} {unit}"
        val /= 1024.0
    return f"{val:.1f} TB"


def fmt_speed(n: float) -> str:
    return fmt_bytes(n) + "/s" if (n and n > 0) else "-"


def fmt_eta(seconds: float) -> str:
    if not seconds or seconds <= 0:
        return "-"
    s = int(seconds)
    if s < 60:
        return f"{s}秒"
    m, s = divmod(s, 60)
    if m < 60:
        return f"{m}分{s:02d}秒"
    h, m = divmod(m, 60)
    return f"{h}时{m:02d}分"


def fmt_ts_str(ts) -> str:
    if not ts:
        return "-"
    if isinstance(ts, str):
        return ts[:19].replace("T", " ")
    try:
        v = float(ts)
        if v > 1e12:
            v /= 1000.0
        return time.strftime("%Y-%m-%d %H:%M", time.localtime(v))
    except Exception:
        return "-"


def logical_drives() -> set[str]:
    if os.name != "nt":
        return set()
    try:
        import ctypes

        mask = ctypes.windll.kernel32.GetLogicalDrives()
        return {chr(ord("A") + i) for i in range(26) if mask & (1 << i)}
    except Exception:
        return set()


# ---------- 云电脑专项：防休眠 / 随系统登录自启 ----------

_ES_CONTINUOUS = 0x80000000
_ES_SYSTEM_REQUIRED = 0x00000001
_keep_awake_active = False


def _set_system_awake(enabled: bool) -> bool:
    """安全设置 Win32 防系统睡眠（不干扰熄屏/锁屏；非 Windows 或异常静默忽略）。"""
    global _keep_awake_active
    if os.name != "nt":
        _keep_awake_active = False
        return False
    try:
        import ctypes

        flags = (_ES_CONTINUOUS | _ES_SYSTEM_REQUIRED) if enabled else _ES_CONTINUOUS
        ctypes.windll.kernel32.SetThreadExecutionState(flags)
        _keep_awake_active = bool(enabled)
        return True
    except Exception:
        return False


_AUTOSTART_RUN_KEY = r"Software\Microsoft\Windows\CurrentVersion\Run"
_AUTOSTART_VALUE_NAME = "CMCCMonitorBackup"


def _autostart_command() -> str:
    if getattr(sys, "frozen", False):
        return f'"{sys.executable}"'
    py = sys.executable
    pyw = os.path.join(os.path.dirname(py), "pythonw.exe")
    if os.path.isfile(pyw):
        py = pyw
    return f'"{py}" "{os.path.abspath(__file__)}"'


def get_autostart_enabled() -> bool:
    if os.name != "nt":
        return False
    try:
        import winreg

        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, _AUTOSTART_RUN_KEY, 0, winreg.KEY_READ) as k:
            val, _ = winreg.QueryValueEx(k, _AUTOSTART_VALUE_NAME)
            return bool(val)
    except Exception:
        return False


def set_autostart_enabled(enabled: bool) -> tuple[bool, str]:
    """仅写当前用户 HKCU Run 键值（不写系统级服务），失败返回 (False, 错误信息)。"""
    if os.name != "nt":
        return False, "仅支持 Windows"
    try:
        import winreg

        with winreg.OpenKey(
            winreg.HKEY_CURRENT_USER, _AUTOSTART_RUN_KEY, 0, winreg.KEY_SET_VALUE
        ) as k:
            if enabled:
                winreg.SetValueEx(k, _AUTOSTART_VALUE_NAME, 0, winreg.REG_SZ, _autostart_command())
            else:
                try:
                    winreg.DeleteValue(k, _AUTOSTART_VALUE_NAME)
                except FileNotFoundError:
                    pass
        return True, ""
    except Exception as exc:
        return False, str(exc)


def check_winfsp_installed() -> bool:
    if os.name != "nt":
        return False
    try:
        import winreg

        for sub in (r"SOFTWARE\WOW6432Node\WinFsp", r"SOFTWARE\WinFsp"):
            try:
                with winreg.OpenKey(
                    winreg.HKEY_LOCAL_MACHINE, sub, 0, winreg.KEY_READ | winreg.KEY_WOW64_32KEY
                ) as k:
                    v, _ = winreg.QueryValueEx(k, "InstallDir")
                    if v:
                        return True
            except OSError:
                continue
    except Exception:
        pass
    return False


class InstanceGuard:
    """Windows 单实例锁：重复启动时唤醒已有窗口。"""

    def __init__(self, key: str):
        self.already_running = False
        self._k32 = None
        self._mutex = None
        self._event = None
        if os.name != "nt":
            return
        try:
            import ctypes

            self._k32 = ctypes.windll.kernel32
            self._mutex = self._k32.CreateMutexW(None, False, f"Local\\CMCCBackup-{key}")
            self.already_running = self._k32.GetLastError() == 183
            self._event = self._k32.CreateEventW(None, False, False, f"Local\\CMCCBackup-show-{key}")
        except Exception:
            pass

    def notify_existing(self):
        if self._k32 and self._event:
            try:
                self._k32.SetEvent(self._event)
            except Exception:
                pass

    def consume_show_request(self) -> bool:
        if self._k32 and self._event:
            try:
                return self._k32.WaitForSingleObject(self._event, 0) == 0
            except Exception:
                return False
        return False


def _asset_path(name: str) -> str:
    base = getattr(sys, "_MEIPASS", None) or os.path.dirname(os.path.abspath(__file__))
    cand = os.path.join(base, "assets", name)
    if os.path.exists(cand):
        return cand
    return os.path.join(base, name)


def _make_qr_pixmap(url: str, size: int = 216) -> Optional[QPixmap]:
    if qrcode is None:
        return None
    qr = qrcode.QRCode(error_correction=qrcode.constants.ERROR_CORRECT_H, box_size=6, border=2)
    qr.add_data(url)
    qr.make(fit=True)
    img = qr.make_image(fill_color="#1D1D1F", back_color="white")
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    pm = QPixmap()
    pm.loadFromData(buf.getvalue(), "PNG")
    return pm.scaled(size, size, Qt.KeepAspectRatio, Qt.SmoothTransformation)


def _apply_card_shadow(widget: QWidget):
    eff = QGraphicsDropShadowEffect(widget)
    eff.setBlurRadius(16)
    eff.setOffset(0, 2)
    eff.setColor(QColor(0, 0, 0, 11))
    widget.setGraphicsEffect(eff)


def _make_card(parent=None) -> QFrame:
    card = QFrame(parent)
    card.setObjectName("Card")
    _apply_card_shadow(card)
    return card


def _step_header(num: str, title: str) -> QHBoxLayout:
    """Apple 风格极简数字微标 + 清晰深灰标题行。"""
    row = QHBoxLayout()
    row.setSpacing(7)
    badge = QLabel(num)
    badge.setFixedSize(19, 19)
    badge.setAlignment(Qt.AlignCenter)
    badge.setStyleSheet(
        "background:#EBF3FF; color:#007AFF; border-radius:9px; font-size:11px; font-weight:700;"
    )
    lbl = QLabel(title)
    lbl.setStyleSheet("font-size:13px; font-weight:600; color:#1D1D1F;")
    row.addWidget(badge)
    row.addWidget(lbl)
    row.addStretch()
    return row


class MiniTrafficSparkline(QWidget):
    """左下角 60 秒 Apple 配色三通道实时流量波形图：
    - 蓝线(#007AFF): 移动云盘上行
    - 青线(#30B0C7): 移动云盘下行
    - 橙线(#FF9500): 移动爱家拉流下行
    """

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setFixedHeight(44)
        self._history: list[tuple[float, float, float]] = [(0.0, 0.0, 0.0)] * 60

    def set_history(self, hist: list[tuple[float, float, float]]):
        new_hist = hist[-60:] if hist else [(0.0, 0.0, 0.0)] * 60
        if new_hist == self._history:
            return  # 数据完全无变化时跳过重绘，降低云电脑无 GPU 软件渲染开销
        self._history = new_hist
        self.update()

    def paintEvent(self, _event):
        if not self.isVisible():
            return
        p = QPainter(self)
        p.setRenderHint(QPainter.Antialiasing, True)
        w = self.width()
        h = self.height()
        p.setPen(QPen(QColor("#ECECF0"), 1))
        p.setBrush(QColor("#FAFAFC"))
        p.drawRoundedRect(0, 0, w - 1, h - 1, 7, 7)

        p.setPen(QPen(QColor("#E8E8ED"), 1, Qt.DashLine))
        p.drawLine(5, h // 2, w - 5, h // 2)

        pts = self._history
        n = len(pts)
        if n < 2:
            return
        peak = max(128 * 1024.0, max((max(a, b, c) for a, b, c in pts), default=0.0) * 1.15)
        pad_x = 5.0
        pad_y = 6.0
        usable_w = max(1.0, w - pad_x * 2)
        usable_h = max(1.0, h - pad_y * 2)

        series = (
            (0, QColor("#007AFF")),  # 云盘上行
            (1, QColor("#30B0C7")),  # 云盘下行
            (2, QColor("#FF9500")),  # 爱家拉流
        )
        for idx, col in series:
            path = QPainterPath()
            for i, row in enumerate(pts):
                x = pad_x + (i / float(n - 1)) * usable_w
                v = max(0.0, float(row[idx]))
                y = h - pad_y - min(1.0, v / peak) * usable_h
                if i == 0:
                    path.moveTo(x, y)
                else:
                    path.lineTo(x, y)
            p.setPen(QPen(col, 1.5, Qt.SolidLine, Qt.RoundCap, Qt.RoundJoin))
            p.setBrush(Qt.NoBrush)
            p.drawPath(path)

        p.setPen(QColor("#6E6E73"))
        f = p.font()
        f.setPointSize(7)
        p.setFont(f)
        p.drawText(w - 60, 11, fmt_speed(peak))


_VARIANT_ICON_COLOR = {
    "primary": "#FFFFFF",
    "soft": "#007AFF",
    "warn": "#C93400",
    "success": "#248A3D",
    "danger": "#D70015",
    "": "#3A3A3C",
}


def _btn(text: str, variant: str = "", slot=None, icon_name: str = "") -> QPushButton:
    b = QPushButton(text)
    if variant:
        b.setProperty("variant", variant)
    if icon_name:
        ic_col = _VARIANT_ICON_COLOR.get(variant, "#3A3A3C")
        b.setIcon(sf_icon(icon_name, color=ic_col, size=14))
        b.setIconSize(QSize(14, 14))
    b.setCursor(Qt.PointingHandCursor)
    if slot:
        b.clicked.connect(slot)
    return b


def _style_table(
    tbl: QTableWidget,
    headers: list[str],
    stretch_cols: tuple[int, ...] = (0,),
    center_cols: tuple[int, ...] = (),
):
    tbl.setColumnCount(len(headers))
    tbl.setHorizontalHeaderLabels(headers)
    tbl.verticalHeader().setVisible(False)
    tbl.verticalHeader().setDefaultSectionSize(40)
    tbl.setShowGrid(False)
    tbl.setSelectionBehavior(QTableWidget.SelectRows)
    tbl.setEditTriggers(QTableWidget.NoEditTriggers)
    tbl.setFocusPolicy(Qt.NoFocus)
    hh = tbl.horizontalHeader()
    hh.setHighlightSections(False)
    hh.setDefaultAlignment(Qt.AlignLeft | Qt.AlignVCenter)
    for i in range(len(headers)):
        hh.setSectionResizeMode(i, QHeaderView.Stretch if i in stretch_cols else QHeaderView.ResizeToContents)
    for i in center_cols:
        it = tbl.horizontalHeaderItem(i)
        if it is not None:
            it.setTextAlignment(Qt.AlignCenter)


class _UiBridge(QObject):
    """线程安全 UI 调度桥：任意后台线程通过信号把回调投递到 Qt 主线程。"""

    invoke = Signal(object)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.invoke.connect(lambda fn: fn())

    def call(self, fn: Callable[[], None]):
        self.invoke.emit(fn)


# ---------- 弹窗 1：移动云盘多方式登录 ----------

class Cloud139LoginDialog(QDialog):
    def __init__(self, parent, on_success):
        super().__init__(parent)
        self.on_success = on_success
        self.bridge = _UiBridge(self)
        self.setWindowTitle("登录中国移动云盘账号")
        self.setFixedSize(440, 480)
        self._stop = False
        self._completed = False
        self._done_lock = threading.Lock()
        self._session_id = ""
        self._qr_created = 0.0

        import requests

        self._helper = Yun139Client.__new__(Yun139Client)
        self._helper._session = requests.Session()
        self._helper._session.trust_env = False
        self._helper._session.headers["User-Agent"] = Yun139Client.UA

        lay = QVBoxLayout(self)
        lay.setContentsMargins(18, 16, 18, 16)

        tabs = QTabWidget()
        lay.addWidget(tabs)

        # Tab 1: 二维码扫码
        w_qr = QWidget()
        l_qr = QVBoxLayout(w_qr)
        l_qr.setAlignment(Qt.AlignCenter)
        l_qr.setSpacing(10)
        t_qr = QLabel("打开「中国移动云盘」APP 扫一扫登录")
        t_qr.setStyleSheet("font-size:14px; font-weight:700; color:#1D1D1F;")
        t_qr.setAlignment(Qt.AlignCenter)
        l_qr.addWidget(t_qr)
        self.lbl_qr = QLabel("正在生成二维码...")
        self.lbl_qr.setFixedSize(230, 230)
        self.lbl_qr.setAlignment(Qt.AlignCenter)
        self.lbl_qr.setStyleSheet("background:#F5F5F7; border:1px solid #E5E5EA; border-radius:12px;")
        l_qr.addWidget(self.lbl_qr, alignment=Qt.AlignCenter)
        self.lbl_qr_st = QLabel("请扫码并在手机端确认授权")
        self.lbl_qr_st.setStyleSheet("color:#6E6E73; font-size:12px;")
        self.lbl_qr_st.setAlignment(Qt.AlignCenter)
        l_qr.addWidget(self.lbl_qr_st)
        l_qr.addWidget(_btn("刷新二维码", "soft", self._refresh_qr, "refresh"), alignment=Qt.AlignCenter)
        tabs.addTab(w_qr, "APP 扫码登录")

        # Tab 2: 短信验证码
        w_sms = QWidget()
        l_sms = QVBoxLayout(w_sms)
        l_sms.setContentsMargins(24, 24, 24, 24)
        l_sms.setSpacing(12)
        l_sms.addWidget(QLabel("手机号码"))
        self.ed_phone = QLineEdit()
        self.ed_phone.setPlaceholderText("请输入 11 位中国移动云盘手机号")
        l_sms.addWidget(self.ed_phone)
        l_sms.addWidget(QLabel("短信验证码"))
        row_c = QHBoxLayout()
        self.ed_code = QLineEdit()
        self.ed_code.setPlaceholderText("请输入 6 位验证码")
        row_c.addWidget(self.ed_code)
        self.btn_sms = _btn("获取验证码", "soft", self._send_sms)
        row_c.addWidget(self.btn_sms)
        l_sms.addLayout(row_c)
        self.lbl_sms_st = QLabel("")
        self.lbl_sms_st.setStyleSheet("color:#6E6E73; font-size:12px;")
        l_sms.addWidget(self.lbl_sms_st)
        l_sms.addWidget(_btn("立即登录", "primary", self._do_sms_login))
        l_sms.addStretch()
        tabs.addTab(w_sms, "短信验证码")

        # Tab 3: Cookie 导入
        w_ck = QWidget()
        l_ck = QVBoxLayout(w_ck)
        l_ck.setContentsMargins(18, 16, 18, 16)
        l_ck.setSpacing(10)
        hint = QLabel("在浏览器登录 yun.139.com 后，按 F12 在控制台运行 document.cookie 并粘贴整段结果：")
        hint.setWordWrap(True)
        hint.setStyleSheet("color:#6E6E73; font-size:12px;")
        l_ck.addWidget(hint)
        self.ed_ck = QPlainTextEdit()
        self.ed_ck.setPlaceholderText("粘贴 document.cookie 或 pc:手机号:token ...")
        l_ck.addWidget(self.ed_ck)
        l_ck.addWidget(_btn("解析并验证登录", "primary", self._do_cookie_login))
        tabs.addTab(w_ck, "Cookie 导入")

        self._refresh_qr()
        threading.Thread(target=self._poll_qr_loop, daemon=True).start()

    def closeEvent(self, event):
        self._stop = True
        super().closeEvent(event)

    def _refresh_qr(self):
        sid = Yun139Client.make_qrc_session()
        did = getattr(Yun139Client, "_did", None) or os.urandom(16).hex()
        Yun139Client._did = did
        self._session_id = sid
        self._qr_created = time.time()
        url = Yun139Client.qrc_login_url(sid, did)
        pm = _make_qr_pixmap(url, 212)
        if pm is not None:
            self.lbl_qr.setPixmap(pm)
        else:
            self.lbl_qr.setText("未安装 qrcode\n请改用短信/Cookie 登录")
        self.lbl_qr_st.setText("请使用中国移动云盘 APP 扫码确认")
        self.lbl_qr_st.setStyleSheet("color:#6E6E73; font-size:12px;")

    def _poll_qr_loop(self):
        scanned = False
        while not self._stop:
            time.sleep(2.0)
            if self._stop or not self._session_id:
                continue
            if not scanned and time.time() - self._qr_created > QR_TTL:
                self.bridge.call(self._refresh_qr)
                continue
            try:
                res = self._helper.poll_qrc_login(self._session_id)
            except Exception:
                continue
            st = res.get("status")
            if st == "scanned":
                scanned = True
                self.bridge.call(
                    lambda: (
                        self.lbl_qr_st.setText("已扫码，请在手机端点击确认"),
                        self.lbl_qr_st.setStyleSheet("color:#248A3D; font-weight:600; font-size:12px;"),
                    )
                )
            elif st == "expired":
                scanned = False
                self.bridge.call(self._refresh_qr)
            elif st == "canceled":
                scanned = False
                self.bridge.call(self._refresh_qr)
            elif st == "confirmed":
                self._stop = True
                self.bridge.call(lambda r=res: self._finish(r))
                return

    def _send_sms(self):
        phone = self.ed_phone.text().strip()
        if len(phone) < 11:
            QMessageBox.warning(self, "提示", "请输入正确的 11 位手机号")
            return
        self.btn_sms.setEnabled(False)
        self.lbl_sms_st.setText("正在发送验证码...")

        def _work():
            try:
                self._helper.sms_send_code(phone)
                self.bridge.call(
                    lambda: (
                        self.lbl_sms_st.setText("验证码已发送，请查收短信"),
                        self.lbl_sms_st.setStyleSheet("color:#248A3D; font-size:12px;"),
                    )
                )
            except Exception as exc:
                self.bridge.call(
                    lambda e=exc: (
                        self.lbl_sms_st.setText(f"发送失败：{e}"),
                        self.lbl_sms_st.setStyleSheet("color:#D70015; font-size:12px;"),
                    )
                )
            finally:
                self.bridge.call(lambda: self.btn_sms.setEnabled(True))

        threading.Thread(target=_work, daemon=True).start()

    def _do_sms_login(self):
        phone = self.ed_phone.text().strip()
        code = self.ed_code.text().strip()
        if not phone or not code:
            QMessageBox.warning(self, "提示", "请输入手机号和短信验证码")
            return
        self.lbl_sms_st.setText("正在验证登录...")

        def _work():
            try:
                res = self._helper.sms_login(phone, code)
                self.bridge.call(lambda r=res: self._finish(r))
            except Exception as exc:
                self.bridge.call(
                    lambda e=exc: (
                        self.lbl_sms_st.setText(f"登录失败：{e}"),
                        self.lbl_sms_st.setStyleSheet("color:#D70015; font-size:12px;"),
                    )
                )

        threading.Thread(target=_work, daemon=True).start()

    def _do_cookie_login(self):
        raw = self.ed_ck.toPlainText().strip()
        try:
            info = parse_web_cookie(raw)
        except Exception as exc:
            QMessageBox.critical(self, "解析失败", str(exc))
            return

        def _work():
            try:
                cli = Yun139Client(info["authorization"], user_domain_id=info.get("user_domain_id"))
                cli.list_dir("/")
                self.bridge.call(lambda r=info: self._finish(r))
            except Exception as exc:
                self.bridge.call(lambda e=exc: QMessageBox.critical(self, "验证失败", f"Cookie 无效或已过期：\n{e}"))

        threading.Thread(target=_work, daemon=True).start()

    def _finish(self, res: dict):
        """主线程一次性完成回调：原子抢占 _completed，防扫码/短信/Cookie 并发重复触发。"""
        with self._done_lock:
            if self._completed:
                return False
            self._completed = True
        self._stop = True
        for attr in ("_qr_timer", "_poll_timer", "_timer"):
            tm = getattr(self, attr, None)
            if tm is not None:
                try:
                    tm.stop()
                except Exception:
                    pass
        self.accept()
        self.on_success(res)
        return True


# ---------- 弹窗 2：移动爱家摄像头扫码登录 ----------

class YdkjQrDialog(QDialog):
    def __init__(self, parent, yk, on_success):
        super().__init__(parent)
        self.yk = yk
        # 若传入多账号池，使用隔离的临时客户端扫码，绝不覆盖现有账号登录态
        self._login_cli = yk.create_login_client() if hasattr(yk, "create_login_client") else yk
        self.on_success = on_success
        self.bridge = _UiBridge(self)
        self.setWindowTitle("添加 / 登录移动爱家摄像头账号")
        self.setFixedSize(360, 410)
        self._stop = False
        self._completed = False
        self._done_lock = threading.Lock()
        self._qr_token = ""

        lay = QVBoxLayout(self)
        lay.setAlignment(Qt.AlignCenter)
        lay.setSpacing(12)
        lay.setContentsMargins(20, 20, 20, 20)
        title = QLabel("使用「中国移动 / 移动爱家」APP 扫码")
        title.setStyleSheet("font-size:14px; font-weight:700; color:#1D1D1F;")
        lay.addWidget(title, alignment=Qt.AlignCenter)

        self.lbl_qr = QLabel("正在获取二维码...")
        self.lbl_qr.setFixedSize(230, 230)
        self.lbl_qr.setAlignment(Qt.AlignCenter)
        self.lbl_qr.setStyleSheet("background:#FFFFFF; border:1px solid #E5E5EA; border-radius:12px;")
        lay.addWidget(self.lbl_qr, alignment=Qt.AlignCenter)

        self.lbl_st = QLabel("等待扫码...")
        self.lbl_st.setStyleSheet("color:#6E6E73; font-size:12px;")
        lay.addWidget(self.lbl_st, alignment=Qt.AlignCenter)
        lay.addWidget(_btn("刷新二维码", "soft", self._load_qr, "refresh"), alignment=Qt.AlignCenter)
        self._load_qr()

    def closeEvent(self, event):
        self._stop = True
        super().closeEvent(event)

    def _load_qr(self):
        self.lbl_st.setText("正在获取二维码...")

        def _work():
            try:
                url, tok = self._login_cli.query_qrcode()
                self._qr_token = tok

                def _show():
                    if self._stop:
                        return
                    pm = _make_qr_pixmap(url, 212)
                    if pm is not None:
                        self.lbl_qr.setPixmap(pm)
                    else:
                        self.lbl_qr.setText("未安装 qrcode，请改用「网页导入」")
                    self.lbl_st.setText("请扫码并在手机端点击确认登录（支持添加多个爱家账号）")

                self.bridge.call(_show)
                self._poll(tok)
            except Exception as exc:
                self.bridge.call(lambda e=exc: self.lbl_st.setText(f"获取二维码失败：{e}"))

        threading.Thread(target=_work, daemon=True).start()

    def _poll(self, tok: str):
        while not self._stop and self._qr_token == tok:
            time.sleep(2.5)
            if self._stop or self._qr_token != tok:
                return
            try:
                st, info = self._login_cli.login_by_qrcode(tok)
            except Exception as exc:
                self.bridge.call(lambda e=exc: self.lbl_st.setText(f"轮询异常：{e}"))
                continue
            if st == "success":
                self._stop = True
                self.bridge.call(lambda i=info: self._finish(i))
                return
            if st == "expired":
                self.bridge.call(lambda: self.lbl_st.setText("二维码已过期，请点击刷新"))
                return

    def _finish(self, info: Optional[dict]):
        """主线程一次性完成回调：原子抢占 _completed，保证 on_success 仅触发一次。"""
        with self._done_lock:
            if self._completed:
                return False
            self._completed = True
        self._stop = True
        for attr in ("_qr_timer", "_poll_timer", "_timer"):
            tm = getattr(self, attr, None)
            if tm is not None:
                try:
                    tm.stop()
                except Exception:
                    pass
        if hasattr(self.yk, "add_or_update_client"):
            try:
                self.yk.add_or_update_client(self._login_cli)
            except Exception as exc:
                log.warning("保存移动爱家扫码账号失败: %s", exc)
                self.lbl_st.setText(f"保存账号失败：{exc}")
                return False
        self.accept()
        self.on_success(info or {})
        return True


# ---------- 弹窗 3：监控备份与缓存策略设置 ----------

class BackupSettingsDialog(QDialog):
    """按「1. 存储与缓存 → 2. 备份模式与并发 → 3. 定时上传」顺序分组的极简设置弹窗（固定紧凑尺寸，拖动绝不跳变）。"""

    def __init__(self, parent, backup_mgr: CameraBackupManager, on_saved):
        super().__init__(parent)
        self.mgr = backup_mgr
        self.on_saved = on_saved
        self.setWindowTitle("监控备份与缓存设置")
        self.setWindowFlags(self.windowFlags() | Qt.MSWindowsFixedSizeDialogHint)
        self.setFixedSize(600, 560)
        cfg = backup_mgr.get_config()
        default_speedtest_url = str(BACKUP_DEFAULT_CONFIG.get("speedtest_url") or "")

        lay = QVBoxLayout(self)
        lay.setContentsMargins(16, 14, 16, 14)
        lay.setSpacing(10)

        tabs = QTabWidget()
        lay.addWidget(tabs, 1)

        # ---- Tab 1：1. 存储与防爆缓存（基础配置，两种模式共用） ----
        w_store = QWidget()
        ls = QVBoxLayout(w_store)
        ls.setContentsMargins(14, 14, 14, 10)
        ls.setSpacing(10)

        fs = QFormLayout()
        fs.setSpacing(10)
        self.ed_root = QLineEdit(str(cfg.get("cloud_root_dir") or "摄像头回放"))
        self.sp_retain = self._spin(cfg.get("retain_days", 3), 1, 30, " 天（摄像头云存有效期）")
        self.sp_cache = self._spin(cfg.get("cache_max_gb", 10), 2, 200, " GB（本地防崩溃缓存上限）")
        self.sp_tmp_max = self._spin(cfg.get("tmp_max_gb", 5), 1, 50, " GB（拉流封装临时上限，转完即删）")
        self.sp_free = self._spin(cfg.get("min_free_gb", 5), 1, 1024, " GB（磁盘低于此值停拉流）")
        self.sp_keep = self._spin(cfg.get("cloud_keep_days", 30), 0, 365, " 天（0 = 永不自动删除）")

        row_tmp = QHBoxLayout()
        self.ed_tmp = QLineEdit(str(cfg.get("tmp_dir") or ""))
        self.ed_tmp.setPlaceholderText("留空=软件当前目录\\data\\archive_tmp，也可自选其他目录")
        row_tmp.addWidget(self.ed_tmp, 1)
        row_tmp.addWidget(_btn("浏览...", "", self._pick_tmp_dir))

        row_speedtest = QHBoxLayout()
        self.ed_speedtest_url = QLineEdit(str(cfg.get("speedtest_url") or default_speedtest_url))
        self.ed_speedtest_url.setPlaceholderText(f"默认：{default_speedtest_url}")
        row_speedtest.addWidget(self.ed_speedtest_url, 1)
        row_speedtest.addWidget(_btn("恢复默认", "", self._reset_speedtest_url))

        fs.addRow("云盘保存根目录：", self.ed_root)
        fs.addRow("摄像头云存期：", self.sp_retain)
        fs.addRow("防崩溃缓存上限：", self.sp_cache)
        fs.addRow("拉流临时缓存：", self.sp_tmp_max)
        fs.addRow("磁盘最小保留：", self.sp_free)
        fs.addRow("云端录像保留：", self.sp_keep)
        fs.addRow("下载测速链接：", row_speedtest)
        fs.addRow("拉流临时目录：", row_tmp)
        ls.addLayout(fs)

        tip_s = QLabel(
            "说明：防崩溃待传缓存（pending_uploads）是已封装完成、等待上传到云盘的录像上限；"
            "拉流临时缓存（archive_tmp）是拉流/转封装过程中的临时 .ts/.mp4 上限，转完即移入待传缓存并清理；"
            "切片前后固定 2 秒重叠防丢秒。"
        )
        tip_s.setWordWrap(True)
        tip_s.setStyleSheet("color:#6E6E73; font-size:11px; padding-top:4px;")
        ls.addWidget(tip_s)
        self.chk_autostart = QCheckBox("随 Windows 登录自动启动（适合云电脑维护重启后自动恢复续传）")
        self.chk_autostart.setChecked(get_autostart_enabled())
        ls.addWidget(self.chk_autostart)
        ls.addStretch()
        tabs.addTab(w_store, "1. 存储与缓存")

        # ---- Tab 2：2. 备份模式与并发（连续归档 vs 整日冷备份 互斥清晰） ----
        w_mode = QWidget()
        lm = QVBoxLayout(w_mode)
        lm.setContentsMargins(14, 12, 14, 10)
        lm.setSpacing(10)

        mode_row = QHBoxLayout()
        lbl_m = QLabel("备份模式：")
        lbl_m.setStyleSheet("font-weight:700; color:#1D1D1F;")
        self.rb_mode_cont = QRadioButton("连续归档（一秒不漏 · 推荐）")
        self.rb_mode_cold = QRadioButton("整日冷备份（定时整天拉取）")
        if (cfg.get("mode") or "continuous") == "cold":
            self.rb_mode_cold.setChecked(True)
        else:
            self.rb_mode_cont.setChecked(True)
        mode_row.addWidget(lbl_m)
        mode_row.addWidget(self.rb_mode_cont)
        mode_row.addWidget(self.rb_mode_cold)
        mode_row.addStretch()
        lm.addLayout(mode_row)

        # 通用切片、拉流并发与上传并发一行
        comm_row = QHBoxLayout()
        comm_row.setSpacing(6)
        self.sp_slice = self._spin(cfg.get("slice_min", 30), 5, 1440, " 分钟/片")
        self.sp_workers = self._spin(cfg.get("workers", 2), 1, 6, " 路")
        self.sp_upload_workers = self._spin(cfg.get("upload_workers", 2), 1, 4, " 路")
        comm_row.addWidget(QLabel("切片时长："))
        comm_row.addWidget(self.sp_slice, 1)
        comm_row.addWidget(QLabel("拉流并发："))
        comm_row.addWidget(self.sp_workers, 1)
        comm_row.addWidget(QLabel("上传并发："))
        comm_row.addWidget(self.sp_upload_workers, 1)
        lm.addLayout(comm_row)

        lim_row = QHBoxLayout()
        self.sp_upload_limit = QDoubleSpinBox()
        self.sp_upload_limit.setRange(0.0, 500.0)
        self.sp_upload_limit.setDecimals(1)
        self.sp_upload_limit.setSingleStep(0.5)
        self.sp_upload_limit.setValue(float(cfg.get("upload_limit_mbs", 0.0) or 0.0))
        self.sp_upload_limit.setSuffix(" MB/s（0 = 不限速）")
        lim_row.addWidget(QLabel("上传限速："))
        lim_row.addWidget(self.sp_upload_limit, 1)
        lm.addLayout(lim_row)

        # 分组 A：连续归档专属
        self.grp_cont = QGroupBox("连续归档专属参数（选「连续归档」时生效）")
        fc = QFormLayout(self.grp_cont)
        fc.setContentsMargins(12, 12, 12, 10)
        fc.setSpacing(8)
        self.sp_safe = self._spin(cfg.get("safe_minutes", 10), 2, 1440, " 分钟（等待云端落盘，推荐 10）")
        self.sp_scan = self._spin(cfg.get("scan_min", 3), 1, 1440, " 分钟（自动巡检，推荐 3）")
        fc.addRow("录完等待安全期：", self.sp_safe)
        fc.addRow("自动巡检周期：", self.sp_scan)
        lm.addWidget(self.grp_cont)

        # 分组 B：整日冷备份专属
        self.grp_cold = QGroupBox("整日冷备份专属参数（选「整日冷备份」时生效）")
        fd = QFormLayout(self.grp_cold)
        fd.setContentsMargins(12, 12, 12, 10)
        fd.setSpacing(8)
        self.chk_day_auto = QCheckBox("启用每日定时自动冷备份（支持跨天补齐）")
        self.chk_day_auto.setChecked(bool(cfg.get("day_auto", True)))
        self.sp_day_hr = self._spin(cfg.get("day_hour", 1), 0, 23, " 点自动执行")
        fd.addRow(self.chk_day_auto)
        fd.addRow("每日执行时间：", self.sp_day_hr)
        lm.addWidget(self.grp_cold)
        lm.addStretch()

        self.rb_mode_cont.toggled.connect(self._sync_mode_groups)
        self._sync_mode_groups()
        tabs.addTab(w_mode, "2. 备份模式与并发")

        # ---- Tab 3：3. 定时错峰上传 ----
        w_up = QWidget()
        lu = QVBoxLayout(w_up)
        lu.setContentsMargins(14, 16, 14, 10)
        lu.setSpacing(12)

        self.chk_up_sched = QCheckBox("开启定时窗口自动上传（不抢白天上行宽带）")
        self.chk_up_sched.setChecked(bool(cfg.get("upload_schedule_enabled", False)))
        self.chk_up_sched.setStyleSheet("font-weight:700; color:#1D1D1F;")
        lu.addWidget(self.chk_up_sched)

        lbl_u_desc = QLabel(
            "• 关闭：录像落本地缓存后随时后台直传上云；\n"
            "• 开启：非上传时段仅抢救拉流存本地，到点后再自动批量上传（支持跨午夜，如 23 点 至 7 点）；\n"
            "• 缓存占用达紧急阈值时会自动临时放行上传泄压，防止硬盘写满。"
        )
        lbl_u_desc.setWordWrap(True)
        lbl_u_desc.setStyleSheet("background:#F5F5F7; border:1px solid #E5E5EA; border-radius:8px; padding:10px 12px; color:#6E6E73; font-size:12px;")
        lu.addWidget(lbl_u_desc)

        self.grp_up_win = QGroupBox("上传时段与泄压阈值")
        fu = QFormLayout(self.grp_up_win)
        fu.setContentsMargins(12, 12, 12, 10)
        fu.setSpacing(10)
        self.sp_up_st = self._spin(cfg.get("upload_start_hour", 0), 0, 23, " 点")
        self.sp_up_ed = self._spin(cfg.get("upload_end_hour", 8), 0, 23, " 点")
        self.sp_up_emg = self._spin(cfg.get("upload_emergency_pct", 85), 0, 99, "% 时紧急放行上传")
        row_hrs = QHBoxLayout()
        row_hrs.addWidget(self.sp_up_st, 1)
        row_hrs.addWidget(QLabel("至"))
        row_hrs.addWidget(self.sp_up_ed, 1)
        fu.addRow("允许上传时段：", row_hrs)
        fu.addRow("缓存紧急泄压阀：", self.sp_up_emg)
        lu.addWidget(self.grp_up_win)
        lu.addStretch()

        self.chk_up_sched.toggled.connect(lambda on: self.grp_up_win.setEnabled(bool(on)))
        self.grp_up_win.setEnabled(self.chk_up_sched.isChecked())
        tabs.addTab(w_up, "3. 定时错峰上传")

        row_btn = QHBoxLayout()
        row_btn.addStretch()
        row_btn.addWidget(_btn("取消", "", self.reject))
        row_btn.addWidget(_btn("保存设置", "primary", self._save))
        lay.addLayout(row_btn)

    def _sync_mode_groups(self):
        is_cont = self.rb_mode_cont.isChecked()
        self.grp_cont.setEnabled(is_cont)
        self.grp_cold.setEnabled(not is_cont)

    def _pick_tmp_dir(self):
        d = QFileDialog.getExistingDirectory(self, "选择拉流临时目录", self.ed_tmp.text().strip() or self.mgr.tmp_dir)
        if d:
            self.ed_tmp.setText(d)

    def _reset_speedtest_url(self):
        self.ed_speedtest_url.setText(str(BACKUP_DEFAULT_CONFIG.get("speedtest_url") or ""))

    @staticmethod
    def _spin(val: int, lo: int, hi: int, suffix: str) -> QSpinBox:
        sp = QSpinBox()
        sp.setRange(lo, hi)
        sp.setValue(int(val or lo))
        sp.setSuffix(suffix)
        return sp

    def _save(self):
        workers_n = self.sp_workers.value()
        patch = {
            "mode": "continuous" if self.rb_mode_cont.isChecked() else "cold",
            "cloud_root_dir": self.ed_root.text().strip() or "摄像头回放",
            "retain_days": self.sp_retain.value(),
            "safe_minutes": self.sp_safe.value(),
            "overlap_sec": 2,
            "slice_min": self.sp_slice.value(),
            "workers": workers_n,
            "upload_workers": self.sp_upload_workers.value(),
            "upload_limit_mbs": round(float(self.sp_upload_limit.value()), 2),
            "scan_min": self.sp_scan.value(),
            "cache_max_gb": self.sp_cache.value(),
            "tmp_max_gb": self.sp_tmp_max.value(),
            "min_free_gb": self.sp_free.value(),
            "cloud_keep_days": self.sp_keep.value(),
            "speedtest_url": self.ed_speedtest_url.text().strip(),
            "day_hour": self.sp_day_hr.value(),
            "tmp_dir": self.ed_tmp.text().strip(),
            "day_auto": self.chk_day_auto.isChecked(),
            "upload_schedule_enabled": self.chk_up_sched.isChecked(),
            "upload_start_hour": self.sp_up_st.value(),
            "upload_end_hour": self.sp_up_ed.value(),
            "upload_emergency_pct": self.sp_up_emg.value(),
        }
        try:
            self.mgr.set_config(patch)
            if not patch["upload_schedule_enabled"]:
                self.mgr.transfer.release_scheduled_backups()
        except Exception as exc:
            QMessageBox.critical(self, "参数校验失败", str(exc))
            return
        auto_ok, auto_err = set_autostart_enabled(self.chk_autostart.isChecked())
        if not auto_ok:
            log.warning("保存随 Windows 登录自启设置失败: %s", auto_err)
        self.accept()
        self.on_saved()


# ---------- 弹窗 4：一键智能推荐设置 & 单日容量实测预测 ----------

class SmartRecommendDialog(QDialog):
    """一体化：读取摄像头数量 + 实测单日容量 + 崩溃容忍时长 + 上下行带宽 + 定时上传 → 一键推荐最佳配置。"""

    def __init__(self, parent, backup_mgr: CameraBackupManager, on_applied):
        super().__init__(parent)
        self.mgr = backup_mgr
        self.on_applied = on_applied
        self.bridge = _UiBridge(self)
        self._last_rec: Optional[dict] = None
        self._last_est: Optional[dict] = None
        self._per_camera: list[dict] = []
        self._probed_count = 0
        self._total_gb_day = 0.0
        self._closed = False
        self.setWindowTitle("一键智能推荐设置 & 全摄像头单日容量预测")
        self.setWindowFlags(self.windowFlags() | Qt.MSWindowsFixedSizeDialogHint)
        self.setFixedSize(940, 600)

        cfg = backup_mgr.get_config()
        self._upload_workers = max(1, min(4, int(cfg.get("upload_workers", 2) or 2)))
        self._detected_cams = max(
            1,
            int(backup_mgr.devices_seen.get("cloud") or 0)
            or int(backup_mgr.devices_seen.get("total") or 0)
            or 1,
        )
        bps0, _, src0 = backup_mgr._bitrate_estimate()
        self._detected_gbh = max(0.08, round(bps0 * 3600.0 / float(1 << 30), 2))
        self._detected_kbps = round(bps0 / 1024.0, 1)
        self._detected_src = src0

        lay = QVBoxLayout(self)
        lay.setContentsMargins(16, 14, 16, 14)
        lay.setSpacing(10)

        tabs = QTabWidget()
        lay.addWidget(tabs, 1)

        # ---- Tab 1: 一键智能推荐（自动读取爱家摄像头数与真实码率，无需手填） ----
        w_rec = QWidget()
        lr = QVBoxLayout(w_rec)
        lr.setContentsMargins(14, 12, 14, 10)
        lr.setSpacing(10)

        # 自动从移动爱家读取结果横幅（Apple 风格干净浅蓝提示条）
        probe_box = QFrame()
        probe_box.setStyleSheet(
            "QFrame { background:#F2F8FF; border:1px solid #D6E8FF; border-radius:10px; }"
        )
        pbl = QHBoxLayout(probe_box)
        pbl.setContentsMargins(12, 9, 12, 9)
        self.lbl_cam_probe = QLabel("")
        self.lbl_cam_probe.setWordWrap(True)
        self.lbl_cam_probe.setStyleSheet("border:none; background:transparent; color:#0066D6; font-size:12px; font-weight:600;")
        pbl.addWidget(self.lbl_cam_probe, 1)
        self.btn_auto_read = _btn(
            "重测各台码率", "soft", lambda *_args: self._auto_probe_cameras(force_live=True), "refresh"
        )
        pbl.addWidget(self.btn_auto_read)
        lr.addWidget(probe_box)
        self._refresh_probe_banner()

        # 紧凑一行：宽带下行 + 宽带上行 + 单位切换 + 唯一测速主按钮 + 实时换算
        bw_row = QHBoxLayout()
        bw_row.setSpacing(6)
        lbl_down = QLabel("宽带下行")
        lbl_down.setStyleSheet("font-size:12px; color:#3A3A3C;")
        self.sp_down = QDoubleSpinBox()
        self.sp_down.setRange(1.0, 10000.0)
        self.sp_down.setDecimals(1)
        self.sp_down.setFixedWidth(112)
        self.sp_down.setValue(100.0)
        self.sp_down.setSuffix(" Mbps")
        self.sp_down.setToolTip("宽带下行带宽（可按 Mbps 或 MB/s 输入）")
        lbl_up = QLabel("宽带上行")
        lbl_up.setStyleSheet("font-size:12px; color:#3A3A3C;")
        self.sp_up = QDoubleSpinBox()
        self.sp_up.setRange(0.5, 5000.0)
        self.sp_up.setDecimals(1)
        self.sp_up.setFixedWidth(112)
        self.sp_up.setValue(30.0)
        self.sp_up.setSuffix(" Mbps")
        self.sp_up.setToolTip("宽带上行带宽（可按 Mbps 或 MB/s 输入）")
        self.cmb_unit = QComboBox()
        self.cmb_unit.addItems(["Mbps", "MB/s"])
        self.cmb_unit.setFixedWidth(86)
        self.cmb_unit.setToolTip("切换带宽输入单位")
        self.btn_run_spd = _btn("实测云盘真实网速", "primary", self._run_speedtest_inline, "bolt")
        self.btn_run_spd.setMinimumWidth(132)
        self.btn_speed_src = _btn("测速源", "", self._edit_speedtest_url)
        self.btn_speed_src.setToolTip("查看或自定义下载测速链接（留空恢复默认）")
        self.lbl_conv = QLabel("")
        self.lbl_conv.setStyleSheet("font-size:11px; color:#6E6E73;")
        self.lbl_conv.setMinimumWidth(190)
        bw_row.addWidget(lbl_down)
        bw_row.addWidget(self.sp_down)
        bw_row.addWidget(lbl_up)
        bw_row.addWidget(self.sp_up)
        bw_row.addWidget(self.lbl_conv)
        bw_row.addWidget(self.cmb_unit)
        bw_row.addWidget(self.btn_run_spd)
        bw_row.addWidget(self.btn_speed_src)
        bw_row.addStretch(1)
        lr.addLayout(bw_row)

        self.lbl_speed_note = QLabel("")
        self.lbl_speed_note.setStyleSheet("font-size:11px; color:#6E6E73;")
        self.lbl_speed_note.setAlignment(Qt.AlignRight | Qt.AlignVCenter)
        self.lbl_speed_note.setVisible(False)
        lr.addWidget(self.lbl_speed_note)

        # 初始化：若已有上次测速结果则自动带入并注明
        last_sp = getattr(backup_mgr, "speed", {}) or {}
        last_d = last_sp.get("down")
        last_u = last_sp.get("up")
        if last_d or last_u:
            self.cmb_unit.blockSignals(True)
            self.cmb_unit.setCurrentIndex(1)
            self.cmb_unit.blockSignals(False)
            self._apply_unit_ranges_and_suffix(1)
            if last_d:
                self.sp_down.setValue(max(0.5, min(1250.0, round(float(last_d), 1))))
            if last_u:
                self.sp_up.setValue(max(0.2, min(625.0, round(float(last_u), 1))))
            self.lbl_speed_note.setText("已带入上次实测")
            self.lbl_speed_note.setVisible(True)
        else:
            self._apply_unit_ranges_and_suffix(0)

        row_retain = QHBoxLayout()
        row_retain.setSpacing(8)
        row_retain.addWidget(QLabel("云存保留"))
        self.sp_retain = QSpinBox()
        self.sp_retain.setRange(1, 30)
        self.sp_retain.setValue(int(cfg.get("retain_days", 3) or 3))
        self.sp_retain.setSuffix(" 天")
        row_retain.addWidget(self.sp_retain)
        lbl_retain_hint = QLabel("录像自动过期周期，到期前需完成备份")
        lbl_retain_hint.setStyleSheet("font-size:11px; color:#6E6E73;")
        row_retain.addWidget(lbl_retain_hint)
        row_retain.addStretch(1)
        lr.addLayout(row_retain)

        row_crash = QHBoxLayout()
        row_crash.setSpacing(8)
        row_crash.addWidget(QLabel("崩溃容忍"))
        self.sp_crash_h = QSpinBox()
        self.sp_crash_h.setRange(1, 48)
        self.sp_crash_h.setValue(24)
        self.sp_crash_h.setSuffix(" 小时")
        row_crash.addWidget(self.sp_crash_h)
        lbl_crash_hint = QLabel("崩溃后最晚多久发现并开始补追")
        lbl_crash_hint.setStyleSheet("font-size:11px; color:#6E6E73;")
        row_crash.addWidget(lbl_crash_hint)
        row_crash.addStretch(1)
        lr.addLayout(row_crash)

        row_sched = QHBoxLayout()
        row_sched.setSpacing(8)
        self.chk_sched = QCheckBox("定时错峰上传")
        self.chk_sched.setChecked(bool(cfg.get("upload_schedule_enabled", False)))
        self.sp_st = QSpinBox()
        self.sp_st.setRange(0, 23)
        self.sp_st.setValue(int(cfg.get("upload_start_hour", 0) or 0))
        self.sp_st.setSuffix(" 点")
        self.sp_ed = QSpinBox()
        self.sp_ed.setRange(0, 23)
        self.sp_ed.setValue(int(cfg.get("upload_end_hour", 8) or 8))
        self.sp_ed.setSuffix(" 点")
        row_sched.addWidget(self.chk_sched)
        row_sched.addWidget(QLabel("每天"))
        row_sched.addWidget(self.sp_st)
        row_sched.addWidget(QLabel("至"))
        row_sched.addWidget(self.sp_ed)
        lbl_sched_hint = QLabel("仅在该时段后台上传，不抢白天上行带宽")
        lbl_sched_hint.setStyleSheet("font-size:11px; color:#6E6E73;")
        row_sched.addWidget(lbl_sched_hint)
        row_sched.addStretch(1)
        lr.addLayout(row_sched)

        # 推荐结论：一句话大结论 + 3 张并排极简指标卡 + 极简白话应用说明
        self.res_card = _make_card()
        rlay = QVBoxLayout(self.res_card)
        rlay.setContentsMargins(14, 12, 14, 12)
        rlay.setSpacing(8)
        self.lbl_verdict = QLabel("")
        self.lbl_verdict.setWordWrap(True)
        self.lbl_verdict.setStyleSheet("font-size:14px; font-weight:700; color:#1D1D1F;")
        rlay.addWidget(self.lbl_verdict)

        def _metric_card():
            card = QFrame()
            card.setObjectName("MetricCard")
            card.setMinimumHeight(86)
            card.setStyleSheet(
                "QFrame#MetricCard { background:#FFFFFF; border:1px solid #E5E5EA; border-radius:10px; }"
                "QLabel { border:none; background:transparent; }"
            )
            cl = QVBoxLayout(card)
            cl.setContentsMargins(12, 9, 12, 9)
            cl.setSpacing(2)
            t = QLabel("")
            t.setStyleSheet("font-size:11px; color:#6E6E73;")
            v = QLabel("")
            v.setStyleSheet("font-size:21px; font-weight:700; color:#1D1D1F;")
            s = QLabel("")
            s.setStyleSheet("font-size:11px; color:#6E6E73;")
            s.setWordWrap(True)
            cl.addWidget(t)
            cl.addWidget(v)
            cl.addWidget(s)
            return card, v, s

        cards_row = QHBoxLayout()
        cards_row.setSpacing(10)
        c_day, self.lbl_card_day_val, self.lbl_card_day_sub = _metric_card()
        c_day.layout().itemAt(0).widget().setText("每日总录像量")
        c_catch, self.lbl_card_catch_val, self.lbl_card_catch_sub = _metric_card()
        c_catch.layout().itemAt(0).widget().setText("崩溃抢救耗时")
        c_limit, self.lbl_card_limit_val, self.lbl_card_limit_sub = _metric_card()
        c_limit.layout().itemAt(0).widget().setText("推荐上传限速")
        cards_row.addWidget(c_day, 1)
        cards_row.addWidget(c_catch, 1)
        cards_row.addWidget(c_limit, 1)
        rlay.addLayout(cards_row)

        self.lbl_detail = QLabel("")
        self.lbl_detail.setWordWrap(True)
        self.lbl_detail.setStyleSheet("font-size:12px; color:#3A3A3C;")
        rlay.addWidget(self.lbl_detail)
        self.lbl_disk_warn = QLabel("")
        self.lbl_disk_warn.setWordWrap(True)
        self.lbl_disk_warn.setStyleSheet("font-size:11px; color:#C93400; font-weight:600;")
        self.lbl_disk_warn.setVisible(False)
        rlay.addWidget(self.lbl_disk_warn)
        lr.addWidget(self.res_card, 1)

        # 所有控件创建完成后再连接信号，避免初始化期间提前刷新
        self.sp_down.valueChanged.connect(self._recalc)
        self.sp_up.valueChanged.connect(self._recalc)
        self.cmb_unit.currentIndexChanged.connect(self._on_unit_changed)
        self.sp_retain.valueChanged.connect(self._recalc)
        self.sp_crash_h.valueChanged.connect(self._recalc)
        self.chk_sched.toggled.connect(self._recalc)
        self.sp_st.valueChanged.connect(self._recalc)
        self.sp_ed.valueChanged.connect(self._recalc)

        tabs.addTab(w_rec, "智能推荐设置")

        # ---- Tab 2: 单日全摄像头容量实测预测 ----
        w_est = QWidget()
        le = QVBoxLayout(w_est)
        le.setContentsMargins(14, 12, 14, 10)
        le.setSpacing(10)

        eb = QHBoxLayout()
        eb.addWidget(QLabel("预测日期："))
        self.ed_est_date = QLineEdit(time.strftime("%Y-%m-%d", time.localtime(time.time() - 86400)))
        self.ed_est_date.setFixedWidth(120)
        eb.addWidget(self.ed_est_date)
        self.btn_run_est = _btn("实测预测单日空间", "primary", self._run_day_estimate, "search")
        eb.addWidget(self.btn_run_est)
        eb.addStretch()
        eb.addWidget(_btn("同步到一键推荐", "soft", lambda: (self._apply_est_to_form(), tabs.setCurrentIndex(0))))
        le.addLayout(eb)

        self.tbl_est = QTableWidget()
        _style_table(
            self.tbl_est,
            ["摄像头名称", "录像段数", "总时长", "实测/估码率", "全天预计占用", "尚未备份", "备注"],
            stretch_cols=(0, 6),
            center_cols=(1, 2, 3, 4, 5),
        )
        self.tbl_est.horizontalHeaderItem(1).setToolTip(
            "云端原始连续录制分段数：摄像头重连、跨天切段等会让一天分成 2~4 段，总时长仍完整，备份时会自动无缝切分为 30 分钟 MP4。"
        )
        le.addWidget(self.tbl_est, 1)

        self.lbl_est_total = QLabel("点击上方「实测预测」查询每一台摄像头一天的真实录像时长与占用空间（GB）")
        self.lbl_est_total.setWordWrap(True)
        self.lbl_est_total.setStyleSheet("font-size:12px; font-weight:600; color:#007AFF;")
        le.addWidget(self.lbl_est_total)
        tabs.addTab(w_est, "单日容量预测")
        self.tabs = tabs

        btns = QHBoxLayout()
        btns.addStretch()
        btns.addWidget(_btn("关闭", "", self.reject))
        btns.addWidget(_btn("应用全部推荐设置", "primary", self._apply, "check"))
        lay.addLayout(btns)

        self._recalc()
        # 打开弹窗时若已登录移动爱家，自动后台读取真实摄像头数与实测码率
        if self.mgr.yk.logged_in():
            QTimer.singleShot(80, self._auto_probe_cameras)

    def closeEvent(self, event):
        self._closed = True
        super().closeEvent(event)

    def _refresh_probe_banner(self, probing: bool = False, err: str = ""):
        if probing:
            total = max(1, int(self._detected_cams or 1))
            self.lbl_cam_probe.setText(f"正在逐台实测摄像头真实码率 (0/{total})...")
            return
        if err:
            self.lbl_cam_probe.setText(f"自动读取失败（{err[:60]}），暂按 {self._detected_cams} 台 · {self._detected_gbh:.2f} GB/h 估算")
            return
        if not self.mgr.yk.logged_in():
            self.lbl_cam_probe.setText("尚未登录移动爱家账号，暂按 1 台估算；登录后将自动读取真实台数与码率")
            return
        if self._per_camera:
            top = max(self._per_camera, key=lambda x: float(x.get("gb_per_hour") or 0))
            banner = (
                f"已实测 {self._probed_count}/{self._detected_cams} 台云存摄像头 · "
                f"合计约 {self._total_gb_day:.1f} GB/天"
                f"（均 {self._detected_gbh:.2f} GB/h/台 · 最高 {top.get('name') or '-'} {float(top.get('gb_per_hour') or 0):.2f} GB/h）"
            )
        else:
            banner = (
                f"已自动读取移动爱家：{self._detected_cams} 台云存摄像头 · 平均码率 {self._detected_gbh:.2f} GB/小时/台"
                f"（约 {self._detected_kbps:.0f} KB/s · {self._detected_src}）"
            )
        if self._detected_gbh < 0.15 and "历史归档" in (self._detected_src or ""):
            banner += "\n（当前样本偏低，若为夜间静态画面，白天高峰码率通常高 2~3 倍，建议缓存适当留余量）"
        if int(self._probed_count or 0) < int(self._detected_cams or 0):
            banner += "\n（切到「单日容量预测」可看各台明细与未测原因，点「重测各台码率」可重试）"
        self.lbl_cam_probe.setText(banner)

    def _on_probe_progress(self, done: int, total: int, name: str = ""):
        if self._closed:
            return
        suffix = f" · {name}" if name else ""
        self.lbl_cam_probe.setText(
            f"正在逐台实测摄像头真实码率 ({int(done)}/{int(total)}){suffix}..."
        )

    def _fill_est_table_from_probe(self):
        if not self._per_camera:
            return
        rows = self._per_camera
        self.tbl_est.setRowCount(len(rows))
        for i, r in enumerate(rows):
            vals = [
                r.get("name") or "",
                "-",
                "-",
                f"{float(r.get('gb_per_hour') or 0):.2f} GB/h ({float(r.get('kbps') or 0):.0f} KB/s)",
                f"{float(r.get('gb_per_day') or 0):.2f} GB",
                "-",
                str(r.get("source") or ""),
            ]
            for c, v in enumerate(vals):
                it = QTableWidgetItem(v)
                if c in (1, 2, 3, 4, 5):
                    it.setTextAlignment(Qt.AlignCenter)
                self.tbl_est.setItem(i, c, it)
        self.lbl_est_total.setText(
            f"逐台实测 {self._probed_count}/{self._detected_cams} 台 · 合计约 {self._total_gb_day:.1f} GB/天"
            "（可点击上方「实测预测单日空间」按日期查询精确录像时长与占用）"
        )

    def _needs_probe_missing(self) -> bool:
        try:
            logged = bool(self.mgr.yk.logged_in())
        except Exception:
            logged = False
        return logged and (
            int(self._probed_count or 0) < int(self._detected_cams or 0) or not self._per_camera
        )

    def _call_probe_mgr(self, sample_live=True, progress_cb=None, force_live=False):
        try:
            return self.mgr.probe_cameras_and_bitrate(
                sample_live=sample_live, progress_cb=progress_cb, force_live=force_live
            )
        except TypeError:
            return self.mgr.probe_cameras_and_bitrate(sample_live=sample_live, progress_cb=progress_cb)

    def _apply_probe_result(self, res: dict):
        if self._closed or not isinstance(res, dict) or not res.get("ok"):
            return
        self._detected_cams = max(1, int(res.get("cloud_cameras") or res.get("total_cameras") or 1))
        self._detected_gbh = float(res.get("gb_per_hour") or 0.45)
        self._detected_kbps = float(res.get("kbps") or 134.0)
        self._detected_src = str(res.get("bitrate_source") or "自动实测")
        self._per_camera = list(res.get("per_camera") or [])
        self._probed_count = int(res.get("probed_count") or 0)
        self._total_gb_day = float(
            res.get("total_gb_per_day")
            or sum(float(x.get("gb_per_day") or 0) for x in self._per_camera)
        )
        self._refresh_probe_banner()
        self._fill_est_table_from_probe()
        self._recalc()

    def _auto_probe_cameras(self, force_live: bool = False):
        if self._closed:
            return
        if not self.mgr.yk.logged_in():
            self._refresh_probe_banner()
            QMessageBox.information(self, "提示", "请先在主界面第 ① 步登录移动爱家账号，再自动读取摄像头数量与码率")
            return
        self.btn_auto_read.setEnabled(False)
        self.btn_auto_read.setText("读取中...")
        self._refresh_probe_banner(probing=True)

        def _progress(done, total, name=""):
            if self._closed:
                return
            self.bridge.call(lambda d=done, t=total, n=name: self._on_probe_progress(d, t, n))

        def _work():
            try:
                res = self._call_probe_mgr(
                    sample_live=True, progress_cb=_progress, force_live=bool(force_live)
                )
            except Exception as exc:
                res = {"ok": False, "msg": str(exc)}

            def _done():
                if self._closed:
                    return
                self.btn_auto_read.setEnabled(True)
                self.btn_auto_read.setText("重测各台码率")
                if not res.get("ok"):
                    self._refresh_probe_banner(err=str(res.get("msg") or "未知错误"))
                    return
                self._apply_probe_result(res)

            self.bridge.call(_done)

        threading.Thread(target=_work, daemon=True).start()

    def _edit_speedtest_url(self):
        default_url = str(BACKUP_DEFAULT_CONFIG.get("speedtest_url") or "")
        cur = default_url
        try:
            cfg = self.mgr.get_config()
            cur = str(cfg.get("speedtest_url") or default_url)
        except Exception:
            pass
        text, ok = QInputDialog.getText(
            self,
            "测速源设置",
            f"下载测速链接（必须以 http:// 或 https:// 开头；留空恢复默认）：\n默认：{default_url}",
            text=cur,
        )
        if not ok:
            return
        try:
            self.mgr.set_config({"speedtest_url": text.strip()})
        except Exception as exc:
            QMessageBox.warning(self, "测速链接无效", str(exc))
            return
        self.lbl_speed_note.setText("测速源已更新" + ("（已恢复默认）" if not text.strip() else ""))
        self.lbl_speed_note.setVisible(True)

    def _run_speedtest_inline(self):
        active_bg = False
        try:
            board = getattr(self.mgr.transfer, "board", None)
            if board is not None and hasattr(board, "has_active_tasks") and board.has_active_tasks():
                active_bg = True
            active_map = getattr(self.mgr, "active", None)
            if isinstance(active_map, dict) and len(active_map) > 0:
                active_bg = True
        except Exception:
            active_bg = False
        self.btn_run_spd.setEnabled(False)
        self.btn_run_spd.setText("测速中...")

        def _work():
            try:
                res = self.mgr.speedtest(do_upload=True)
            except Exception as exc:
                res = {"ok": False, "err": str(exc)}

            def _done():
                if self._closed:
                    return
                self.btn_run_spd.setEnabled(True)
                self.btn_run_spd.setText("实测云盘真实网速")
                sp = res.get("speed") or self.mgr.speed or {}
                d = sp.get("down")
                u = sp.get("up")
                if d or u:
                    self._set_speed_inputs(d, u)
                    note = "已更新最新实测"
                    if active_bg:
                        note += "（测速期间后台有活跃任务，实际空闲带宽可能更高）"
                    self.lbl_speed_note.setText(note)
                    self.lbl_speed_note.setVisible(True)
                    self._recalc()
                    if self._needs_probe_missing():
                        probe_note = "网速已测，正在补测未实测摄像头码率..."
                        if active_bg:
                            probe_note += "（测速期间后台有活跃任务，实际空闲带宽可能更高）"
                        self.lbl_speed_note.setText(probe_note)
                        self.lbl_speed_note.setVisible(True)
                        self._auto_probe_cameras(force_live=True)
                else:
                    QMessageBox.warning(self, "测速未完成", str(res.get("err") or "未能测出有效速率，请手动输入宽带兆数"))

            self.bridge.call(_done)

        threading.Thread(target=_work, daemon=True).start()

    def _apply_unit_ranges_and_suffix(self, idx: int):
        is_mbps = int(idx) == 0
        self.sp_down.setRange(1.0 if is_mbps else 0.5, 10000.0 if is_mbps else 1250.0)
        self.sp_up.setRange(0.5 if is_mbps else 0.2, 5000.0 if is_mbps else 625.0)
        suffix = " Mbps" if is_mbps else " MB/s"
        self.sp_down.setSuffix(suffix)
        self.sp_up.setSuffix(suffix)

    def _set_speed_inputs(self, d, u):
        old_idx = self.cmb_unit.currentIndex()
        raw_down = self.sp_down.value()
        raw_up = self.sp_up.value()
        self.cmb_unit.blockSignals(True)
        self.cmb_unit.setCurrentIndex(1)
        self.cmb_unit.blockSignals(False)
        bd = self.sp_down.blockSignals(True)
        bu = self.sp_up.blockSignals(True)
        self._apply_unit_ranges_and_suffix(1)
        if old_idx == 0:
            self.sp_down.setValue(max(0.5, min(1250.0, round(raw_down / 8.0, 1))))
            self.sp_up.setValue(max(0.2, min(625.0, round(raw_up / 8.0, 1))))
        if d:
            self.sp_down.setValue(max(0.5, min(1250.0, round(float(d), 1))))
        if u:
            self.sp_up.setValue(max(0.2, min(625.0, round(float(u), 1))))
        self.sp_down.blockSignals(bd)
        self.sp_up.blockSignals(bu)

    def _fill_from_speedtest(self):
        sp = self.mgr.speed or {}
        d = sp.get("down")
        u = sp.get("up")
        if not d and not u:
            QMessageBox.information(self, "提示", "尚未测速，请点击「实测云盘真实网速」，或手动输入宽带兆数。")
            return
        self._set_speed_inputs(d, u)
        self._recalc()

    def _auto_read_cameras(self):
        if not self.mgr.yk.logged_in():
            QMessageBox.warning(self, "提示", "请先登录移动爱家摄像头账号后再自动读取")
            return
        self.btn_auto_read.setEnabled(False)
        self.btn_auto_read.setText("读取中...")
        self._run_day_estimate(auto_fill=True)

    def _start_day_estimate_query(self, ds: str, auto_fill: bool = False):
        self.btn_run_est.setEnabled(False)
        self.lbl_est_total.setText(f"正在查询 {ds} 全部摄像头回放时段，请稍候...")

        def _work():
            try:
                res = self.mgr.estimate_day(ds)
            except Exception as exc:
                res = {"ok": False, "msg": str(exc)}

            def _done():
                if self._closed:
                    return
                self.btn_run_est.setEnabled(True)
                self.btn_auto_read.setEnabled(True)
                self.btn_auto_read.setText("重测各台码率")
                if not res.get("ok"):
                    self.lbl_est_total.setText(f"查询失败：{res.get('msg') or '未知错误'}")
                    return
                self._last_est = res
                rows = res.get("devices") or []
                self.tbl_est.setRowCount(len(rows))
                for i, r in enumerate(rows):
                    if r.get("error"):
                        vals = [r.get("name") or "", "-", "-", "-", "-", "-", r["error"]]
                    else:
                        hrs = r["duration"] / 3600.0
                        status_txt = "已全部备份" if r["missing_slices"] == 0 else "待备份"
                        src_txt = str(r.get("bitrate_source") or res.get("bitrate_source") or "").strip()
                        remark = f"{status_txt} · {src_txt}" if src_txt else status_txt
                        vals = [
                            r["name"],
                            str(r["segments"]),
                            f"{hrs:.1f} 小时",
                            f"{r['gb_per_hour']:.2f} GB/h",
                            f"{r['gb']:.2f} GB",
                            f"{r['missing_gb']:.2f} GB ({r['missing_slices']}片)",
                            remark,
                        ]
                    for c, v in enumerate(vals):
                        it = QTableWidgetItem(v)
                        if c in (1, 2, 3, 4, 5):
                            it.setTextAlignment(Qt.AlignCenter)
                        self.tbl_est.setItem(i, c, it)
                tot = res["total"]
                self.lbl_est_total.setText(
                    f"{res['date']} 合计：{tot['devices']} 台云存摄像头 · 总时长 {tot['duration'] / 3600.0:.1f} 小时 · "
                    f"单日总容量约 {tot['gb']:.2f} GB（尚未备份 {tot['missing_gb']:.2f} GB）· 依据：{res['bitrate_source']}"
                )
                if auto_fill:
                    self._apply_est_to_form()

            self.bridge.call(_done)

        threading.Thread(target=_work, daemon=True).start()

    def _run_day_estimate(self, auto_fill: bool = False):
        ds = self.ed_est_date.text().strip() or time.strftime("%Y-%m-%d", time.localtime(time.time() - 86400))
        self.btn_run_est.setEnabled(False)
        if self._needs_probe_missing():
            self.lbl_est_total.setText(f"正在后台补测未实测摄像头码率，随后查询 {ds} 单日容量...")

            def _progress(done, total, name=""):
                if self._closed:
                    return
                self.bridge.call(lambda d=done, t=total, n=name: self._on_probe_progress(d, t, n))

            def _probe_work():
                try:
                    pres = self.mgr.probe_cameras_and_bitrate(sample_live=True, progress_cb=_progress)
                except Exception as exc:
                    pres = {"ok": False, "msg": str(exc)}

                def _after_probe():
                    if self._closed:
                        return
                    if isinstance(pres, dict) and pres.get("ok"):
                        self._apply_probe_result(pres)
                    self._start_day_estimate_query(ds, auto_fill)

                self.bridge.call(_after_probe)

            threading.Thread(target=_probe_work, daemon=True).start()
            return
        self._start_day_estimate_query(ds, auto_fill)

    def _apply_est_to_form(self):
        if not self._last_est:
            return
        tot = self._last_est["total"]
        if tot.get("devices", 0) > 0:
            self._detected_cams = int(tot["devices"])
        if tot.get("avg_gb_per_hour_per_cam", 0) > 0:
            self._detected_gbh = float(tot["avg_gb_per_hour_per_cam"])
            self._detected_kbps = round(self._detected_gbh * (1 << 30) / 3600.0 / 1024.0, 1)
            self._detected_src = str(self._last_est.get("bitrate_source") or "单日预测实测")
        self._refresh_probe_banner()
        self._recalc()

    def _on_unit_changed(self, idx: int):
        raw_down = self.sp_down.value()
        raw_up = self.sp_up.value()
        self.sp_down.blockSignals(True)
        self.sp_up.blockSignals(True)
        self._apply_unit_ranges_and_suffix(idx)
        if idx == 0:
            self.sp_down.setValue(max(1.0, min(10000.0, round(raw_down * 8.0, 1))))
            self.sp_up.setValue(max(0.5, min(5000.0, round(raw_up * 8.0, 1))))
        else:
            self.sp_down.setValue(max(0.5, min(1250.0, round(raw_down / 8.0, 1))))
            self.sp_up.setValue(max(0.2, min(625.0, round(raw_up / 8.0, 1))))
        self.sp_down.blockSignals(False)
        self.sp_up.blockSignals(False)
        self._recalc()

    def _upload_window_hours(self) -> int:
        if not self.chk_sched.isChecked():
            return 24
        st, ed = self.sp_st.value(), self.sp_ed.value()
        if st == ed:
            return 24
        return (ed - st) if st < ed else (24 - st + ed)

    def _recalc(self):
        is_mbps = self.cmb_unit.currentIndex() == 0
        down_mbs = self.sp_down.value() / 8.0 if is_mbps else self.sp_down.value()
        up_mbs = self.sp_up.value() / 8.0 if is_mbps else self.sp_up.value()
        try:
            import shutil

            free_gb = shutil.disk_usage(self.mgr.tmp_dir).free / float(1 << 30)
        except OSError:
            free_gb = 0.0

        rec = recommend_cache_and_concurrency(
            down_mbs=down_mbs,
            up_mbs=up_mbs,
            cameras=self._detected_cams,
            gb_per_hour_per_cam=self._detected_gbh,
            slice_min=30,
            disk_free_gb=free_gb,
            retain_days=self.sp_retain.value(),
            crash_tolerance_hours=self.sp_crash_h.value(),
            upload_window_hours=self._upload_window_hours(),
        )
        self._last_rec = rec

        color = {"ok": "#248A3D", "warn": "#C93400", "danger": "#D70015"}.get(rec["level"], "#1D1D1F")
        self.lbl_verdict.setStyleSheet(f"font-size:14px; font-weight:700; color:{color};")
        self.lbl_verdict.setText(rec["summary"])

        self.lbl_card_day_val.setText(f"{rec['produce_gb_day']:.1f} GB/天")
        self.lbl_card_day_sub.setText(f"{self.sp_retain.value()}天共 {rec['retain_total_gb']:.1f} GB")
        self.lbl_card_catch_val.setText(f"约 {rec['catchup_dl_hours']:.1f} 小时")
        self.lbl_card_catch_sub.setText(
            f"距{self.sp_retain.value() * 24}h过期余 {rec['survival_left_h']:.0f}h"
        )
        self.lbl_card_limit_val.setText(f"{float(rec.get('upload_limit_mbs', 0)):.1f} MB/s")
        self.lbl_card_limit_sub.setText("预留25%防云电脑卡顿")

        up_workers = max(1, min(4, int(rec.get("upload_workers") or self._upload_workers or 2)))
        self._upload_workers = up_workers
        self.lbl_detail.setText(
            "点击下方「应用全部推荐设置」后将自动调整：\n"
            f"• 拉流并发：{rec['workers']} 路 · 上传并发：{up_workers} 路"
            f"（每片 30 分钟，录完 {rec['safe_minutes']} 分钟抓，前后重叠 2 秒）\n"
            f"• 上传限速：{rec.get('upload_limit_mbs', 0)} MB/s · 拉流临时缓存：{rec['tmp_max_gb']} GB · "
            f"防崩溃待传缓存：{rec['cache_max_gb']} GB · 磁盘保留：{rec['min_free_gb']} GB"
        )
        if is_mbps:
            self.lbl_conv.setText(f"≈ {down_mbs:.1f} / {up_mbs:.1f} MB/s")
        else:
            self.lbl_conv.setText(f"≈ {down_mbs * 8.0:.0f} / {up_mbs * 8.0:.0f} Mbps")
        self.lbl_disk_warn.setText(rec["disk_warning"])
        self.lbl_disk_warn.setVisible(bool(rec["disk_warning"]))

    def _apply(self):
        if not self._last_rec:
            return
        r = self._last_rec
        try:
            self.mgr.set_config(
                {
                    "retain_days": self.sp_retain.value(),
                    "workers": r["workers"],
                    "upload_workers": r.get("upload_workers", self._upload_workers),
                    "slice_min": r["slice_min"],
                    "safe_minutes": r["safe_minutes"],
                    "overlap_sec": 2,
                    "upload_limit_mbs": r.get("upload_limit_mbs", 0.0),
                    "tmp_max_gb": r["tmp_max_gb"],
                    "cache_max_gb": r["cache_max_gb"],
                    "min_free_gb": r["min_free_gb"],
                    "upload_schedule_enabled": self.chk_sched.isChecked(),
                    "upload_start_hour": self.sp_st.value(),
                    "upload_end_hour": self.sp_ed.value(),
                }
            )
            if not self.chk_sched.isChecked():
                self.mgr.transfer.release_scheduled_backups()
        except Exception as exc:
            QMessageBox.critical(self, "应用失败", str(exc))
            return
        self.accept()
        self.on_applied()
        QMessageBox.information(
            self,
            "一键推荐配置已生效",
            f"已全部写入并立即生效：\n"
            f"• 拉流并发：{r['workers']} 路 · 上传并发：{r.get('upload_workers', self._upload_workers)} 路（30分钟切片 / {r['safe_minutes']}分钟安全期 / 2秒重叠）\n"
            f"• 上传限速：{r.get('upload_limit_mbs', 0)} MB/s（预留约 25% 上行给云电脑远程桌面）\n"
            f"• 拉流临时缓存：{r['tmp_max_gb']} GB\n"
            f"• 崩溃保护待传缓存池：{r['cache_max_gb']} GB\n"
            f"• 磁盘最小保护：{r['min_free_gb']} GB\n"
            f"• 后台上传：{'定时 %02d:00–%02d:00' % (self.sp_st.value(), self.sp_ed.value()) if self.chk_sched.isChecked() else '全天随时后台直传'}",
        )


# 兼容别名
BandwidthCalculatorDialog = SmartRecommendDialog


# ---------- 主窗口 ----------

# ---------- 上传记录：24h 半小时覆盖时间轴 ----------

TIMELINE_COLORS = {
    "ok": "#34C759",
    "recovered": "#00A8E8",
    "pending": "#007AFF",
    "fail": "#FF3B30",
    "expired": "#C7C7CC",
    "empty": "#E5E5EA",
}
TIMELINE_LABELS = {
    "ok": "正常落云",
    "recovered": "补传成功",
    "pending": "上传中/待传",
    "fail": "失败",
    "expired": "已过期（超爱家云存保留期）",
    "empty": "未到时段/无记录",
}


class Timeline24hBar(QWidget):
    """48 格半小时圆角色块条，支持悬浮 tooltip 显示具体半小时时段与状态。"""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.cells = ["empty"] * 48
        self.setMinimumHeight(18)
        self.setMaximumHeight(24)
        self.setMinimumWidth(220)
        self.setMouseTracking(True)
        self.setToolTip("24 小时逐半小时上传覆盖轴")

    def set_cells(self, cells):
        vals = list(cells or [])[:48]
        while len(vals) < 48:
            vals.append("empty")
        self.cells = vals
        self.update()

    set_data = set_cells

    def _cell_index(self, x: float) -> int:
        w = max(1, self.width())
        return max(0, min(47, int(x * 48 / float(w))))

    @staticmethod
    def _cell_tooltip(idx: int, status: str) -> str:
        start_min = idx * 30
        end_min = start_min + 30
        sh, sm = divmod(start_min, 60)
        eh, em = divmod(end_min, 60)
        if eh == 24:
            end_txt = "24:00"
        else:
            end_txt = f"{eh:02d}:{em:02d}"
        return f"{sh:02d}:{sm:02d}–{end_txt} · {TIMELINE_LABELS.get(status, status)}"

    def mouseMoveEvent(self, event):
        try:
            pos = event.position() if hasattr(event, "position") else event.pos()
            x = pos.x()
            idx = self._cell_index(x)
            status = self.cells[idx] if idx < len(self.cells) else "empty"
            tip = self._cell_tooltip(idx, status)
            self.setToolTip(tip)
            gpos = event.globalPosition().toPoint() if hasattr(event, "globalPosition") else event.globalPos()
            QToolTip.showText(gpos, tip, self)
        except Exception:
            pass
        super().mouseMoveEvent(event)

    def paintEvent(self, _event):
        p = QPainter(self)
        try:
            p.setRenderHint(QPainter.Antialiasing)
            w = max(1, self.width())
            h = max(1, self.height())
            gap = 2
            cell_w = max(1.0, (w - gap * 47) / 48.0)
            p.setPen(Qt.NoPen)
            for i in range(48):
                st = self.cells[i] if i < len(self.cells) else "empty"
                p.setBrush(QColor(TIMELINE_COLORS.get(st, TIMELINE_COLORS["empty"])))
                x = int(round(i * (cell_w + gap)))
                p.drawRoundedRect(x, 2, max(1, int(cell_w)), max(1, h - 4), 3, 3)
        finally:
            p.end()


# ---------- 弹窗 4.5：扫描补漏 / 查漏补缺 / 云端复查实时进度 ----------

class ScanProgressDialog(QDialog):
    """Apple 极简风扫描与对账实时进度弹窗（展示当前进度、时间窗口、逐台扫描明细与最终汇总）。"""

    def __init__(
        self,
        parent,
        title: str,
        icon_name: str = "search",
        kpi_labels: tuple[str, str, str] = ("新入队", "已覆盖跳过", "录像段"),
    ):
        super().__init__(parent)
        self._bridge = _UiBridge(self)
        self._closed = False
        self._finished = False
        self._t0 = time.monotonic()
        self._kpi_labels = kpi_labels
        self.setWindowTitle(title)
        self.setWindowFlags(self.windowFlags() | Qt.MSWindowsFixedSizeDialogHint)
        self.setFixedSize(560, 420)

        root = QVBoxLayout(self)
        root.setContentsMargins(20, 18, 20, 16)
        root.setSpacing(12)

        # 顶部标题行
        hdr = QHBoxLayout()
        hdr.setSpacing(12)
        ic_box = QLabel()
        ic_box.setFixedSize(36, 36)
        ic_box.setAlignment(Qt.AlignCenter)
        ic_box.setStyleSheet("background:#EAF3FF; border-radius:10px;")
        ic_box.setPixmap(sf_pixmap(icon_name, color="#007AFF", size=20))
        hdr.addWidget(ic_box)

        title_col = QVBoxLayout()
        title_col.setSpacing(2)
        self.lbl_title = QLabel(title)
        self.lbl_title.setStyleSheet("font-size:15px; font-weight:700; color:#1D1D1F;")
        self.lbl_sub = QLabel("正在初始化扫描任务…")
        self.lbl_sub.setStyleSheet("font-size:11.5px; color:#6E6E73;")
        title_col.addWidget(self.lbl_title)
        title_col.addWidget(self.lbl_sub)
        hdr.addLayout(title_col, 1)

        self.lbl_elapsed = QLabel("0.0s")
        self.lbl_elapsed.setStyleSheet("font-size:12px; color:#8E8E93; font-weight:600;")
        hdr.addWidget(self.lbl_elapsed, 0, Qt.AlignTop)
        root.addLayout(hdr)

        # 进度卡片
        card = QFrame()
        card.setStyleSheet(
            "QFrame { background:#F5F5F7; border:1px solid #E5E5EA; border-radius:12px; }"
        )
        cl = QVBoxLayout(card)
        cl.setContentsMargins(14, 12, 14, 12)
        cl.setSpacing(8)

        step_row = QHBoxLayout()
        self.lbl_step = QLabel("正在准备…")
        self.lbl_step.setStyleSheet("font-size:12.5px; font-weight:600; color:#1D1D1F; border:none; background:transparent;")
        self.lbl_pct = QLabel("准备中")
        self.lbl_pct.setStyleSheet("font-size:12px; font-weight:700; color:#007AFF; border:none; background:transparent;")
        step_row.addWidget(self.lbl_step, 1)
        step_row.addWidget(self.lbl_pct)
        cl.addLayout(step_row)

        self.pbar = QProgressBar()
        self.pbar.setFixedHeight(8)
        self.pbar.setTextVisible(False)
        self.pbar.setRange(0, 0)
        self.pbar.setStyleSheet(
            "QProgressBar { background:#E5E5EA; border:none; border-radius:4px; }"
            "QProgressBar::chunk { background:#007AFF; border-radius:4px; }"
        )
        cl.addWidget(self.pbar)

        kpi_row = QHBoxLayout()
        kpi_row.setSpacing(10)
        self._kpi_vals = []
        for idx, name in enumerate(kpi_labels):
            pill = QLabel(f"{name}：0")
            col = "#007AFF" if idx == 0 else ("#34C759" if idx == 1 else "#6E6E73")
            pill.setStyleSheet(
                f"font-size:11.5px; font-weight:600; color:{col}; "
                "background:#FFFFFF; border:1px solid #E5E5EA; border-radius:8px; padding:4px 10px;"
            )
            kpi_row.addWidget(pill)
            self._kpi_vals.append(pill)
        kpi_row.addStretch()
        cl.addLayout(kpi_row)
        root.addWidget(card)

        # 实时扫描明细框
        lbl_log_t = QLabel("实时扫描进度明细")
        lbl_log_t.setStyleSheet("font-size:11.5px; font-weight:600; color:#6E6E73;")
        root.addWidget(lbl_log_t)

        self.txt_detail = QPlainTextEdit()
        self.txt_detail.setReadOnly(True)
        self.txt_detail.setMaximumBlockCount(400)
        self.txt_detail.setStyleSheet(
            "QPlainTextEdit { background:#FFFFFF; border:1px solid #E5E5EA; border-radius:10px; "
            "padding:8px 10px; font-size:12px; color:#1D1D1F; }"
        )
        root.addWidget(self.txt_detail, 1)

        # 底部操作条
        foot = QHBoxLayout()
        self.lbl_hint = QLabel("隐藏弹窗后扫描仍会在后台继续完成")
        self.lbl_hint.setStyleSheet("font-size:11.5px; color:#8E8E93;")
        foot.addWidget(self.lbl_hint, 1)
        self.btn_close = _btn("隐藏到后台继续", "soft", self.close)
        foot.addWidget(self.btn_close)
        root.addLayout(foot)

        self._timer = QTimer(self)
        self._timer.setInterval(200)
        self._timer.timeout.connect(self._tick_elapsed)
        self._timer.start()

    def _tick_elapsed(self):
        if self._finished:
            self._timer.stop()
            return
        self.lbl_elapsed.setText(f"{time.monotonic() - self._t0:.1f}s")

    def closeEvent(self, event):
        self._closed = True
        try:
            self._timer.stop()
        except Exception:
            pass
        super().closeEvent(event)

    def post_progress(self, ev: dict):
        if self._closed:
            return
        self._bridge.call(lambda e=dict(ev): self._apply_progress(e))

    def _apply_progress(self, ev: dict):
        if self._closed:
            return
        win_str = str(ev.get("window_str") or "").strip()
        if win_str:
            self.lbl_sub.setText(f"扫描范围：{win_str}")
        label = str(ev.get("label") or "").strip()
        if label:
            self.lbl_step.setText(label)
        cur = int(ev.get("current") or 0)
        tot = int(ev.get("total") or 0)
        if tot > 0:
            if self.pbar.maximum() != tot:
                self.pbar.setRange(0, tot)
            val = max(0, min(tot, cur))
            self.pbar.setValue(val)
            pct = int(round(val * 100.0 / tot))
            self.lbl_pct.setText(f"{pct}%")
        else:
            if self.pbar.maximum() != 0:
                self.pbar.setRange(0, 0)
            self.lbl_pct.setText("读取中")

        k0, k1, k2 = self._kpi_labels
        if "queued" in ev:
            self._kpi_vals[0].setText(f"{k0}：{int(ev.get('queued') or 0)}")
        if "skipped" in ev:
            self._kpi_vals[1].setText(f"{k1}：{int(ev.get('skipped') or 0)}")
        if "segments" in ev:
            self._kpi_vals[2].setText(f"{k2}：{int(ev.get('segments') or 0)}")

        detail = str(ev.get("detail") or "").strip()
        if detail:
            self.txt_detail.appendPlainText(detail)
            sb = self.txt_detail.verticalScrollBar()
            if sb is not None:
                sb.setValue(sb.maximum())

    def post_finished(self, ok: bool, summary: str, kpi_vals: Optional[tuple[int, int, int]] = None):
        if self._closed:
            return
        self._bridge.call(lambda: self._apply_finished(ok, summary, kpi_vals))

    def _apply_finished(self, ok: bool, summary: str, kpi_vals: Optional[tuple[int, int, int]] = None):
        if self._closed:
            return
        self._finished = True
        self._timer.stop()
        self.lbl_elapsed.setText(f"耗时 {time.monotonic() - self._t0:.1f}s")
        self.pbar.setRange(0, 100)
        self.pbar.setValue(100)
        color = "#34C759" if ok else "#FF3B30"
        self.pbar.setStyleSheet(
            "QProgressBar { background:#E5E5EA; border:none; border-radius:4px; }"
            f"QProgressBar::chunk {{ background:{color}; border-radius:4px; }}"
        )
        self.lbl_pct.setText("已完成" if ok else "未执行")
        self.lbl_pct.setStyleSheet(f"font-size:12px; font-weight:700; color:{color}; border:none; background:transparent;")
        self.lbl_step.setText(summary)
        if kpi_vals is not None:
            for idx, v in enumerate(kpi_vals[:3]):
                self._kpi_vals[idx].setText(f"{self._kpi_labels[idx]}：{int(v)}")
        if summary:
            self.txt_detail.appendPlainText(f"\n{'✓' if ok else '⚠'} {summary}")
            sb = self.txt_detail.verticalScrollBar()
            if sb is not None:
                sb.setValue(sb.maximum())
        self.lbl_hint.setText("扫描结果已自动同步到拉流与归档队列" if ok else "请检查提示后重试")
        self.btn_close.setText("完成")
        self.btn_close.setProperty("variant", "primary")
        self.btn_close.style().unpolish(self.btn_close)
        self.btn_close.style().polish(self.btn_close)


# ---------- 弹窗 5：钉钉机器人推送设置 ----------

class DingTalkSettingsDialog(QDialog):
    """钉钉机器人连接、分类策略与卡片预览（固定 680×595，三标签页无裁切）。"""

    def __init__(self, parent, notifier: DingTalkNotifier, on_saved=None,
                 report_provider=None, sys_status_provider=None):
        super().__init__(parent)
        self.notifier = notifier
        self.on_saved = on_saved
        self._report_provider = report_provider or getattr(notifier, "report_provider", None)
        self._sys_status_provider = sys_status_provider or getattr(notifier, "sys_status_provider", None)
        self._test_bridge = _UiBridge(self)
        self._last_test_result = None
        self.setWindowTitle("钉钉推送设置")
        self.setWindowFlags(self.windowFlags() | Qt.MSWindowsFixedSizeDialogHint)
        self.setFixedSize(680, 595)
        cfg = notifier.get_config()

        lay = QVBoxLayout(self)
        lay.setContentsMargins(16, 14, 16, 14)
        lay.setSpacing(10)

        # 顶栏：总开关 + 上次推送状态胶囊
        top_row = QHBoxLayout()
        self.chk_enabled = QCheckBox("开启钉钉机器人推送")
        self.chk_enabled.setStyleSheet("font-weight:700; font-size:13px; color:#1D1D1F;")
        self.chk_enabled.setChecked(bool(cfg.get("enabled")))
        top_row.addWidget(self.chk_enabled)
        top_row.addStretch()
        self.lbl_push_state = QLabel(self._last_push_state_text())
        self.lbl_push_state.setStyleSheet(
            "background:#F2F8FF; color:#0066D6; border:1px solid #D6E8FF; "
            "border-radius:10px; padding:3px 10px; font-size:11px; font-weight:600;"
        )
        top_row.addWidget(self.lbl_push_state)
        lay.addLayout(top_row)

        self.tabs = QTabWidget()
        self.tabs.setDocumentMode(True)
        lay.addWidget(self.tabs, 1)

        # ---- Tab 1：机器人连接与安全 ----
        t1 = QWidget()
        l1 = QVBoxLayout(t1)
        l1.setContentsMargins(14, 14, 14, 10)
        l1.setSpacing(10)
        f1 = QFormLayout()
        f1.setSpacing(10)
        self.ed_webhook = QLineEdit(str(cfg.get("webhook_url") or ""))
        self.ed_webhook.setPlaceholderText("https://oapi.dingtalk.com/robot/send?access_token=...")
        f1.addRow("Webhook 地址：", self.ed_webhook)

        sec_row = QHBoxLayout()
        self.ed_secret = QLineEdit(str(cfg.get("secret") or ""))
        self.ed_secret.setEchoMode(QLineEdit.Password)
        self.ed_secret.setPlaceholderText("钉钉加签密钥（SEC...，未开启加签可留空）")
        self.btn_toggle_secret = _btn("显示", "", self._toggle_secret)
        sec_row.addWidget(self.ed_secret, 1)
        sec_row.addWidget(self.btn_toggle_secret)
        f1.addRow("加签密钥 Secret：", sec_row)

        self.ed_keyword = QLineEdit(str(cfg.get("keyword") if cfg.get("keyword") is not None else "监控备份"))
        self.ed_keyword.setPlaceholderText("自定义关键词（如：监控备份）")
        f1.addRow("自定义关键词：", self.ed_keyword)
        l1.addLayout(f1)
        sec_tip = QLabel(
            "安全说明：\n"
            "• Webhook 地址与 Secret 仅保存在本机便携目录 data\\dingtalk_config.json，不会写入日志或推送历史；\n"
            "• 非空 Secret 将按钉钉官方 timestamp + HMAC-SHA256 算法自动加签；\n"
            "• 若使用自定义关键词安全设置，程序会在标题缺少该词时自动补齐 [关键词]；\n"
            "• 推送历史与日志中的 access_token、secret、手机号均会自动脱敏。"
        )
        sec_tip.setWordWrap(True)
        sec_tip.setStyleSheet(
            "background:#F5F5F7; border:1px solid #E5E5EA; border-radius:8px; "
            "padding:10px 12px; color:#6E6E73; font-size:11.5px;"
        )
        l1.addWidget(sec_tip)
        l1.addStretch()
        self.tabs.addTab(t1, "1. 机器人连接与安全")

        # ---- Tab 2：分类推送策略与免打扰 ----
        t2 = QWidget()
        l2 = QVBoxLayout(t2)
        l2.setContentsMargins(12, 10, 12, 8)
        l2.setSpacing(7)

        g1 = QGroupBox("① 定时汇总日报")
        q1 = QVBoxLayout(g1)
        q1.setContentsMargins(10, 8, 10, 8)
        q1.setSpacing(6)
        r1 = QHBoxLayout()
        self.chk_daily_enabled = QCheckBox("启用")
        self.chk_daily_enabled.setChecked(bool(cfg.get("daily_enabled", True)))
        self.sp_daily_hour = QSpinBox()
        self.sp_daily_hour.setRange(0, 23)
        self.sp_daily_hour.setValue(int(cfg.get("daily_hour", 8) or 0))
        self.sp_daily_hour.setSuffix(" 时")
        self.sp_daily_minute = QSpinBox()
        self.sp_daily_minute.setRange(0, 59)
        self.sp_daily_minute.setValue(int(cfg.get("daily_minute", 30) or 0))
        self.sp_daily_minute.setSuffix(" 分")
        self.cmb_daily_scope = QComboBox()
        self.cmb_daily_scope.addItem("昨天（yesterday）", "yesterday")
        self.cmb_daily_scope.addItem("今天（today）", "today")
        idx_scope = self.cmb_daily_scope.findData(str(cfg.get("daily_scope") or "yesterday"))
        self.cmb_daily_scope.setCurrentIndex(max(0, idx_scope))
        r1.addWidget(self.chk_daily_enabled)
        r1.addWidget(QLabel("每天"))
        r1.addWidget(self.sp_daily_hour)
        r1.addWidget(self.sp_daily_minute)
        r1.addWidget(self.cmb_daily_scope)
        r1.addStretch()
        q1.addLayout(r1)
        r1b = QHBoxLayout()
        self.chk_daily_inc_cameras = QCheckBox("摄像头汇总")
        self.chk_daily_inc_cameras.setChecked(bool(cfg.get("daily_include_cameras", True)))
        self.chk_daily_inc_failures = QCheckBox("失败明细")
        self.chk_daily_inc_failures.setChecked(bool(cfg.get("daily_include_failures", True)))
        self.chk_daily_inc_system = QCheckBox("系统状态")
        self.chk_daily_inc_system.setChecked(bool(cfg.get("daily_include_system", True)))
        r1b.addWidget(QLabel("日报附加："))
        r1b.addWidget(self.chk_daily_inc_cameras)
        r1b.addWidget(self.chk_daily_inc_failures)
        r1b.addWidget(self.chk_daily_inc_system)
        r1b.addStretch()
        q1.addLayout(r1b)
        l2.addWidget(g1)

        g2 = QGroupBox("② 失败与异常告警")
        q2 = QVBoxLayout(g2)
        q2.setContentsMargins(10, 8, 10, 8)
        q2.setSpacing(6)
        r2 = QHBoxLayout()
        self.chk_fail_pull = QCheckBox("拉流失败")
        self.chk_fail_pull.setChecked(bool(cfg.get("fail_pull_enabled", True)))
        self.chk_fail_upload = QCheckBox("上传失败")
        self.chk_fail_upload.setChecked(bool(cfg.get("fail_upload_enabled", True)))
        self.chk_fail_verify = QCheckBox("云端校验失败")
        self.chk_fail_verify.setChecked(bool(cfg.get("fail_verify_enabled", True)))
        r2.addWidget(self.chk_fail_pull)
        r2.addWidget(self.chk_fail_upload)
        r2.addWidget(self.chk_fail_verify)
        r2.addStretch()
        q2.addLayout(r2)
        r2b = QHBoxLayout()
        self.sp_fail_merge = QSpinBox()
        self.sp_fail_merge.setRange(1, 60)
        self.sp_fail_merge.setValue(int(cfg.get("fail_merge_minutes", 5) or 5))
        self.sp_fail_merge.setSuffix(" 分钟合并窗口")
        self.sp_fail_threshold = QSpinBox()
        self.sp_fail_threshold.setRange(1, 20)
        self.sp_fail_threshold.setValue(int(cfg.get("fail_threshold", 2) or 2))
        self.sp_fail_threshold.setSuffix(" 次失败后合并推送")
        r2b.addWidget(QLabel("防刷屏："))
        r2b.addWidget(self.sp_fail_merge)
        r2b.addWidget(self.sp_fail_threshold)
        r2b.addStretch()
        q2.addLayout(r2b)
        l2.addWidget(g2)

        g3 = QGroupBox("③ 系统紧急告警（穿透免打扰）")
        q3 = QVBoxLayout(g3)
        q3.setContentsMargins(10, 8, 10, 8)
        q3.setSpacing(6)
        r3 = QHBoxLayout()
        self.chk_urgent_auth = QCheckBox("登录态过期")
        self.chk_urgent_auth.setChecked(bool(cfg.get("urgent_auth_enabled", True)))
        self.chk_urgent_disk = QCheckBox("磁盘不足")
        self.chk_urgent_disk.setChecked(bool(cfg.get("urgent_disk_enabled", True)))
        self.chk_urgent_cache = QCheckBox("缓存≥85%")
        self.chk_urgent_cache.setChecked(bool(cfg.get("urgent_cache_enabled", True)))
        r3.addWidget(QLabel("紧急类型："))
        r3.addWidget(self.chk_urgent_auth)
        r3.addWidget(self.chk_urgent_disk)
        r3.addWidget(self.chk_urgent_cache)
        r3.addStretch()
        q3.addLayout(r3)
        r3b = QHBoxLayout()
        self.ed_at_mobiles = QLineEdit(str(cfg.get("at_mobiles") or ""))
        self.ed_at_mobiles.setPlaceholderText("逗号分隔手机号，如 138****8000,139****9000")
        self.chk_at_all = QCheckBox("@所有人")
        self.chk_at_all.setChecked(bool(cfg.get("at_all")))
        r3b.addWidget(QLabel("@成员："))
        r3b.addWidget(self.ed_at_mobiles, 1)
        r3b.addWidget(self.chk_at_all)
        q3.addLayout(r3b)
        l2.addWidget(g3)

        g4 = QGroupBox("④ 成功事件与夜间免打扰")
        q4 = QVBoxLayout(g4)
        q4.setContentsMargins(10, 8, 10, 8)
        q4.setSpacing(6)
        r4 = QHBoxLayout()
        self.chk_ok_cold = QCheckBox("整日冷备份完成")
        self.chk_ok_cold.setChecked(bool(cfg.get("ok_cold_done_enabled", True)))
        self.chk_ok_recovery = QCheckBox("崩溃续传补齐")
        self.chk_ok_recovery.setChecked(bool(cfg.get("ok_recovery_done_enabled", True)))
        self.chk_ok_slice = QCheckBox("单片落云（默认关闭）")
        self.chk_ok_slice.setChecked(bool(cfg.get("ok_each_slice_enabled", False)))
        r4.addWidget(QLabel("成功通知："))
        r4.addWidget(self.chk_ok_cold)
        r4.addWidget(self.chk_ok_recovery)
        r4.addWidget(self.chk_ok_slice)
        r4.addStretch()
        q4.addLayout(r4)
        r4b = QHBoxLayout()
        self.chk_quiet_enabled = QCheckBox("开启夜间免打扰")
        self.chk_quiet_enabled.setChecked(bool(cfg.get("quiet_enabled", True)))
        self.sp_quiet_start = QSpinBox()
        self.sp_quiet_start.setRange(0, 23)
        self.sp_quiet_start.setValue(int(cfg.get("quiet_start_hour", 23) or 0))
        self.sp_quiet_end = QSpinBox()
        self.sp_quiet_end.setRange(0, 23)
        self.sp_quiet_end.setValue(int(cfg.get("quiet_end_hour", 7) or 0))
        r4b.addWidget(self.chk_quiet_enabled)
        r4b.addWidget(QLabel("从"))
        r4b.addWidget(self.sp_quiet_start)
        r4b.addWidget(QLabel("点 至"))
        r4b.addWidget(self.sp_quiet_end)
        r4b.addWidget(QLabel("点（支持跨午夜）"))
        r4b.addStretch()
        q4.addLayout(r4b)
        l2.addWidget(g4)
        l2.addStretch()
        self.tabs.addTab(t2, "2. 分类推送策略与免打扰")

        # ---- Tab 3：钉钉卡片消息预览 ----
        t3 = QWidget()
        l3 = QVBoxLayout(t3)
        l3.setContentsMargins(14, 12, 14, 10)
        l3.setSpacing(8)
        lbl_pv = QLabel("当前真实当日日报 Markdown 预览（与实际推送共用同一套模板）")
        lbl_pv.setStyleSheet("font-size:12px; font-weight:600; color:#1D1D1F;")
        l3.addWidget(lbl_pv)
        self.txt_preview = QPlainTextEdit()
        self.txt_preview.setReadOnly(True)
        self.txt_preview.setStyleSheet(
            "background:#FFFFFF; border:1px solid #E5E5EA; border-radius:8px; "
            "font-family:Consolas,'Microsoft YaHei UI',monospace; font-size:12px; color:#1D1D1F;"
        )
        l3.addWidget(self.txt_preview, 1)
        self.tabs.addTab(t3, "3. 钉钉卡片消息预览")
        self.tabs.currentChanged.connect(lambda _i: self._update_preview())

        row_btn = QHBoxLayout()
        self.btn_test = _btn("发送测试消息", "soft", self._send_test, "upload")
        row_btn.addWidget(self.btn_test)
        row_btn.addStretch()
        self.btn_cancel = _btn("取消", "", self.reject)
        self.btn_save = _btn("保存设置", "primary", self._save, "check")
        row_btn.addWidget(self.btn_cancel)
        row_btn.addWidget(self.btn_save)
        lay.addLayout(row_btn)

        self._update_preview()

    def _last_push_state_text(self) -> str:
        try:
            st = self.notifier.status()
            lr = st.get("last_result") or {}
            if lr:
                if lr.get("ok"):
                    return "上次推送：成功"
                return f"上次推送：失败（{lr.get('errcode') or '-'}）"
            last_day = st.get("last_daily_sent_day") or ""
            return f"上次推送：日报 {last_day}" if last_day else "上次推送：暂无记录"
        except Exception:
            return "上次推送：暂无记录"

    def _toggle_secret(self):
        if self.ed_secret.echoMode() == QLineEdit.Password:
            self.ed_secret.setEchoMode(QLineEdit.Normal)
            self.btn_toggle_secret.setText("隐藏")
        else:
            self.ed_secret.setEchoMode(QLineEdit.Password)
            self.btn_toggle_secret.setText("显示")

    def _collect_config(self) -> dict:
        return {
            "enabled": self.chk_enabled.isChecked(),
            "webhook_url": self.ed_webhook.text().strip(),
            "secret": self.ed_secret.text().strip(),
            "keyword": self.ed_keyword.text().strip(),
            "daily_enabled": self.chk_daily_enabled.isChecked(),
            "daily_hour": self.sp_daily_hour.value(),
            "daily_minute": self.sp_daily_minute.value(),
            "daily_scope": self.cmb_daily_scope.currentData() or "yesterday",
            "daily_include_cameras": self.chk_daily_inc_cameras.isChecked(),
            "daily_include_failures": self.chk_daily_inc_failures.isChecked(),
            "daily_include_system": self.chk_daily_inc_system.isChecked(),
            "fail_pull_enabled": self.chk_fail_pull.isChecked(),
            "fail_upload_enabled": self.chk_fail_upload.isChecked(),
            "fail_verify_enabled": self.chk_fail_verify.isChecked(),
            "fail_merge_minutes": self.sp_fail_merge.value(),
            "fail_threshold": self.sp_fail_threshold.value(),
            "urgent_auth_enabled": self.chk_urgent_auth.isChecked(),
            "urgent_disk_enabled": self.chk_urgent_disk.isChecked(),
            "urgent_cache_enabled": self.chk_urgent_cache.isChecked(),
            "at_mobiles": self.ed_at_mobiles.text().strip(),
            "at_all": self.chk_at_all.isChecked(),
            "ok_cold_done_enabled": self.chk_ok_cold.isChecked(),
            "ok_recovery_done_enabled": self.chk_ok_recovery.isChecked(),
            "ok_each_slice_enabled": self.chk_ok_slice.isChecked(),
            "quiet_enabled": self.chk_quiet_enabled.isChecked(),
            "quiet_start_hour": self.sp_quiet_start.value(),
            "quiet_end_hour": self.sp_quiet_end.value(),
        }

    def _update_preview(self):
        try:
            date = time.strftime("%Y-%m-%d")
            report = {}
            if callable(self._report_provider):
                try:
                    report = self._report_provider(date) or {}
                except Exception:
                    report = {}
            if not report:
                report = {"date": date, "kpi": {}, "per_camera": [], "records": []}
            sys_st = {}
            if callable(self._sys_status_provider):
                try:
                    sys_st = self._sys_status_provider() or {}
                except Exception:
                    sys_st = {}
            _title, md = render_daily_markdown(report, sys_st)
            self.txt_preview.setPlainText(md)
        except Exception:
            self.txt_preview.setPlainText("暂无可用日报数据")

    def _send_test(self):
        self.btn_test.setEnabled(False)
        self.btn_test.setText("发送中...")

        def _work():
            try:
                res = self.notifier.send_test()
            except Exception as exc:
                res = {"ok": False, "errcode": -1, "errmsg": str(exc)}
            self._last_test_result = res
            self._test_bridge.call(lambda r=res: self._on_test_done(r))

        threading.Thread(target=_work, daemon=True, name="dingtalk-test").start()

    def _on_test_done(self, res: dict):
        self.btn_test.setEnabled(True)
        self.btn_test.setText("发送测试消息")
        self.lbl_push_state.setText(self._last_push_state_text())
        try:
            if res.get("ok"):
                QMessageBox.information(self, "测试成功", "钉钉测试消息已发送成功（errcode=0）")
            else:
                QMessageBox.warning(
                    self, "测试失败",
                    f"钉钉测试消息发送失败：errcode={res.get('errcode')}\n{res.get('errmsg') or ''}",
                )
        except Exception:
            pass

    def _save(self):
        cfg = self._collect_config()
        try:
            self.notifier.save_config(cfg)
        except Exception as exc:
            QMessageBox.critical(self, "保存失败", str(exc))
            return
        self.lbl_push_state.setText(self._last_push_state_text())
        if callable(self.on_saved):
            try:
                self.on_saved()
            except Exception:
                pass
        self.accept()


class MainWindow(QMainWindow):
    def __init__(self, guard: Optional[InstanceGuard] = None):
        super().__init__()
        self.guard = guard
        self.bridge = _UiBridge(self)
        self.setWindowTitle(f"{APP_NAME} v{APP_VERSION}")
        self.resize(1220, 760)
        self.setMinimumSize(1020, 640)
        ico_p = _asset_path("app.ico")
        if os.path.exists(ico_p):
            self.setWindowIcon(QIcon(ico_p))

        # 核心引擎
        self.data_dir = str(DATA_DIR)
        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(os.path.join(self.data_dir, "failed_uploads"), exist_ok=True)
        self.clients: dict[str, Yun139Client] = {}
        self.mounts: dict[str, dict] = {}
        self._mount_lock = threading.Lock()
        self._stop_all = False
        self._force_quit = False

        self.monthly_stats = MonthlyStats(os.path.join(self.data_dir, "transfer_stats.json"))
        self.board = TransferBoard(self.monthly_stats)
        self.transfer = DirectTransferEngine(
            data_dir=self.data_dir,
            board=self.board,
            client_getter=self.get_cloud_client,
            max_workers=2,
            log_cb=lambda m: log.info("%s", m),
        )
        self.yk = YdkjAccountPool(state_file=os.path.join(self.data_dir, "ydkj_state.json"))
        self.notifier = DingTalkNotifier(
            data_dir=self.data_dir,
            log_cb=lambda m: log.info("%s", m),
            auto_start=False,
        )
        self.backup = CameraBackupManager(
            data_dir=self.data_dir,
            yk=self.yk,
            transfer_engine=self.transfer,
            ffmpeg_getter=find_ffmpeg,
            log_cb=lambda m: log.info("%s", m),
            notifier=self.notifier,
        )
        self.notifier.report_provider = self.backup.get_daily_upload_report
        self.notifier.sys_status_provider = self.backup.get_system_status
        self._ur_date = time.strftime("%Y-%m-%d")
        self._ur_report: dict = {}
        self._ur_status_filter = "全部"
        self._ur_fail_filter = "全部"
        self._ur_dt_cat_filter = ""
        self._ur_cam_filter = ""
        self._ur_last_refresh = 0.0

        # 文件浏览器状态
        self._browser_account = ""
        self._browser_stack: list[tuple[str, str]] = [("/", "根目录")]
        self._browser_items: list[dict] = []
        self._quota_cache: dict[str, tuple[float, dict]] = {}
        self._bk_log_rows: list[dict] = []

        self._reload_cloud_clients()
        self._build_ui()
        self._setup_tray()
        self._switch_page(0)

        # 启动后自动恢复上次崩溃/退出前缓存在本地的未完成上传与下载
        if self.clients:
            self.transfer.recover_pending_tasks(default_cloud_root=self.backup._cloud_root())

        self.backup.start()
        threading.Thread(target=self._token_keeper_loop, daemon=True, name="token-keeper").start()

        self._timer = QTimer(self)
        self._timer.setInterval(1000)
        self._timer.timeout.connect(self._tick_ui)
        self._timer.start()

        QTimer.singleShot(300, lambda: self._refresh_browser(force=False))

    # ---------- 账号与 Token 保活 ----------

    def _reload_cloud_clients(self):
        accs = token_store.load_accounts(provider=PROVIDER_139)
        new_map: dict[str, Yun139Client] = {}
        for phone, item in accs.items():
            if phone in self.clients:
                cli = self.clients[phone]
                if cli.authorization != item.get("authorization"):
                    cli.apply_authorization(item["authorization"], user_domain_id=item.get("user_domain_id"))
                if item.get("router_info"):
                    cli.set_router_info(item["router_info"])
                new_map[phone] = cli
                continue
            try:
                cli = Yun139Client(
                    item["authorization"],
                    user_domain_id=item.get("user_domain_id"),
                    on_token_refreshed=token_store.update_account_token,
                )
                if item.get("router_info"):
                    cli.set_router_info(item["router_info"])
                new_map[phone] = cli
            except Exception as exc:
                log.warning("初始化移动云盘账号 %s 失败: %s", sanitize_log_text(phone), exc)
        self.clients = new_map
        if self._browser_account not in self.clients:
            self._browser_account = next(iter(self.clients.keys()), "")

    def get_cloud_client(self, account: Optional[str] = None) -> Optional[Yun139Client]:
        if account and account in self.clients:
            return self.clients[account]
        if self._browser_account and self._browser_account in self.clients:
            return self.clients[self._browser_account]
        return next(iter(self.clients.values()), None)

    def _token_keeper_loop(self):
        """每 15 分钟自动巡检续期：爱家 VSS <18h、sdToken <48h、移动云盘 <7天；每小时轻量 GC。"""
        time.sleep(10)
        last_gc = time.time()
        while not self._stop_all:
            if time.time() - last_gc >= 3600:
                try:
                    gc.collect()
                except Exception:
                    pass
                last_gc = time.time()
            try:
                if self.yk.logged_in():
                    if self.yk.refresh_vss_token(min_hours=18):
                        self.backup.auth_lost = False
                        log.info("[auth] 移动爱家 VSS token 已自动续期并替换落盘")
                    if self.yk.refresh_sd_token(min_hours=48):
                        self.backup.auth_lost = False
                        log.info("[auth] 移动爱家 sdToken 已自动续期并替换落盘")
            except Exception as exc:
                log.warning("[auth] 移动爱家续期异常: %s", exc)
            for acc, cli in list(self.clients.items()):
                try:
                    left = cli.token_days_left()
                    if left is not None and left < 7.0:
                        new_auth = cli.refresh_token()
                        token_store.update_account_token(acc, new_auth)
                        self.backup.cloud_auth_lost = False
                        log.info("[auth] 移动云盘账号 %s Token 已自动续期并替换落盘", sanitize_log_text(acc))
                except Exception as exc:
                    log.warning("[auth] 移动云盘账号 %s 续期失败: %s", sanitize_log_text(acc), exc)
            for _ in range(900):
                if self._stop_all:
                    return
                time.sleep(1)

    # ---------- 整体布局 ----------

    def _build_ui(self):
        central = QWidget()
        self.setCentralWidget(central)
        root = QHBoxLayout(central)
        root.setContentsMargins(0, 0, 0, 0)
        root.setSpacing(0)

        # 左侧 Apple macOS 侧边栏
        sidebar = QWidget()
        sidebar.setObjectName("Sidebar")
        sidebar.setFixedWidth(238)
        slay = QVBoxLayout(sidebar)
        slay.setContentsMargins(12, 18, 12, 12)
        slay.setSpacing(4)

        brand_row = QHBoxLayout()
        brand_row.setContentsMargins(6, 0, 4, 12)
        brand_row.setSpacing(10)
        lbl_logo = QLabel()
        lbl_logo.setPixmap(make_apple_brand_pixmap(32))
        lbl_logo.setFixedSize(32, 32)
        brand_row.addWidget(lbl_logo)
        brand_txt = QVBoxLayout()
        brand_txt.setSpacing(1)
        brand_title = QLabel("移动爱家")
        brand_title.setStyleSheet("font-size:15px; font-weight:700; color:#1D1D1F;")
        brand_sub = QLabel(f"监控备份助手 · v{APP_VERSION}")
        brand_sub.setStyleSheet("font-size:11px; color:#5F5F64;")
        brand_txt.addWidget(brand_title)
        brand_txt.addWidget(brand_sub)
        brand_row.addLayout(brand_txt)
        brand_row.addStretch()
        slay.addLayout(brand_row)

        self._nav_btns: list[QPushButton] = []
        self._nav_icon_names = ["cloud", "camera", "calendar", "transfer", "drive", "person"]
        nav_defs = [
            ("云盘文件", "cloud"),
            ("监控备份", "camera"),
            ("上传记录", "calendar"),
            ("传输队列", "transfer"),
            ("本地挂载", "drive"),
            ("账号与日志", "person"),
        ]
        for idx, (text, ic_name) in enumerate(nav_defs):
            b = QPushButton("  " + text)
            b.setObjectName("NavBtn")
            b.setIcon(sf_icon(ic_name, color="#6E6E73", size=16))
            b.setIconSize(QSize(16, 16))
            b.setCursor(Qt.PointingHandCursor)
            b.clicked.connect(lambda _checked=False, i=idx: self._switch_page(i))
            slay.addWidget(b)
            self._nav_btns.append(b)

        slay.addStretch()

        # 左下角：Apple 极简分通道实时流量卡片 + 60秒波形图 + 缓存水位
        scard = QFrame()
        scard.setObjectName("SpeedCard")
        s_in = QVBoxLayout(scard)
        s_in.setContentsMargins(11, 10, 11, 10)
        s_in.setSpacing(5)

        tf_hdr_row = QHBoxLayout()
        tf_hdr_row.setSpacing(5)
        lbl_tf_ic = QLabel()
        lbl_tf_ic.setPixmap(sf_pixmap("activity", color="#007AFF", size=13))
        lbl_tf_hdr = QLabel("实时流量")
        lbl_tf_hdr.setStyleSheet("font-size:11px; font-weight:600; color:#1D1D1F;")
        tf_hdr_row.addWidget(lbl_tf_ic)
        tf_hdr_row.addWidget(lbl_tf_hdr)
        tf_hdr_row.addStretch()
        s_in.addLayout(tf_hdr_row)

        self.sparkline = MiniTrafficSparkline()
        s_in.addWidget(self.sparkline)

        self.lbl_side_cloud_spd = QLabel("● 云盘  ↑ 0 B/s  ↓ 0 B/s")
        self.lbl_side_cloud_spd.setStyleSheet("font-size:11px; font-weight:600; color:#007AFF;")
        self.lbl_side_cloud_day = QLabel("今日 ↑ 0 B · ↓ 0 B")
        self.lbl_side_cloud_day.setStyleSheet("font-size:10px; color:#6E6E73;")

        self.lbl_side_ydkj_spd = QLabel("● 爱家  ↓ 0 B/s")
        self.lbl_side_ydkj_spd.setStyleSheet("font-size:11px; font-weight:600; color:#C93400;")
        self.lbl_side_ydkj_day = QLabel("今日拉流 0 B")
        self.lbl_side_ydkj_day.setStyleSheet("font-size:10px; color:#6E6E73;")

        self.lbl_side_cache = QLabel("本地缓存  0 B / 10 GB")
        self.lbl_side_cache.setWordWrap(True)
        self.lbl_side_cache.setStyleSheet("font-size:10px; font-weight:600; color:#248A3D; margin-top:2px;")

        self.pb_side_cache = QProgressBar()
        self.pb_side_cache.setRange(0, 100)
        self.pb_side_cache.setValue(0)
        self.pb_side_cache.setTextVisible(False)
        self.pb_side_cache.setFixedHeight(4)

        s_in.addWidget(self.lbl_side_cloud_spd)
        s_in.addWidget(self.lbl_side_cloud_day)
        s_in.addWidget(self.lbl_side_ydkj_spd)
        s_in.addWidget(self.lbl_side_ydkj_day)
        s_in.addWidget(self.lbl_side_cache)
        s_in.addWidget(self.pb_side_cache)
        slay.addWidget(scard)

        # 左下角极简来源与署名（点击署名跳转公开 GitHub 仓库）
        self.lbl_github_credit = QLabel(
            f'GitHub · <a href="{GITHUB_REPO_URL}" '
            f'style="color:#007AFF; text-decoration:none; font-weight:600;">{GITHUB_AUTHOR}</a>'
            f' · v{APP_VERSION}'
        )
        self.lbl_github_credit.setOpenExternalLinks(True)
        self.lbl_github_credit.setTextInteractionFlags(Qt.TextBrowserInteraction)
        self.lbl_github_credit.setCursor(Qt.PointingHandCursor)
        self.lbl_github_credit.setAlignment(Qt.AlignCenter)
        self.lbl_github_credit.setStyleSheet("font-size:10.5px; color:#6E6E73; padding-top:4px;")
        self.lbl_github_credit.setToolTip(f"打开 GitHub 公开仓库：{GITHUB_REPO_URL}")
        slay.addWidget(self.lbl_github_credit)
        root.addWidget(sidebar)

        # 右侧页面堆栈
        self.stack = QStackedWidget()
        root.addWidget(self.stack, 1)

        self.stack.addWidget(self._build_page_files())
        self.stack.addWidget(self._build_page_backup())
        self.stack.addWidget(self._build_page_upload_records())
        self.stack.addWidget(self._build_page_transfers())
        self.stack.addWidget(self._build_page_mount())
        self.stack.addWidget(self._build_page_accounts())

    def _switch_page(self, idx: int):
        self.stack.setCurrentIndex(idx)
        for i, b in enumerate(self._nav_btns):
            active = (i == idx)
            b.setProperty("active", "true" if active else "false")
            b.setIcon(sf_icon(self._nav_icon_names[i], color="#007AFF" if active else "#6E6E73", size=16))
            b.style().unpolish(b)
            b.style().polish(b)
        if idx == 0:
            self._sync_account_combos()
        elif idx == 1:
            self._sync_account_combos()
            self._refresh_backup_ui()
        elif idx == 2:
            self._refresh_upload_records_ui(force=True)
        elif idx == 3:
            self._refresh_transfers_ui(update_sidebar=False)
        elif idx == 4:
            self._refresh_mount_cards()
        elif idx == 5:
            self._refresh_accounts_table()

    # ---------- 页面 0：云盘文件直传 ----------

    def _build_page_files(self) -> QWidget:
        page = QWidget()
        lay = QVBoxLayout(page)
        lay.setContentsMargins(20, 18, 20, 18)
        lay.setSpacing(12)

        # 顶栏卡片
        top = _make_card()
        tlay = QHBoxLayout(top)
        tlay.setContentsMargins(16, 12, 16, 12)
        tlay.addWidget(QLabel("当前移动云盘："))
        self.cmb_file_acc = QComboBox()
        self.cmb_file_acc.setMinimumWidth(160)
        self.cmb_file_acc.currentTextChanged.connect(self._on_file_account_changed)
        tlay.addWidget(self.cmb_file_acc)
        self.lbl_quota = QLabel("空间：-")
        self.lbl_quota.setToolTip("登录移动云盘账号后可查看空间用量")
        self.lbl_quota.setStyleSheet("color:#6E6E73; font-size:12px; margin-left:10px;")
        tlay.addWidget(self.lbl_quota)
        tlay.addStretch()
        self.ed_search = QLineEdit()
        self.ed_search.setPlaceholderText("筛选当前目录...")
        self.ed_search.setFixedWidth(210)
        self.ed_search.textChanged.connect(self._render_browser_items)
        tlay.addWidget(self.ed_search)
        lay.addWidget(top)

        # 操作工具栏 + 表格卡片
        card = _make_card()
        clay = QVBoxLayout(card)
        clay.setContentsMargins(16, 14, 16, 14)
        clay.setSpacing(10)

        bar = QHBoxLayout()
        bar.setSpacing(8)
        bar.addWidget(_btn("上传文件", "primary", self._action_upload_files, "upload"))
        bar.addWidget(_btn("上传文件夹", "soft", self._action_upload_folder, "folder"))
        bar.addWidget(_btn("下载", "soft", self._action_download_selected, "download"))
        bar.addWidget(_btn("新建文件夹", "", self._action_mkdir, "folder_plus"))
        bar.addWidget(_btn("重命名", "", self._action_rename, "edit"))
        bar.addWidget(_btn("移入回收站", "danger", self._action_trash, "trash"))
        bar.addStretch()
        clay.addLayout(bar)

        nav = QHBoxLayout()
        nav.addWidget(_btn("上一级", "", self._browser_go_up, "up"))
        nav.addWidget(_btn("刷新", "", lambda: self._refresh_browser(force=True), "refresh"))
        self.lbl_path = QLabel("/")
        self.lbl_path.setStyleSheet("font-weight:600; color:#1D1D1F; font-size:13px; margin-left:8px;")
        nav.addWidget(self.lbl_path, 1)
        clay.addLayout(nav)

        self.tbl_files = QTableWidget()
        _style_table(self.tbl_files, ["名称", "类型", "大小", "修改时间"], stretch_cols=(0,), center_cols=(1,))
        if self.tbl_files.horizontalHeaderItem(2) is not None:
            self.tbl_files.horizontalHeaderItem(2).setTextAlignment(Qt.AlignRight | Qt.AlignVCenter)
        self.tbl_files.setSelectionMode(QTableWidget.ExtendedSelection)
        self.tbl_files.cellDoubleClicked.connect(self._on_file_double_click)
        clay.addWidget(self.tbl_files, 1)

        self.lbl_files_foot = QLabel("共 0 项 · 全程通过移动云盘直传通道，无需挂载盘")
        self.lbl_files_foot.setStyleSheet("color:#6E6E73; font-size:11px;")
        clay.addWidget(self.lbl_files_foot)
        lay.addWidget(card, 1)
        return page

    def _current_cloud_dir(self) -> tuple[str, str]:
        fid = self._browser_stack[-1][0]
        names = [nm for _, nm in self._browser_stack[1:]]
        return fid, ("/" + "/".join(names) if names else "/")

    def _on_file_account_changed(self, acc: str):
        if not acc or acc == self._browser_account:
            return
        self._browser_account = acc
        self._browser_stack = [("/", "根目录")]
        self._refresh_browser(force=True)

    def _browser_go_up(self):
        if len(self._browser_stack) > 1:
            self._browser_stack.pop()
            self._refresh_browser(force=False)

    def _refresh_browser(self, force: bool = False):
        self._sync_account_combos()
        client = self.get_cloud_client(self._browser_account)
        if client is None:
            self._browser_items = []
            self._render_browser_items()
            self.lbl_quota.setText("请先登录移动云盘")
            self.lbl_quota.setToolTip("请先在「账号与系统日志」登录中国移动云盘")
            return
        self._browser_account = client.account
        fid, cpath = self._current_cloud_dir()
        self.lbl_path.setText(f"路径：{cpath}  （加载中...）")

        def _work():
            try:
                resolver = self.transfer.get_resolver(client)
                items = resolver.list_dir(fid, force=force)
                items.sort(key=lambda it: (0 if it.get("type") == "folder" else 1, (it.get("name") or "").lower()))
                cached_q = self._quota_cache.get(client.account)
                if not force and cached_q and time.time() - cached_q[0] < 60:
                    q_info = cached_q[1]
                else:
                    q_info = client.quota()
                    self._quota_cache[client.account] = (time.time(), q_info)

                def _done():
                    self._browser_items = items
                    self.lbl_path.setText(f"路径：{cpath}")
                    if q_info and q_info.get("totalSize"):
                        tot = q_info["totalSize"]
                        free = q_info.get("freeSize", 0)
                        used = max(0, tot - free)
                        self.lbl_quota.setText(f"已用 {fmt_bytes(used)} / 共 {fmt_bytes(tot)}（剩余 {fmt_bytes(free)}）")
                    self._render_browser_items()

                self.bridge.call(_done)
            except Exception as exc:
                self.bridge.call(lambda e=exc: self.lbl_path.setText(f"路径：{cpath}  [加载失败: {str(e)[:50]}]"))

        threading.Thread(target=_work, daemon=True).start()

    def _render_browser_items(self):
        kw = self.ed_search.text().strip().lower()
        filtered = []
        for idx, it in enumerate(self._browser_items):
            nm = it.get("name") or ""
            if kw and kw not in nm.lower():
                continue
            filtered.append((idx, it))
        self.tbl_files.setRowCount(len(filtered))
        for r, (orig_idx, it) in enumerate(filtered):
            nm = it.get("name") or ""
            is_dir = it.get("type") == "folder"
            it0 = QTableWidgetItem(nm)
            it0.setData(Qt.UserRole, orig_idx)
            tp = "文件夹" if is_dir else (os.path.splitext(nm)[1].lstrip(".").upper() or "文件")
            sz = "-" if is_dir else fmt_bytes(int(it.get("size") or 0))
            upd = fmt_ts_str(it.get("updatedAt") or it.get("updateTime") or it.get("createdAt"))
            self.tbl_files.setItem(r, 0, it0)
            it_tp = QTableWidgetItem(tp)
            it_tp.setTextAlignment(Qt.AlignCenter)
            self.tbl_files.setItem(r, 1, it_tp)
            it_sz = QTableWidgetItem(sz)
            it_sz.setTextAlignment(Qt.AlignRight | Qt.AlignVCenter)
            self.tbl_files.setItem(r, 2, it_sz)
            self.tbl_files.setItem(r, 3, QTableWidgetItem(upd))
        self.lbl_files_foot.setText(f"共 {len(filtered)} 项 · 移动云盘直传通道（支持 SHA256 秒传与断点续传）")

    def _selected_browser_items(self) -> list[dict]:
        rows = sorted({ix.row() for ix in self.tbl_files.selectedIndexes()})
        out = []
        for r in rows:
            item = self.tbl_files.item(r, 0)
            if item is not None:
                orig = item.data(Qt.UserRole)
                if orig is not None and orig < len(self._browser_items):
                    out.append(self._browser_items[orig])
        return out

    def _on_file_double_click(self, row: int, _col: int):
        item = self.tbl_files.item(row, 0)
        if item is None:
            return
        it = self._browser_items[item.data(Qt.UserRole)]
        if it.get("type") == "folder":
            self._browser_stack.append((it["fileId"], it["name"]))
            self.ed_search.clear()
            self._refresh_browser(force=False)
        else:
            self._action_download_selected()

    def _action_upload_files(self):
        client = self.get_cloud_client(self._browser_account)
        if not client:
            QMessageBox.warning(self, "提示", "请先登录中国移动云盘账号")
            return
        paths, _ = QFileDialog.getOpenFileNames(self, "选择要直传上传的文件")
        if not paths:
            return
        fid, cpath = self._current_cloud_dir()
        for fp in paths:
            self.transfer.enqueue_upload_file(fp, cpath, account=client.account, parent_id=fid, scope="normal")
        self._switch_page(3)

    def _action_upload_folder(self):
        client = self.get_cloud_client(self._browser_account)
        if not client:
            QMessageBox.warning(self, "提示", "请先登录中国移动云盘账号")
            return
        folder = QFileDialog.getExistingDirectory(self, "选择要上传的本地文件夹")
        if not folder:
            return
        _fid, cpath = self._current_cloud_dir()
        n = self.transfer.enqueue_upload_folder(folder, cpath, account=client.account)
        if n == 0:
            QMessageBox.information(self, "提示", "所选文件夹为空")
            return
        self._switch_page(3)

    def _action_download_selected(self):
        client = self.get_cloud_client(self._browser_account)
        sel = self._selected_browser_items()
        if not client or not sel:
            QMessageBox.information(self, "提示", "请先选中要下载的文件或文件夹")
            return
        dest = QFileDialog.getExistingDirectory(self, "选择本地下载保存目录")
        if not dest:
            return
        _fid, cpath = self._current_cloud_dir()

        def _work():
            for it in sel:
                if it.get("type") == "folder":
                    self.transfer.enqueue_download_folder(
                        it["fileId"], it["name"], dest, cloud_prefix=cpath, account=client.account
                    )
                else:
                    self.transfer.enqueue_download_file(
                        it["fileId"],
                        it["name"],
                        int(it.get("size") or 0),
                        dest,
                        cloud_path=f"{cpath.rstrip('/')}/{it['name']}",
                        account=client.account,
                    )
            self.bridge.call(lambda: self._switch_page(3))

        threading.Thread(target=_work, daemon=True).start()

    def _action_mkdir(self):
        client = self.get_cloud_client(self._browser_account)
        if not client:
            return
        name, ok = QInputDialog.getText(self, "新建文件夹", "请输入文件夹名称：")
        if not ok or not name.strip():
            return
        fid, _ = self._current_cloud_dir()

        def _work():
            try:
                client.create_folder(fid, name.strip())
                self.transfer.get_resolver(client).invalidate(parent_id=fid)
                self.bridge.call(lambda: self._refresh_browser(force=True))
            except Exception as exc:
                self.bridge.call(lambda e=exc: QMessageBox.critical(self, "新建失败", str(e)))

        threading.Thread(target=_work, daemon=True).start()

    def _action_rename(self):
        client = self.get_cloud_client(self._browser_account)
        sel = self._selected_browser_items()
        if not client or len(sel) != 1:
            QMessageBox.information(self, "提示", "请选中单个文件或文件夹")
            return
        it = sel[0]
        new_name, ok = QInputDialog.getText(self, "重命名", "新名称：", text=it["name"])
        if not ok or not new_name.strip() or new_name.strip() == it["name"]:
            return
        fid, _ = self._current_cloud_dir()

        def _work():
            try:
                client.rename(it["fileId"], new_name.strip())
                self.transfer.get_resolver(client).invalidate(parent_id=fid)
                self.bridge.call(lambda: self._refresh_browser(force=True))
            except Exception as exc:
                self.bridge.call(lambda e=exc: QMessageBox.critical(self, "重命名失败", str(e)))

        threading.Thread(target=_work, daemon=True).start()

    def _action_trash(self):
        client = self.get_cloud_client(self._browser_account)
        sel = self._selected_browser_items()
        if not client or not sel:
            return
        if QMessageBox.question(self, "移入回收站", f"确定将选中的 {len(sel)} 项移入移动云盘回收站？") != QMessageBox.Yes:
            return
        fid, _ = self._current_cloud_dir()
        ids = [it["fileId"] for it in sel]

        def _work():
            try:
                client.trash(ids)
                self.transfer.get_resolver(client).invalidate(parent_id=fid)
                self.bridge.call(lambda: self._refresh_browser(force=True))
            except Exception as exc:
                self.bridge.call(lambda e=exc: QMessageBox.critical(self, "删除失败", str(e)))

        threading.Thread(target=_work, daemon=True).start()

    # ---------- 页面 1：监控自动备份 ----------

    def _build_page_backup(self) -> QWidget:
        page = QWidget()
        lay = QVBoxLayout(page)
        lay.setContentsMargins(20, 16, 20, 16)
        lay.setSpacing(10)

        # 第 1 步（最顶部）：初始化配置三卡（1.爱家账号 → 2.目标云盘 → 3.一键推荐与设置）
        row_cards = QHBoxLayout()
        row_cards.setSpacing(12)

        # 卡 1：第 1 步 · 移动爱家账号
        c1 = _make_card()
        l1 = QVBoxLayout(c1)
        l1.setContentsMargins(14, 12, 14, 12)
        l1.setSpacing(8)
        l1.addLayout(_step_header("1", "爱家账号"))
        self.lbl_yk_state = QLabel("未登录")
        self.lbl_yk_state.setWordWrap(True)
        self.lbl_yk_state.setStyleSheet("font-size:12px; color:#6E6E73;")
        l1.addWidget(self.lbl_yk_state)
        r1 = QHBoxLayout()
        r1.setSpacing(8)
        r1.addWidget(_btn("扫码添加", "primary", self._open_ydkj_qr, "qrcode"))
        r1.addWidget(_btn("网页导入", "", self._open_ydkj_web_import, "globe"))
        l1.addLayout(r1)
        row_cards.addWidget(c1, 1)

        # 卡 2：第 2 步 · 目标移动云盘
        c2 = _make_card()
        l2 = QVBoxLayout(c2)
        l2.setContentsMargins(14, 12, 14, 12)
        l2.setSpacing(8)
        l2.addLayout(_step_header("2", "云盘目标"))
        self.cmb_bk_acc = QComboBox()
        self.cmb_bk_acc.currentTextChanged.connect(self._on_bk_account_changed)
        l2.addWidget(self.cmb_bk_acc)
        self.lbl_bk_channel = QLabel("检测中...")
        self.lbl_bk_channel.setStyleSheet("font-size:12px; color:#248A3D; font-weight:500;")
        l2.addWidget(self.lbl_bk_channel)
        row_cards.addWidget(c2, 1)

        # 卡 3：第 3 步 · 初始化推荐与参数设置
        c3 = _make_card()
        l3 = QVBoxLayout(c3)
        l3.setContentsMargins(14, 12, 14, 12)
        l3.setSpacing(8)
        l3.addLayout(_step_header("3", "参数配置"))
        lbl_rec_hint = QLabel("自动读取台数与实测码率")
        lbl_rec_hint.setStyleSheet("font-size:12px; color:#6E6E73;")
        l3.addWidget(lbl_rec_hint)
        r3_init = QHBoxLayout()
        r3_init.setSpacing(8)
        r3_init.addWidget(_btn("智能推荐", "primary", self._bk_open_bw_calc, "sparkles"))
        r3_init.addWidget(_btn("详细设置", "", self._bk_open_settings, "sliders"))
        l3.addLayout(r3_init)
        row_cards.addWidget(c3, 1)
        lay.addLayout(row_cards)

        # 第 4 步：备份方式与启动控制
        ctrl_card = _make_card()
        cl = QVBoxLayout(ctrl_card)
        cl.setContentsMargins(16, 12, 16, 12)
        cl.setSpacing(8)

        ctrl_top = QHBoxLayout()
        ctrl_top.setSpacing(12)
        ctrl_top.addLayout(_step_header("4", "备份方式"))
        self.rb_cont = QRadioButton("连续归档（推荐）")
        self.rb_cold = QRadioButton("整日冷备份")
        if (self.backup.get_config().get("mode") or "continuous") == "cold":
            self.rb_cold.setChecked(True)
        else:
            self.rb_cont.setChecked(True)
        self.rb_cont.toggled.connect(self._on_bk_mode_changed)
        ctrl_top.addWidget(self.rb_cont)
        ctrl_top.addWidget(self.rb_cold)
        ctrl_top.addStretch()
        self.lbl_bk_summary = QLabel("今日 0 成功 · 0 失败")
        self.lbl_bk_summary.setStyleSheet("font-size:12px; color:#6E6E73; font-weight:500;")
        ctrl_top.addWidget(self.lbl_bk_summary)
        cl.addLayout(ctrl_top)

        self.lbl_mode_desc = QLabel("")
        self.lbl_mode_desc.setWordWrap(True)
        self.lbl_mode_desc.setStyleSheet("font-size:11.5px; color:#6E6E73;")
        cl.addWidget(self.lbl_mode_desc)

        ctrl_btns = QHBoxLayout()
        ctrl_btns.setSpacing(8)
        self.btn_bk_pause = _btn("开始自动备份", "primary", self._start_or_pause_backup, "play")
        ctrl_btns.addWidget(self.btn_bk_pause)
        self.btn_cont_scan = _btn("扫描补漏", "soft", self._bk_scan_now, "search")
        ctrl_btns.addWidget(self.btn_cont_scan)
        self.btn_mode_action = _btn("抢救 1-2 天", "warn", self._bk_mode_secondary_action, "bolt")
        ctrl_btns.addWidget(self.btn_mode_action)

        # 维护菜单：仅保留与主按钮零重叠的通用事后维护项
        btn_tools = QPushButton("维护  ")
        btn_tools.setIcon(sf_icon("more", color="#3A3A3C", size=14))
        btn_tools.setIconSize(QSize(14, 14))
        btn_tools.setCursor(Qt.PointingHandCursor)
        tools_menu = QMenu(btn_tools)
        tools_menu.addAction("重传失败片段", self._bk_requeue_missing)
        tools_menu.addAction("复查云端文件完整性", self._bk_verify_cloud)
        tools_menu.addAction("清理并重拉云盘碎片小片 (<10分钟)", self._bk_cleanup_short_fragments)
        tools_menu.addSeparator()
        tools_menu.addAction("立即续传本地缓存", self._manual_recover_cache)
        tools_menu.addAction("打开本地缓存目录", lambda: os.startfile(self.transfer.staging_dir))
        tools_menu.addSeparator()
        tools_menu.addAction("清理云端过期录像", self._bk_cleanup_cloud)
        btn_tools.setMenu(tools_menu)
        ctrl_btns.addWidget(btn_tools)
        ctrl_btns.addStretch()
        self.btn_force_up = _btn("立即放行上传", "warn", self._toggle_force_upload, "bolt")
        self.btn_force_up.setVisible(False)
        ctrl_btns.addWidget(self.btn_force_up)
        cl.addLayout(ctrl_btns)
        lay.addWidget(ctrl_card)

        # 防崩溃本地缓存精简状态条
        cban = QFrame()
        cban.setObjectName("CacheBanner")
        cbl = QHBoxLayout(cban)
        cbl.setContentsMargins(14, 8, 14, 8)
        cbl.setSpacing(7)
        lbl_sh = QLabel()
        lbl_sh.setPixmap(sf_pixmap("shield", color="#248A3D", size=14))
        cbl.addWidget(lbl_sh)
        self.lbl_bk_cache = QLabel("本地防崩溃缓存：0 个 · 0 B / 10 GB · 后台实时直传")
        self.lbl_bk_cache.setStyleSheet("color:#1D1D1F; font-size:12px; font-weight:500;")
        cbl.addWidget(self.lbl_bk_cache, 1)
        lay.addWidget(cban)

        # 异常告警横幅（默认隐藏）
        self.frm_alert = QFrame()
        self.frm_alert.setObjectName("AlertBanner")
        al = QHBoxLayout(self.frm_alert)
        al.setContentsMargins(14, 8, 14, 8)
        self.lbl_bk_alert = QLabel("")
        self.lbl_bk_alert.setStyleSheet("color:#D70015; font-size:12px; font-weight:600;")
        al.addWidget(self.lbl_bk_alert)
        self.frm_alert.setVisible(False)
        lay.addWidget(self.frm_alert)

        # 下方现代化 Tab
        tabs = QTabWidget()

        # Tab 1: 活动拉流队列
        w_q = QWidget()
        lq = QVBoxLayout(w_q)
        lq.setContentsMargins(14, 12, 14, 12)
        qtop = QHBoxLayout()
        self.lbl_bk_qinfo = QLabel("拉流排队：0 片")
        self.lbl_bk_qinfo.setStyleSheet("color:#6E6E73; font-size:12px;")
        qtop.addWidget(self.lbl_bk_qinfo)
        qtop.addStretch()
        qtop.addWidget(_btn("清空待拉流队列", "", self._bk_clear_queue))
        lq.addLayout(qtop)
        self.tbl_bk_q = QTableWidget()
        _style_table(self.tbl_bk_q, ["摄像头", "录像时段", "当前阶段", "进度"], stretch_cols=(0, 1), center_cols=(2, 3))
        lq.addWidget(self.tbl_bk_q)
        tabs.addTab(w_q, "拉流队列")

        # Tab 2: 备份记录
        w_l = QWidget()
        ll = QVBoxLayout(w_l)
        ll.setContentsMargins(14, 12, 14, 12)
        ltop = QHBoxLayout()
        ltop.addWidget(_btn("重下选中片段", "warn", self._bk_redownload_selected, "refresh"))
        ltop.addWidget(_btn("刷新记录", "", self._refresh_bk_logs, "refresh"))
        ltop.addStretch()
        ll.addLayout(ltop)
        self.tbl_bk_log = QTableWidget()
        _style_table(self.tbl_bk_log, ["时间", "摄像头", "录像时段", "大小", "状态", "云端路径 / 说明"], stretch_cols=(5,), center_cols=(3, 4))
        ll.addWidget(self.tbl_bk_log)
        tabs.addTab(w_l, "归档记录")

        # Tab 3: 摄像头列表
        w_d = QWidget()
        ld = QVBoxLayout(w_d)
        ld.setContentsMargins(14, 12, 14, 12)
        dtop = QHBoxLayout()
        dtop.addWidget(_btn("刷新摄像头", "soft", self._refresh_cameras, "refresh"))
        dtop.addStretch()
        ld.addLayout(dtop)
        self.tbl_cams = QTableWidget()
        _style_table(self.tbl_cams, ["摄像头名称", "MAC / 设备ID", "所属爱家账号", "云存储状态", "在线状态"], stretch_cols=(0, 1), center_cols=(3, 4))
        ld.addWidget(self.tbl_cams)
        tabs.addTab(w_d, "摄像头列表")

        lay.addWidget(tabs, 1)
        return page

    def _on_bk_account_changed(self, text: str):
        if not text:
            return
        acc = "" if text.startswith("自动") else text
        self.backup.set_config({"target_account": acc})
        self._refresh_backup_ui()

    def _on_bk_mode_changed(self):
        mode = "continuous" if self.rb_cont.isChecked() else "cold"
        self.backup.set_config({"mode": mode})
        self._refresh_backup_ui()

    def _start_or_pause_backup(self):
        cfg = self.backup.get_config()
        ready = self.yk.logged_in() and bool(self.backup.resolve_target())
        running = ready and bool(cfg.get("enabled", True)) and not bool(cfg.get("paused", False))
        if running:
            self.backup.set_paused(True)
            self._refresh_backup_ui()
            return

        # 启动前按步骤 1 -> 2 引导校验，绝不让用户摸不着头脑
        if not self.yk.logged_in():
            if QMessageBox.question(
                self, "第 ① 步尚未完成", "尚未登录移动爱家摄像头账号，是否现在扫码添加？"
            ) == QMessageBox.Yes:
                self._open_ydkj_qr()
            return
        if not self.backup.resolve_target():
            if QMessageBox.question(
                self, "第 ② 步尚未完成", "尚未登录中国移动云盘账号，是否现在登录？"
            ) == QMessageBox.Yes:
                self._open_139_login()
            return

        mode = "continuous" if self.rb_cont.isChecked() else "cold"
        self.backup.set_config({"enabled": True, "mode": mode, "day_auto": (mode == "cold") or bool(cfg.get("day_auto", True))})
        self.backup.set_paused(False)
        self._refresh_backup_ui()
        if mode == "continuous":
            self._bk_scan_now(show_dialog=False)
        else:
            hr = int(self.backup.get_config().get("day_hour", 1) or 0)
            if QMessageBox.question(
                self,
                "整日冷备份已启动",
                f"已开启「整日冷备份」（每天 {hr:02d}:00 自动拉取前一日录像）。\n是否现在立即开始备份昨天的全天录像？",
            ) == QMessageBox.Yes:
                ds = time.strftime("%Y-%m-%d", time.localtime(time.time() - 86400))
                threading.Thread(target=lambda: self.backup.backup_day(ds), daemon=True).start()

    def _bk_mode_secondary_action(self):
        if self.rb_cold.isChecked():
            self._bk_cold_day()
        else:
            self._bk_rescue_earliest()

    def _toggle_bk_pause(self):
        self._start_or_pause_backup()

    def _manual_recover_cache(self):
        r = self.transfer.recover_pending_tasks(default_cloud_root=self.backup._cloud_root())
        n = self.transfer.resume_all()
        QMessageBox.information(
            self,
            "本地缓存续传",
            f"已扫描本地防崩溃缓存：\n新恢复待传任务 {r['uploads']} 个，断点下载 {r['downloads']} 个，继续暂停/失败任务 {n} 个。",
        )

    def _run_with_scan_dialog(
        self,
        title: str,
        icon_name: str,
        worker_fn,
        kpi_labels: tuple[str, str, str] = ("新入队", "已覆盖跳过", "录像段"),
        summary_fn=None,
    ):
        dlg = ScanProgressDialog(self, title=title, icon_name=icon_name, kpi_labels=kpi_labels)
        dlg.setModal(False)
        dlg.show()
        dlg.raise_()

        def _work():
            try:
                res = worker_fn(dlg.post_progress) or {}
                ok = bool(res.get("ok", True)) if "ok" in res else True
                if callable(summary_fn):
                    summary, kpis = summary_fn(res)
                else:
                    summary = (
                        f"扫描完成：新入队 {res.get('queued', 0)} 片，已覆盖跳过 {res.get('skipped', 0)} 片"
                        if ok
                        else str(res.get("msg") or "扫描未执行")
                    )
                    kpis = (
                        int(res.get("queued", 0) or 0),
                        int(res.get("skipped", 0) or 0),
                        int(res.get("segments", 0) or 0),
                    )
                dlg.post_finished(ok, summary, kpis)
            except Exception as exc:
                dlg.post_finished(False, f"扫描异常：{str(exc)[:160]}")
            self.bridge.call(self._refresh_backup_ui)
            self.bridge.call(lambda: self._refresh_upload_records_ui(force=True))

        threading.Thread(target=_work, daemon=True).start()
        return dlg

    def _bk_scan_now(self, _checked: bool = False, *, show_dialog: bool = True):
        if not show_dialog:
            def _silent_work():
                r = self.backup.scan_once(force=True)
                if not r.get("ok"):
                    self.bridge.call(lambda: QMessageBox.warning(self, "扫描提示", r.get("msg") or "扫描未执行"))
                self.bridge.call(self._refresh_backup_ui)

            threading.Thread(target=_silent_work, daemon=True).start()
            return
        self._run_with_scan_dialog(
            title="扫描补漏 / 查漏补缺",
            icon_name="search",
            worker_fn=lambda cb: self.backup.scan_once(force=True, on_progress=cb),
            kpi_labels=("新入队", "已覆盖跳过", "录像段"),
            summary_fn=lambda r: (
                (
                    f"扫描补漏完成：共扫描 {r.get('devices_cloud', 0)} 台云存摄像头，"
                    f"新入队 {r.get('queued', 0)} 片，跳过已覆盖 {r.get('skipped', 0)} 片"
                    if r.get("ok")
                    else (r.get("msg") or "扫描未执行")
                ),
                (int(r.get("queued", 0) or 0), int(r.get("skipped", 0) or 0), int(r.get("segments", 0) or 0)),
            ),
        )

    def _bk_cold_day(self):
        default_day = time.strftime("%Y-%m-%d", time.localtime(time.time() - 86400))
        ds, ok = QInputDialog.getText(self, "整日冷备份", "请输入要备份的日期（YYYY-MM-DD）：", text=default_day)
        if not ok or not ds.strip():
            return
        day_s = ds.strip()
        self._run_with_scan_dialog(
            title=f"整日冷备份 · {day_s}",
            icon_name="calendar",
            worker_fn=lambda cb: self.backup.backup_day(day_s, on_progress=cb),
            kpi_labels=("新入队", "已覆盖跳过", "录像段"),
            summary_fn=lambda r: (
                (
                    f"日期 {day_s} 整日冷备份已入队：{r.get('queued', 0)} 片（跳过已备份 {r.get('skipped', 0)} 片）"
                    if r.get("ok")
                    else (r.get("msg") or "失败")
                ),
                (int(r.get("queued", 0) or 0), int(r.get("skipped", 0) or 0), int(r.get("segments", 0) or 0)),
            ),
        )

    def _bk_gap_fill(self):
        self._run_with_scan_dialog(
            title="查漏补缺",
            icon_name="search",
            worker_fn=lambda cb: self.backup.backup_gap(scope="yesterday", on_progress=cb),
            kpi_labels=("新入队", "已覆盖跳过", "录像段"),
            summary_fn=lambda r: (
                (
                    f"查漏补缺完成：新入队 {r.get('queued', 0)} 片，跳过已备份 {r.get('skipped', 0)} 片"
                    if r.get("ok")
                    else (r.get("msg") or "失败")
                ),
                (int(r.get("queued", 0) or 0), int(r.get("skipped", 0) or 0), int(r.get("segments", 0) or 0)),
            ),
        )

    def _bk_requeue_missing(self):
        r = self.backup.requeue_missing()
        QMessageBox.information(self, "重传缺失/失败", f"已重新排队 {r.get('requeued', 0)} 片录像")
        self._refresh_backup_ui()

    def _bk_verify_cloud(self):
        self._run_with_scan_dialog(
            title="复查云端文件完整性（双向对账）",
            icon_name="cloud",
            worker_fn=lambda cb: self.backup.verify_cloud(force=True, on_progress=cb),
            kpi_labels=("云盘补录", "云端存在", "云端缺失"),
            summary_fn=lambda r: (
                (
                    f"云端复查完成：存在 {r.get('ok', 0)} 片 · 缺失 {r.get('missing', 0)} 片 · "
                    f"云盘反向补录 {r.get('reconciled', 0)} 片 · 自动消错 {r.get('cleared_fails', 0)} 条"
                    if not r.get("note")
                    else str(r.get("note"))
                ),
                (int(r.get("reconciled", 0) or 0), int(r.get("ok", 0) or 0), int(r.get("missing", 0) or 0)),
            ),
        )

    def _bk_cleanup_short_fragments(self):
        preview = self.backup.cleanup_short_fragments_and_repull(max_minutes=10, dry_run=True)
        cnt = int(preview.get("count") or 0)
        if cnt <= 0:
            QMessageBox.information(
                self,
                "清理云盘碎片小片",
                "未发现可安全重拉的短碎片小片（<10 分钟且距云存过期 ≥2 小时）。",
            )
            return
        days_txt = "、".join(preview.get("days") or []) or "近期"
        sz_txt = fmt_bytes(int(preview.get("bytes") or 0))
        reply = QMessageBox.question(
            self,
            "确认清理并重拉云盘碎片小片",
            f"共发现 {cnt} 个短碎片小片（<10 分钟，共 {sz_txt}，涉及日期：{days_txt}）。\n\n"
            "执行后将：\n"
            "1. 仅处理仍在爱家云存有效期内（距过期 ≥2 小时）的小片，临期/已过期绝不动；\n"
            "2. 将对应小片安全移入移动云盘回收站（可还原，绝不永久删）；\n"
            "3. 自动触发扫描补漏，按完整 30 分钟切片重新拉取上传。\n\n"
            "是否立即执行？",
            QMessageBox.Yes | QMessageBox.No,
            QMessageBox.No,
        )
        if reply != QMessageBox.Yes:
            return

        def _work():
            r = self.backup.cleanup_short_fragments_and_repull(max_minutes=10, dry_run=False)

            def _done():
                if r.get("ok"):
                    QMessageBox.information(
                        self,
                        "碎片清理并重拉完成",
                        f"已移入云盘回收站：{r.get('trashed', 0)} 个文件\n"
                        f"已从账本移除：{r.get('removed', 0)} 片\n"
                        f"已重新入队完整切片：{r.get('requeued', 0)} 片",
                    )
                else:
                    QMessageBox.warning(self, "清理失败", str(r.get("msg") or "未知错误"))
                self._refresh_backup_ui()

            self.bridge.call(_done)

        threading.Thread(target=_work, daemon=True).start()

    def _xfer_purge_scope(self, scope: str):
        is_bk = scope == "backup"
        title = "确认清空监控待传队列" if is_bk else "确认清空手动传输队列"
        body = (
            "确定要取消并清空全部「监控自动备份直传」待传任务吗？\n\n"
            "• 将中止当前直传中的监控切片，清空排队/暂停/失败任务与断点账本；\n"
            "• 同时清理 pending_uploads / failed_uploads 内对应的本地未传缓存文件；\n"
            "• 不影响已上传到移动云盘的录像，后续可在「监控备份」页点「扫描补漏 / 查漏补缺」重新拉取。"
            if is_bk
            else "确定要取消并清空全部手动上传/下载待传任务吗？（不会删除你电脑上的原始文件）"
        )
        reply = QMessageBox.question(self, title, body, QMessageBox.Yes | QMessageBox.No, QMessageBox.No)
        if reply != QMessageBox.Yes:
            return
        r = self.transfer.purge_scope(scope=scope, delete_backup_cache=is_bk)
        cleared_stale = 0
        if is_bk:
            try:
                cr = self.backup.clear_expired_fail_records() or {}
                cleared_stale = int(cr.get("removed", 0) or 0)
            except Exception:
                cleared_stale = 0
        self._refresh_transfers_ui()
        self._refresh_backup_ui()
        try:
            self._refresh_upload_records_ui(force=True)
        except Exception:
            pass
        msg = f"已取消 {r.get('cancelled', 0)} 条任务，清除断点账本 {r.get('journal_cleared', 0)} 条"
        if r.get("deleted_files"):
            msg += f"，清理本地缓存 {r['deleted_files']} 个（释放 {fmt_bytes(r.get('freed_bytes', 0))}）"
        if cleared_stale:
            msg += f"，同步清理失效失败记录 {cleared_stale} 条"
        QMessageBox.information(self, "已清空队列", msg)

    def _bk_speedtest(self):
        QMessageBox.information(self, "直传测速", "正在后台测试下载与移动云盘直传上行带宽（约 15-30 秒），测完弹窗展示结果。")

        def _work():
            r = self.backup.speedtest(do_upload=True)
            sp = r.get("speed") or {}
            txt = (
                f"下行速度：{sp.get('down') or '-'} MB/s\n"
                f"移动云盘直传上行：{sp.get('up') or '-'} MB/s\n"
                f"推荐拉流并发：{(sp.get('rec') or {}).get('workers') or '-'} 路\n"
                f"{sp.get('err') or ''}"
            )
            self.bridge.call(lambda: QMessageBox.information(self, "直传测速结果", txt))

        threading.Thread(target=_work, daemon=True).start()

    def _bk_cleanup_cloud(self):
        def _work():
            r = self.backup.cleanup_cloud(force=True)
            msg = (
                f"已移入移动云盘回收站 {r.get('dirs', 0)} 个过期日期目录（早于 {r.get('cutoff', '-')}）"
                if r.get("ok")
                else (r.get("msg") or "未清理")
            )
            self.bridge.call(lambda: QMessageBox.information(self, "清理云端过期", msg))

        threading.Thread(target=_work, daemon=True).start()

    def _toggle_force_upload(self):
        cur = bool(self.transfer._force_backup_upload)
        self.transfer.set_force_backup_upload(not cur)
        self._refresh_backup_ui()

    def _bk_rescue_earliest(self):
        items = ["最早 2 天（推荐：先全部抢救落本地盘）", "最早 1 天（最临近 72h 过期）", "全部 3 天未备份录像"]
        choice, ok = QInputDialog.getItem(
            self,
            "一键抢救最早录像到本地防崩溃缓存",
            "将按最老优先全速拉到本地 pending_uploads/ 缓存池（脱离72h过期风险），\n再由后台实时或定时通道从容传上移动云盘。请选择抢救范围：",
            items,
            0,
            False,
        )
        if not ok:
            return
        days = 2.0 if "2 天" in choice else (1.0 if "1 天" in choice else 3.0)
        self._run_with_scan_dialog(
            title=f"紧急抢救最早 {days:g} 天录像",
            icon_name="bolt",
            worker_fn=lambda cb: self.backup.rescue_earliest_days(days=days, on_progress=cb),
            kpi_labels=("新入队", "已覆盖跳过", "录像段"),
            summary_fn=lambda r: (
                (
                    f"紧急抢救已启动（{r.get('window_str', '')}）：新入队 {r.get('queued', 0)} 片，"
                    f"跳过已备份/已缓存 {r.get('skipped', 0)} 片"
                    if r.get("ok")
                    else (r.get("msg") or "未能启动")
                ),
                (int(r.get("queued", 0) or 0), int(r.get("skipped", 0) or 0), int(r.get("segments", 0) or 0)),
            ),
        )

    def _bk_open_bw_calc(self):
        SmartRecommendDialog(self, self.backup, self._refresh_backup_ui).exec()

    def _bk_open_settings(self):
        dlg = BackupSettingsDialog(self, self.backup, self._refresh_backup_ui)
        dlg.exec()

    def _bk_clear_queue(self):
        n = self.backup.cancel_queued("")
        QMessageBox.information(self, "清空队列", f"已取消 {n} 片待拉流任务")
        self._refresh_backup_ui()

    def _bk_redownload_selected(self):
        rows = sorted({ix.row() for ix in self.tbl_bk_log.selectedIndexes()})
        if not rows or rows[0] >= len(self._bk_log_rows):
            QMessageBox.information(self, "提示", "请先选中一条备份记录")
            return
        r = self._bk_log_rows[rows[0]]
        if not r.get("mac") or not r.get("start"):
            return
        res = self.backup.redownload(f"{r['mac']}|{r['start']}|{r['end']}")
        QMessageBox.information(self, "重下片段", "已加入重下队列（仅文件更大时覆盖云端）" if res.get("ok") else res.get("msg", "失败"))
        self._refresh_backup_ui()

    def _refresh_bk_logs(self):
        rows = self.backup.log_tail(limit=150)
        self._bk_log_rows = rows
        self.tbl_bk_log.setRowCount(len(rows))
        for i, r in enumerate(rows):
            st = r.get("status")
            st_color = "#6E6E73"
            if st == "ok":
                if r.get("partial"):
                    st_txt, st_color = "部分归档", "#C93400"
                elif r.get("rapid"):
                    st_txt, st_color = "秒传", "#248A3D"
                else:
                    st_txt, st_color = "已落云", "#248A3D"
            elif st == "recovered":
                st_txt, st_color = "续传成功", "#00A8E8"
            elif st == "pull_fail":
                st_txt, st_color = "拉流失败", "#D70015"
            elif st == "up_fail":
                st_txt, st_color = "上传失败", "#D70015"
            elif st == "fail":
                st_txt, st_color = "失败", "#D70015"
            elif st == "deleted":
                st_txt, st_color = "已清理", "#6E6E73"
            else:
                st_txt = str(st)
            vals = [
                r.get("time") or "",
                r.get("name") or "",
                r.get("slice") or "-",
                fmt_bytes(int(r.get("bytes") or 0)) if r.get("bytes") else "-",
                st_txt,
                r.get("remote") or r.get("err") or r.get("msg") or "",
            ]
            for c, v in enumerate(vals):
                it = QTableWidgetItem(v)
                if c in (3, 4):
                    it.setTextAlignment(Qt.AlignCenter)
                if c == 4:
                    it.setForeground(QColor(st_color))
                self.tbl_bk_log.setItem(i, c, it)

    def _refresh_cameras(self):
        if not self.yk.logged_in():
            QMessageBox.information(self, "提示", "请先登录移动爱家摄像头账号")
            return

        def _work():
            try:
                devs = self.yk.get_devices(force=True) or []
            except Exception as exc:
                self.bridge.call(lambda e=exc: QMessageBox.critical(self, "获取失败", str(e)))
                return

            def _render():
                self.tbl_cams.setRowCount(len(devs))
                for i, d in enumerate(devs):
                    has_cloud = d.get("cloud_status") == 1
                    cs = "已开通云存" if has_cloud else "无云存"
                    ol = "在线" if str(d.get("online", d.get("status", ""))) in ("1", "True", "online") else "-"
                    acc = d.get("_ydkj_account") or self.yk.phone or "-"
                    for c, v in enumerate((d.get("mac_name") or d.get("mac_id"), d.get("mac_id"), acc, cs, ol)):
                        it = QTableWidgetItem(str(v or ""))
                        if c in (3, 4):
                            it.setTextAlignment(Qt.AlignCenter)
                        if c == 3:
                            it.setForeground(QColor("#248A3D" if has_cloud else "#6E6E73"))
                        self.tbl_cams.setItem(i, c, it)

            self.bridge.call(_render)

        threading.Thread(target=_work, daemon=True).start()

    def _refresh_backup_ui(self):
        st = self.backup.status()
        if self.yk.logged_in():
            accs = self.yk.list_accounts() if hasattr(self.yk, "list_accounts") else []
            v_left = (self.yk.vss_expire / 1000.0 - time.time()) / 3600.0 if self.yk.vss_expire else 0
            if len(accs) > 1:
                self.lbl_yk_state.setText(f"已登录 {len(accs)} 个账号 · 自动续期")
            else:
                self.lbl_yk_state.setText(f"{self.yk.phone} · 余 {max(0, v_left):.0f}h")
            self.lbl_yk_state.setStyleSheet("font-size:12px; color:#248A3D; font-weight:500;")
        else:
            self.lbl_yk_state.setText("未登录移动爱家账号")
            self.lbl_yk_state.setStyleSheet("font-size:12px; color:#D70015; font-weight:500;")

        if st["target_ok"]:
            self.lbl_bk_channel.setText(f"直传就绪 · {st['cloud_root']}")
            self.lbl_bk_channel.setStyleSheet("font-size:12px; color:#248A3D; font-weight:500;")
        else:
            self.lbl_bk_channel.setText("请先登录中国移动云盘账号")
            self.lbl_bk_channel.setStyleSheet("font-size:12px; color:#D70015; font-weight:500;")

        cfg = self.backup.get_config()
        ready = self.yk.logged_in() and bool(st["target_ok"])
        running = ready and bool(cfg.get("enabled", True)) and not bool(st["paused"])
        if not running:
            self.btn_bk_pause.setText("开始自动备份")
            self.btn_bk_pause.setProperty("variant", "primary")
            self.btn_bk_pause.setIcon(sf_icon("play", color="#FFFFFF", size=14))
        else:
            self.btn_bk_pause.setText("暂停备份")
            self.btn_bk_pause.setProperty("variant", "warn")
            self.btn_bk_pause.setIcon(sf_icon("pause", color="#C93400", size=14))
        self.btn_bk_pause.style().unpolish(self.btn_bk_pause)
        self.btn_bk_pause.style().polish(self.btn_bk_pause)

        # 同步备份模式单选框与模式说明、联动按钮
        cur_mode = (cfg.get("mode") or "continuous")
        self.rb_cont.blockSignals(True)
        self.rb_cold.blockSignals(True)
        self.rb_cont.setChecked(cur_mode != "cold")
        self.rb_cold.setChecked(cur_mode == "cold")
        self.rb_cont.blockSignals(False)
        self.rb_cold.blockSignals(False)
        if cur_mode == "cold":
            hr = int(cfg.get("day_hour", 1) or 0)
            self.lbl_mode_desc.setText(
                f"整日冷备份：每天 {hr:02d}:00 自动拉取前一日全天录像，支持跨天补齐"
            )
            self.btn_cont_scan.setVisible(False)
            self.btn_mode_action.setText("备份指定日期")
            self.btn_mode_action.setProperty("variant", "soft")
            self.btn_mode_action.setIcon(sf_icon("calendar", color="#007AFF", size=14))
        else:
            sm = int(cfg.get("safe_minutes", 10) or 10)
            sc = int(cfg.get("scan_min", 3) or 3)
            self.lbl_mode_desc.setText(
                f"连续归档：录像结束 {sm} 分钟即抓入本地防崩溃缓存，每 {sc} 分钟巡检补漏，最老优先防过期"
            )
            self.btn_cont_scan.setVisible(True)
            self.btn_mode_action.setText("抢救 1-2 天")
            self.btn_mode_action.setProperty("variant", "warn")
            self.btn_mode_action.setIcon(sf_icon("bolt", color="#C93400", size=14))
        self.btn_mode_action.style().unpolish(self.btn_mode_action)
        self.btn_mode_action.style().polish(self.btn_mode_action)

        td = st["today"]
        self.lbl_bk_summary.setText(
            f"今日 {td.get('ok', 0)} 成功 · {td.get('fail', 0)} 失败 ({fmt_bytes(td.get('bytes', 0))}) · 云端确认 {st['cloud']['ok']} 片"
        )

        cinfo = self.transfer.cache_summary()
        cap_gb = int(cfg.get("cache_max_gb", 10) or 10)
        sched_on = bool(cfg.get("upload_schedule_enabled"))
        allow_up, gate_note = self.backup.check_backup_upload_allowed()
        if sched_on:
            self.btn_force_up.setVisible(True)
            if self.transfer._force_backup_upload:
                self.btn_force_up.setText("恢复定时上传")
                up_tag = "已临时放行上传"
            elif allow_up:
                self.btn_force_up.setText("立即放行上传")
                up_tag = gate_note or f"定时上传时段({cfg.get('upload_start_hour', 0):02d}:00–{cfg.get('upload_end_hour', 8):02d}:00)"
            else:
                self.btn_force_up.setText("立即放行上传")
                up_tag = gate_note
        else:
            self.btn_force_up.setVisible(False)
            up_tag = "后台实时直传"
        self.lbl_bk_cache.setText(
            f"本地待传缓存：{cinfo['staged_files']} 个 · {fmt_bytes(cinfo['staged_bytes'])} / 上限 {cap_gb} GB · {up_tag}"
        )

        warn = ""
        if st["auth_lost"]:
            warn = "移动爱家登录态已过期，请点击「扫码登录」或「网页导入」重新授权！"
        elif st["cloud_auth_lost"]:
            warn = "移动云盘登录态已过期，请前往「账号与日志」重新登录！"
        elif st["last_error"]:
            warn = f"{st['last_error']}"
        self.frm_alert.setVisible(bool(warn))
        self.lbl_bk_alert.setText(warn)

        qrows = self.backup.queue_detail(limit=80)
        if cur_mode == "cold":
            nxt_txt = f"下次冷备：{(st.get('day') or {}).get('next_str') or '-'}"
        else:
            nxt_txt = f"下次扫描：{st['next_scan_str'] or '-'}"
        self.lbl_bk_qinfo.setText(
            f"拉流处理中：{st['active']} 片 · 排队：{st['queue']} 片 · {nxt_txt}"
        )
        self.tbl_bk_q.setRowCount(len(qrows))
        for i, r in enumerate(qrows):
            self.tbl_bk_q.setItem(i, 0, QTableWidgetItem(r["name"]))
            self.tbl_bk_q.setItem(i, 1, QTableWidgetItem(r["slice"]))
            it_phase = QTableWidgetItem(r["phase"])
            it_phase.setTextAlignment(Qt.AlignCenter)
            self.tbl_bk_q.setItem(i, 2, it_phase)
            pb = QProgressBar()
            pb.setRange(0, 100)
            pb.setValue(int(r["pct"]))
            wrap = QWidget()
            wl = QHBoxLayout(wrap)
            wl.setContentsMargins(6, 0, 6, 0)
            wl.addWidget(pb)
            lbl_p = QLabel(f"{r['pct']:.0f}%")
            lbl_p.setStyleSheet("font-size:11px; color:#6E6E73; min-width:34px;")
            wl.addWidget(lbl_p)
            self.tbl_bk_q.setCellWidget(i, 3, wrap)

    # ---------- 页面 2：传输任务队列 ----------

    def _build_page_transfers(self) -> QWidget:
        page = QWidget()
        lay = QVBoxLayout(page)
        lay.setContentsMargins(20, 18, 20, 18)
        lay.setSpacing(12)

        top = _make_card()
        tlay = QHBoxLayout(top)
        tlay.setContentsMargins(16, 12, 16, 12)
        self.lbl_xfer_stats = QLabel("本月直传累计：上传 0 B | 下载 0 B")
        self.lbl_xfer_stats.setStyleSheet("font-size:13px; font-weight:700; color:#1D1D1F;")
        tlay.addWidget(self.lbl_xfer_stats)
        tlay.addStretch()
        self.lbl_xfer_speed = QLabel("实时：↑ 0 B/s   ↓ 0 B/s")
        self.lbl_xfer_speed.setStyleSheet("font-size:13px; font-weight:700; color:#007AFF;")
        tlay.addWidget(self.lbl_xfer_speed)
        lay.addWidget(top)

        cban = QFrame()
        cban.setObjectName("CacheBanner")
        cl = QHBoxLayout(cban)
        cl.setContentsMargins(14, 8, 14, 8)
        self.lbl_xfer_cache = QLabel("断点续传账本：待续传 0 个任务")
        self.lbl_xfer_cache.setStyleSheet("color:#1D1D1F; font-size:12px; font-weight:500;")
        cl.addWidget(self.lbl_xfer_cache, 1)
        cl.addWidget(_btn("恢复全部待续传", "soft", self._manual_recover_cache, "play"))
        lay.addWidget(cban)

        tabs = QTabWidget()
        self._xfer_tables: dict[str, QTableWidget] = {}
        for scope, title in (("backup", "监控自动备份直传"), ("normal", "手动上传 / 下载")):
            w = QWidget()
            wl = QVBoxLayout(w)
            wl.setContentsMargins(14, 12, 14, 12)
            tb = QHBoxLayout()
            tb.addWidget(_btn("全部暂停", "", lambda _=False, s=scope: self.transfer.pause_all(s), "pause"))
            tb.addWidget(_btn("全部继续", "soft", lambda _=False, s=scope: self.transfer.resume_all(s), "play"))
            tb.addWidget(_btn("清除已完成", "", lambda _=False, s=scope: self.board.clear_done(s), "trash"))
            tb.addWidget(_btn("清空待传队列", "danger", lambda _=False, s=scope: self._xfer_purge_scope(s), "close"))
            tb.addStretch()
            hint = QLabel("双击可暂停或继续，右键可取消")
            hint.setStyleSheet("color:#6E6E73; font-size:11px;")
            tb.addWidget(hint)
            wl.addLayout(tb)

            tbl = QTableWidget()
            _style_table(tbl, ["类型", "文件名", "大小", "进度", "速度", "剩余", "状态", "说明 / 云端路径"], stretch_cols=(1, 7), center_cols=(0, 2, 3, 4, 5, 6))
            tbl.setContextMenuPolicy(Qt.CustomContextMenu)
            tbl.cellDoubleClicked.connect(lambda r, _c, t=tbl: self._xfer_toggle_row(t, r))
            tbl.customContextMenuRequested.connect(lambda pos, t=tbl: self._xfer_context_menu(t, pos))
            wl.addWidget(tbl)
            tabs.addTab(w, title)
            self._xfer_tables[scope] = tbl

        lay.addWidget(tabs, 1)
        return page

    def _xfer_row_tid(self, tbl: QTableWidget, row: int) -> Optional[int]:
        it = tbl.item(row, 0)
        return int(it.data(Qt.UserRole)) if it and it.data(Qt.UserRole) is not None else None

    def _xfer_toggle_row(self, tbl: QTableWidget, row: int):
        tid = self._xfer_row_tid(tbl, row)
        if tid is None:
            return
        task = self.board.get_task(tid)
        if not task:
            return
        if task["state"] in ("paused", "failed"):
            self.transfer.resume_task(tid)
        elif task["state"] in ("queued", "active"):
            self.transfer.pause_task(tid)

    def _preserve_backup_xfer(self, tid: int):
        """监控备份右键防丢保护：转为暂停并保留本地缓存，给出明确提示。"""
        self.transfer.cancel_task(tid)  # 引擎内部对 backup 任务自动转为暂停并保留缓存
        QMessageBox.information(
            self,
            "监控备份防丢保护",
            "监控备份缓存受防丢保护，已转为暂停并保留本地缓存与断点，不会删除未落云的录像文件。",
        )
        self._refresh_backup_ui()

    def _xfer_context_menu(self, tbl: QTableWidget, pos):
        ix = tbl.indexAt(pos)
        if not ix.isValid():
            return
        tid = self._xfer_row_tid(tbl, ix.row())
        if tid is None:
            return
        task = self.board.get_task(tid) or {}
        menu = QMenu(self)
        menu.addAction("暂停", lambda: self.transfer.pause_task(tid))
        menu.addAction("继续 / 重试", lambda: self.transfer.resume_task(tid))
        menu.addSeparator()
        if task.get("scope") == "backup" and task.get("direction") == "上传":
            menu.addAction("暂停并保留本地缓存", lambda: self._preserve_backup_xfer(tid))
        else:
            menu.addAction("取消并清除", lambda: self.transfer.cancel_task(tid))
        menu.exec(tbl.viewport().mapToGlobal(pos))

    def _refresh_sidebar_traffic(self, tf: dict):
        sp = tf["speeds"]
        ms = tf["stats"]
        cinfo = self.transfer.cache_summary()
        cfg = self.backup.get_config()
        cap_gb = max(1, int(cfg.get("cache_max_gb", 10) or 10))
        staged_b = int(cinfo.get("staged_bytes", 0) or 0)
        _, tmp_b = self.backup.tmp_usage()
        pct_cache = int(min(100, (staged_b / float(cap_gb * (1 << 30))) * 100.0))

        # 更新左下角 Apple 极简实时流量卡片与 60s 波形图（仅窗口可见时由 _tick_ui 调用）
        self.sparkline.set_history(tf["history"])
        self.lbl_side_cloud_spd.setText(
            f"● 云盘  ↑ {fmt_speed(sp['cloud_up'])}  ↓ {fmt_speed(sp['cloud_down'])}"
        )
        self.lbl_side_cloud_day.setText(
            f"今日 ↑ {fmt_bytes(ms.get('today_up', 0))} · ↓ {fmt_bytes(ms.get('today_down', 0))}"
        )
        self.lbl_side_ydkj_spd.setText(f"● 爱家  ↓ {fmt_speed(sp['ydkj_down'])}")
        self.lbl_side_ydkj_day.setText(
            f"今日拉流 {fmt_bytes(ms.get('today_ydkj_down', 0))}"
        )
        tmp_hint = f" (+临时 {fmt_bytes(tmp_b)})" if tmp_b >= 10 * 1024 * 1024 else ""
        self.lbl_side_cache.setText(
            f"本地缓存  {fmt_bytes(staged_b)} / {cap_gb} GB{tmp_hint}"
        )
        self.pb_side_cache.setValue(pct_cache)
        if pct_cache >= 95:
            c_col = "#FF3B30"
        elif pct_cache >= 80:
            c_col = "#FF9500"
        else:
            c_col = "#34C759"
        self.lbl_side_cache.setStyleSheet(f"font-size:10px; font-weight:600; color:{c_col if pct_cache >= 80 else '#6E6E73'}; margin-top:2px;")
        self.pb_side_cache.setStyleSheet(
            f"QProgressBar {{ background:#E5E5EA; border:none; border-radius:2px; }}"
            f"QProgressBar::chunk {{ background:{c_col}; border-radius:2px; }}"
        )

    def _refresh_transfers_ui(self, tf: Optional[dict] = None, update_sidebar: bool = True):
        if tf is None:
            tf = self.board.sample_traffic_tick()
        sp = tf["speeds"]
        ms = tf["stats"]
        if update_sidebar:
            self._refresh_sidebar_traffic(tf)
        cinfo = self.transfer.cache_summary()
        cfg = self.backup.get_config()
        cap_gb = max(1, int(cfg.get("cache_max_gb", 10) or 10))
        staged_b = int(cinfo.get("staged_bytes", 0) or 0)

        # 更新「传输队列」顶栏分通道实时流量 + 本月汇总
        self.lbl_xfer_speed.setText(
            f"实时  云盘 ↑{fmt_speed(sp['cloud_up'])} ↓{fmt_speed(sp['cloud_down'])}  ·  爱家 ↓{fmt_speed(sp['ydkj_down'])}"
        )
        self.lbl_xfer_stats.setText(
            f"本月({ms['month']})  云盘 ↑{fmt_bytes(ms['up'])} ↓{fmt_bytes(ms['down'])} · 爱家拉流 ↓{fmt_bytes(ms.get('ydkj_down', 0))}"
        )
        self.lbl_xfer_cache.setText(
            f"断点续传账本：待传 {cinfo['count']} 个（监控 {cinfo['backup_count']} / 手动 {cinfo['normal_count']} · 占 {fmt_bytes(staged_b)} / {cap_gb} GB）"
        )

        st_label = {
            "queued": "排队中",
            "active": "直传中",
            "paused": "已暂停",
            "done": "已完成",
            "failed": "失败(已留断点)",
            "cancelled": "已取消",
        }
        xfer_trunc_notes = []
        for scope, tbl in self._xfer_tables.items():
            all_rows = self.board.snapshot(scope=scope)
            max_show = 300
            rows = all_rows[:max_show]
            if len(all_rows) > max_show:
                tag = "监控队列" if scope == "backup" else "手动队列"
                xfer_trunc_notes.append(f"{tag}展示前 {max_show}/{len(all_rows)} 条，直传中已置顶")
            tbl.setRowCount(len(rows))
            for i, r in enumerate(rows):
                it0 = QTableWidgetItem("上传" if r["direction"] == "上传" else "下载")
                it0.setData(Qt.UserRole, r["id"])
                it0.setTextAlignment(Qt.AlignCenter)
                sz = f"{fmt_bytes(r['done'])} / {fmt_bytes(r['total'])}" if r["total"] else fmt_bytes(r["done"])
                tbl.setItem(i, 0, it0)
                tbl.setItem(i, 1, QTableWidgetItem(r["name"]))
                it_sz = QTableWidgetItem(sz)
                it_sz.setTextAlignment(Qt.AlignCenter)
                tbl.setItem(i, 2, it_sz)

                # 现代内嵌圆角进度条
                pb = QProgressBar()
                pb.setRange(0, 100)
                pb.setValue(int(r["percent"]))
                if r["state"] == "done":
                    pb.setProperty("done", "true")
                elif r["state"] == "paused":
                    pb.setProperty("paused", "true")
                elif r["state"] == "failed":
                    pb.setProperty("failed", "true")
                wrap = QWidget()
                wl = QHBoxLayout(wrap)
                wl.setContentsMargins(4, 0, 4, 0)
                wl.addWidget(pb)
                lp = QLabel(f"{r['percent']:.0f}%")
                lp.setStyleSheet("font-size:11px; color:#6E6E73; min-width:34px;")
                wl.addWidget(lp)
                tbl.setCellWidget(i, 3, wrap)

                it_spd = QTableWidgetItem(fmt_speed(r["speed"]) if r["state"] == "active" else "-")
                it_spd.setTextAlignment(Qt.AlignCenter)
                tbl.setItem(i, 4, it_spd)
                it_eta = QTableWidgetItem(fmt_eta(r["eta"]) if r["state"] == "active" else "-")
                it_eta.setTextAlignment(Qt.AlignCenter)
                tbl.setItem(i, 5, it_eta)
                it_st = QTableWidgetItem(st_label.get(r["state"], r["state"]))
                it_st.setTextAlignment(Qt.AlignCenter)
                if r["state"] == "done":
                    it_st.setForeground(QColor("#248A3D"))
                elif r["state"] == "failed":
                    it_st.setForeground(QColor("#D70015"))
                elif r["state"] == "paused":
                    it_st.setForeground(QColor("#C93400"))
                else:
                    it_st.setForeground(QColor("#007AFF"))
                tbl.setItem(i, 6, it_st)
                tbl.setItem(i, 7, QTableWidgetItem(r["error"] or r["note"] or r["cloud_path"]))
        if xfer_trunc_notes:
            self.lbl_xfer_cache.setText(
                f"断点续传账本：待传 {cinfo['count']} 个（监控 {cinfo['backup_count']} / 手动 {cinfo['normal_count']} · 占 {fmt_bytes(staged_b)} / {cap_gb} GB · {'；'.join(xfer_trunc_notes)}）"
            )

    # ---------- 页面 2：上传记录与日报中心 ----------

    def _build_page_upload_records(self) -> QWidget:
        page = QWidget()
        lay = QVBoxLayout(page)
        lay.setContentsMargins(20, 18, 20, 18)
        lay.setSpacing(10)

        # 顶栏：标题 + 日期切换 + 立即推日报 + 钉钉设置
        hdr = QHBoxLayout()
        hdr.setSpacing(8)
        title_col = QVBoxLayout()
        title_col.setSpacing(1)
        self.ur_lbl_title = QLabel("上传记录与日报中心")
        self.ur_lbl_title.setStyleSheet("font-size:18px; font-weight:700; color:#1D1D1F;")
        ur_sub = QLabel("4 大视图 · 24h 覆盖轴 · 失败待补 · 钉钉推送")
        ur_sub.setStyleSheet("font-size:11px; color:#6E6E73;")
        title_col.addWidget(self.ur_lbl_title)
        title_col.addWidget(ur_sub)
        hdr.addLayout(title_col)
        hdr.addStretch()
        self.btn_ur_prev = _btn("◀ 前一天", "", self._ur_prev_day)
        self.cmb_ur_date = QComboBox()
        self.cmb_ur_date.setMinimumWidth(125)
        self.cmb_ur_date.currentTextChanged.connect(self._ur_on_date_changed)
        self.btn_ur_next = _btn("后一天 ▶", "", self._ur_next_day)
        self.btn_ur_push_daily = _btn("立即推日报", "soft", self._ur_push_daily, "upload")
        self.btn_ur_dingtalk = _btn("钉钉推送设置", "", self._ur_open_dingtalk_settings, "sliders")
        hdr.addWidget(self.btn_ur_prev)
        hdr.addWidget(self.cmb_ur_date)
        hdr.addWidget(self.btn_ur_next)
        hdr.addSpacing(6)
        hdr.addWidget(self.btn_ur_push_daily)
        hdr.addWidget(self.btn_ur_dingtalk)
        lay.addLayout(hdr)

        # 5 张 KPI 指标卡
        kpi_row = QHBoxLayout()
        kpi_row.setSpacing(8)

        def _kpi_card(title: str, accent: str):
            card = _make_card()
            v = QVBoxLayout(card)
            v.setContentsMargins(12, 10, 12, 10)
            v.setSpacing(3)
            t = QLabel(title)
            t.setStyleSheet("font-size:11px; color:#6E6E73; font-weight:600;")
            val = QLabel("0")
            val.setStyleSheet(f"font-size:20px; font-weight:700; color:{accent};")
            v.addWidget(t)
            v.addWidget(val)
            return card, val

        c_exp, self.lbl_ur_kpi_expected = _kpi_card("当日应传切片", "#1D1D1F")
        c_ok, self.lbl_ur_kpi_ok = _kpi_card("正常落云", "#34C759")
        c_rec, self.lbl_ur_kpi_recovered = _kpi_card("续传 / 补传成功", "#00A8E8")
        c_pen, self.lbl_ur_kpi_pending = _kpi_card("缓存待传 / 进行中", "#007AFF")
        c_fail, self.lbl_ur_kpi_fail = _kpi_card("失败待补（未解决）", "#FF3B30")
        self.btn_ur_retry_day = _btn("一键重传", "danger", self._ur_retry_day, "refresh")
        c_fail.layout().addWidget(self.btn_ur_retry_day)
        self.ur_kpi_labels = [self.lbl_ur_kpi_expected, self.lbl_ur_kpi_ok, self.lbl_ur_kpi_recovered,
                              self.lbl_ur_kpi_pending, self.lbl_ur_kpi_fail]
        for c in (c_exp, c_ok, c_rec, c_pen, c_fail):
            kpi_row.addWidget(c, 1)
        lay.addLayout(kpi_row)

        # 4 个分段式子视图
        self.ur_tabs = QTabWidget()
        self.ur_tabs.setDocumentMode(True)
        self.ur_tabs.currentChanged.connect(lambda _i: self._ur_update_failed_center())
        lay.addWidget(self.ur_tabs, 1)

        # ---- 视图 1：按摄像头汇总（24h 覆盖轴） ----
        v1 = QWidget()
        lv1 = QVBoxLayout(v1)
        lv1.setContentsMargins(10, 10, 10, 8)
        lv1.setSpacing(8)
        bar1 = QHBoxLayout()
        bar1.setSpacing(10)
        for txt, col in (("正常落云", "#34C759"), ("补传成功", "#00A8E8"), ("上传中/待传", "#007AFF"),
                         ("失败", "#FF3B30"), ("未到时段", "#E5E5EA")):
            dot = QLabel("■")
            dot.setStyleSheet(f"color:{col}; font-size:12px;")
            lb = QLabel(txt)
            lb.setStyleSheet("color:#6E6E73; font-size:11px;")
            bar1.addWidget(dot)
            bar1.addWidget(lb)
        bar1.addStretch()
        self.chk_ur_only_issue = QCheckBox("仅看有失败/缺片")
        self.chk_ur_only_issue.toggled.connect(lambda _v: self._ur_render_camera_table())
        self.btn_ur_export_csv = _btn("导出日报 CSV", "soft", self._ur_export_csv)
        bar1.addWidget(self.chk_ur_only_issue)
        bar1.addWidget(self.btn_ur_export_csv)
        lv1.addLayout(bar1)
        self.tbl_ur_cameras = QTableWidget()
        _style_table(
            self.tbl_ur_cameras,
            ["摄像头", "应传", "正常", "补传", "待传", "失败", "完成率", "24h覆盖轴", "操作"],
            stretch_cols=(0, 7),
            center_cols=(1, 2, 3, 4, 5, 6, 8),
        )
        self.tbl_ur_cameras.horizontalHeader().setSectionResizeMode(8, QHeaderView.Fixed)
        self.tbl_ur_cameras.setColumnWidth(8, 120)
        self.tbl_ur_cameras.setMinimumHeight(180)
        self.tbl_ur_cameras.cellDoubleClicked.connect(self._ur_on_camera_double_click)
        lv1.addWidget(self.tbl_ur_cameras, 1)
        self.ur_tabs.addTab(v1, "1. 按摄像头汇总（24h覆盖轴）")

        # ---- 视图 2：逐片上传流水（多维筛选） ----
        v2 = QWidget()
        lv2 = QHBoxLayout(v2)
        lv2.setContentsMargins(10, 10, 10, 8)
        lv2.setSpacing(10)
        self.list_ur_cams = QListWidget()
        self.list_ur_cams.setFixedWidth(168)
        self.list_ur_cams.currentItemChanged.connect(self._ur_on_camera_list_changed)
        lv2.addWidget(self.list_ur_cams)
        rv2 = QVBoxLayout()
        rv2.setSpacing(7)
        filters = QVBoxLayout()
        filters.setSpacing(6)
        st_row = QHBoxLayout()
        st_row.setSpacing(5)
        st_row.addWidget(QLabel("状态："))
        self.ur_status_btns = {}
        for label in ("全部", "正常落云", "续传补传", "缓存待传", "拉流失败", "上传失败"):
            b = QPushButton(label)
            b.setCheckable(True)
            b.setProperty("variant", "soft" if label != "全部" else "primary")
            b.setStyleSheet("font-size:11px; padding:4px 9px;")
            b.clicked.connect(lambda _c=False, lb=label: self._ur_set_status_filter(lb))
            self.ur_status_btns[label] = b
            st_row.addWidget(b)
        self.ur_status_btns["全部"].setChecked(True)
        st_row.addStretch()
        filters.addLayout(st_row)
        flt_row = QHBoxLayout()
        flt_row.setSpacing(6)
        self.cmb_ur_source = QComboBox()
        self.cmb_ur_source.addItem("全部来源", "")
        self.cmb_ur_source.addItem("连续归档", "continuous")
        self.cmb_ur_source.addItem("整日冷备", "cold")
        self.cmb_ur_source.addItem("紧急抢救", "rescue")
        self.cmb_ur_source.addItem("崩溃恢复", "recovered")
        self.cmb_ur_source.currentIndexChanged.connect(lambda _i: self._ur_apply_filters())
        self.cmb_ur_notify = QComboBox()
        self.cmb_ur_notify.addItem("全部钉钉状态", "")
        self.cmb_ur_notify.addItem("已推送", "yes")
        self.cmb_ur_notify.addItem("未推送", "no")
        self.cmb_ur_notify.currentIndexChanged.connect(lambda _i: self._ur_apply_filters())
        self.ed_ur_search = QLineEdit()
        self.ed_ur_search.setPlaceholderText("搜索摄像头 / 时段 / 路径 / 失败原因...")
        self.ed_ur_search.textChanged.connect(lambda _t: self._ur_apply_filters())
        self.btn_ur_export_filtered = _btn("导出筛选 CSV", "soft", self._ur_export_filtered_csv)
        flt_row.addWidget(self.cmb_ur_source)
        flt_row.addWidget(self.cmb_ur_notify)
        flt_row.addWidget(self.ed_ur_search, 1)
        flt_row.addWidget(self.btn_ur_export_filtered)
        filters.addLayout(flt_row)
        rv2.addLayout(filters)
        self.tbl_ur_records = QTableWidget()
        _style_table(
            self.tbl_ur_records,
            ["时间", "摄像头", "录像时段", "来源", "状态", "大小", "钉钉", "操作"],
            stretch_cols=(1, 2),
            center_cols=(3, 4, 5, 6, 7),
        )
        self.tbl_ur_records.horizontalHeader().setSectionResizeMode(7, QHeaderView.Fixed)
        self.tbl_ur_records.setColumnWidth(7, 156)
        self.tbl_ur_records.setMinimumHeight(170)
        rv2.addWidget(self.tbl_ur_records, 1)
        lv2.addLayout(rv2, 1)
        self.ur_tabs.addTab(v2, "2. 逐片上传流水（多维筛选）")

        # ---- 视图 3：失败与异常中心 ----
        v3 = QWidget()
        lv3 = QVBoxLayout(v3)
        lv3.setContentsMargins(10, 10, 10, 8)
        lv3.setSpacing(8)
        banner = QFrame()
        banner.setObjectName("AlertBanner")
        bl = QHBoxLayout(banner)
        bl.setContentsMargins(12, 9, 12, 9)
        bl.setSpacing(8)
        self.lbl_ur_failed_banner = QLabel("独立失败待补目录：data\\failed_uploads\\（0 个 MP4 · 0 B）")
        self.lbl_ur_failed_banner.setStyleSheet("color:#D70015; font-size:12px; font-weight:700;")
        bl.addWidget(self.lbl_ur_failed_banner, 1)
        self.btn_ur_open_failed_dir = _btn("打开失败待补目录", "soft", self._ur_open_failed_dir, "folder")
        self.btn_ur_retry_all = _btn("一键重传全部失败", "danger", self._ur_retry_all_failed, "refresh")
        bl.addWidget(self.btn_ur_open_failed_dir)
        bl.addWidget(self.btn_ur_retry_all)
        lv3.addWidget(banner)
        fb_row = QHBoxLayout()
        fb_row.setSpacing(5)
        fb_row.addWidget(QLabel("故障类型："))
        self.ur_fail_btns = {}
        for label in ("全部", "拉流失败", "上传失败", "云端校验失败"):
            b = QPushButton(label)
            b.setCheckable(True)
            b.setStyleSheet("font-size:11px; padding:4px 9px;")
            b.clicked.connect(lambda _c=False, lb=label: self._ur_set_fail_filter(lb))
            self.ur_fail_btns[label] = b
            fb_row.addWidget(b)
        self.ur_fail_btns["全部"].setChecked(True)
        fb_row.addStretch()
        self.btn_ur_clear_expired = _btn("清理已过期记录", "soft", self._ur_clear_expired, "trash")
        self.btn_ur_clear_expired.setToolTip(
            "一键清理：1) 已超过爱家云存保留期的拉流失败；2) 本地缓存已删除的失效上传失败（failed_uploads 中真实存在的 MP4 绝不清理）"
        )
        fb_row.addWidget(self.btn_ur_clear_expired)
        self.btn_ur_push_fail_dingtalk = _btn("推送失败清单到钉钉", "soft", self._ur_push_failures_dingtalk, "upload")
        fb_row.addWidget(self.btn_ur_push_fail_dingtalk)
        lv3.addLayout(fb_row)
        self.tbl_ur_failed = QTableWidget()
        _style_table(
            self.tbl_ur_failed,
            ["时间", "摄像头", "录像时段", "故障类型", "失败原因", "本地路径", "钉钉", "操作"],
            stretch_cols=(1, 4, 5),
            center_cols=(3, 6, 7),
        )
        self.tbl_ur_failed.horizontalHeader().setSectionResizeMode(7, QHeaderView.Fixed)
        self.tbl_ur_failed.setColumnWidth(7, 120)
        self.tbl_ur_failed.setMinimumHeight(160)
        lv3.addWidget(self.tbl_ur_failed, 1)
        self.ur_tabs.addTab(v3, "3. 失败与异常中心")

        # ---- 视图 4：钉钉推送历史 ----
        v4 = QWidget()
        lv4 = QVBoxLayout(v4)
        lv4.setContentsMargins(10, 10, 10, 8)
        lv4.setSpacing(8)
        dt_row = QHBoxLayout()
        dt_row.setSpacing(5)
        self.lbl_ur_dt_status = QLabel("限流 0/18 条/分 · 夜间免打扰：--")
        self.lbl_ur_dt_status.setStyleSheet(
            "background:#F5F5F7; border:1px solid #E5E5EA; border-radius:8px; "
            "padding:5px 10px; color:#6E6E73; font-size:11px;"
        )
        dt_row.addWidget(self.lbl_ur_dt_status, 1)
        self.ur_dt_cat_btns = {}
        for label, cat in (("全部", ""), ("日报", "daily"), ("失败告警", "fail_alert"),
                           ("紧急告警", "urgent"), ("成功事件", "ok_ev"), ("测试", "test")):
            b = QPushButton(label)
            b.setCheckable(True)
            b.setStyleSheet("font-size:11px; padding:4px 8px;")
            b.clicked.connect(lambda _c=False, ct=cat, lb=label: self._ur_set_dt_cat(ct, lb))
            self.ur_dt_cat_btns[cat] = b
            dt_row.addWidget(b)
        self.ur_dt_cat_btns[""].setChecked(True)
        lv4.addLayout(dt_row)
        self.tbl_ur_dt_history = QTableWidget()
        _style_table(
            self.tbl_ur_dt_history,
            ["时间", "分类", "标题", "状态", "说明", "操作"],
            stretch_cols=(2, 4),
            center_cols=(1, 3, 5),
        )
        self.tbl_ur_dt_history.horizontalHeader().setSectionResizeMode(5, QHeaderView.Fixed)
        self.tbl_ur_dt_history.setColumnWidth(5, 120)
        self.tbl_ur_dt_history.setMinimumHeight(170)
        lv4.addWidget(self.tbl_ur_dt_history, 1)
        self.ur_tabs.addTab(v4, "4. 钉钉推送历史")

        self._ur_build_complete = True
        return page

    def _ur_build_complete_check(self) -> bool:
        return bool(getattr(self, "_ur_build_complete", False))

    def _ur_refresh_date_combo(self, dates: list[str], current: str):
        self.cmb_ur_date.blockSignals(True)
        try:
            self.cmb_ur_date.clear()
            vals = list(dates or [])
            if current and current not in vals:
                vals.insert(0, current)
            for d in vals:
                self.cmb_ur_date.addItem(d)
            idx = self.cmb_ur_date.findText(current)
            if idx >= 0:
                self.cmb_ur_date.setCurrentIndex(idx)
        finally:
            self.cmb_ur_date.blockSignals(False)

    def _ur_on_date_changed(self, text: str):
        if not text or not self._ur_build_complete_check():
            return
        self._ur_date = text
        self._refresh_upload_records_ui(force=True)

    def _ur_prev_day(self):
        try:
            t = time.strptime(self._ur_date, "%Y-%m-%d")
            days = time.strftime("%Y-%m-%d", time.localtime(time.mktime(t) - 86400))
        except Exception:
            days = time.strftime("%Y-%m-%d")
        self._ur_date = days
        self._ur_refresh_date_combo(self.backup.list_available_record_dates(), days)
        self._refresh_upload_records_ui(force=True)

    def _ur_next_day(self):
        try:
            t = time.strptime(self._ur_date, "%Y-%m-%d")
            days = time.strftime("%Y-%m-%d", time.localtime(time.mktime(t) + 86400))
        except Exception:
            days = time.strftime("%Y-%m-%d")
        if days > time.strftime("%Y-%m-%d"):
            days = time.strftime("%Y-%m-%d")
        self._ur_date = days
        self._ur_refresh_date_combo(self.backup.list_available_record_dates(), days)
        self._refresh_upload_records_ui(force=True)

    def _ur_set_date(self, date_str: str):
        self._ur_date = str(date_str or time.strftime("%Y-%m-%d"))
        self._ur_refresh_date_combo(self.backup.list_available_record_dates(), self._ur_date)
        self._refresh_upload_records_ui(force=True)

    def _refresh_upload_records_ui(self, light: bool = False, force: bool = False):
        if not hasattr(self, "ur_tabs"):
            return
        now = time.time()
        if light and not force and (now - float(self._ur_last_refresh or 0.0)) < 3.0:
            return
        self._ur_last_refresh = now
        try:
            report = self.backup.get_daily_upload_report(self._ur_date)
        except Exception as exc:
            log.warning("刷新上传记录失败: %s", exc)
            report = {
                "date": self._ur_date, "available_dates": [self._ur_date],
                "kpi": {}, "per_camera": [], "records": [],
                "failed_folder": {"path": os.path.join(self.data_dir, "failed_uploads"), "file_count": 0, "total_bytes": 0},
            }
        self._ur_report = report
        dates = report.get("available_dates") or self.backup.list_available_record_dates()
        self._ur_refresh_date_combo(dates, self._ur_date)
        k = report.get("kpi") or {}
        self.lbl_ur_kpi_expected.setText(str(int(k.get("expected") or 0)))
        self.lbl_ur_kpi_ok.setText(str(int(k.get("ok") or 0)))
        self.lbl_ur_kpi_recovered.setText(str(int(k.get("recovered") or 0)))
        self.lbl_ur_kpi_pending.setText(str(int(k.get("pending") or 0)))
        self.lbl_ur_kpi_fail.setText(str(int(k.get("failed", k.get("total_fail", 0)) or 0)))
        self.lbl_ur_kpi_fail.setToolTip(
            f"未解决失败仅计可补救的拉流/上传失败；另有已过期 {int(k.get('expired') or 0)} 条（不计入红色待补）"
        )
        try:
            enabled = bool(self.notifier.get_config().get("enabled"))
            self.btn_ur_dingtalk.setText("钉钉推送设置 · 已开启" if enabled else "钉钉推送设置")
        except Exception:
            pass
        self._ur_render_camera_table()
        self._ur_render_camera_list()
        self._ur_apply_filters()
        self._ur_update_failed_center()
        self._ur_render_history()

    def _ur_render_camera_table(self):
        if not hasattr(self, "tbl_ur_cameras"):
            return
        report = getattr(self, "_ur_report", {}) or {}
        cams = list(report.get("per_camera") or [])
        if hasattr(self, "chk_ur_only_issue") and self.chk_ur_only_issue.isChecked():
            cams = [c for c in cams if int(c.get("fail") or 0) > 0 or int(c.get("pending") or 0) > 0
                    or (int(c.get("ok") or 0) + int(c.get("recovered") or 0)) < int(c.get("expected") or 0)]
        self._ur_cam_rows = cams
        tbl = self.tbl_ur_cameras
        tbl.clearContents()
        tbl.setRowCount(0)
        tbl.setRowCount(len(cams))
        for r, c in enumerate(cams):
            tbl.setRowHeight(r, 40)
            vals = [
                str(c.get("name") or c.get("mac") or "-"),
                str(int(c.get("expected") or 0)),
                str(int(c.get("ok") or 0)),
                str(int(c.get("recovered") or 0)),
                str(int(c.get("pending") or 0)),
                str(int(c.get("fail") or 0)),
                f"{float(c.get('rate_pct') or 0):.1f}%",
            ]
            for col, v in enumerate(vals):
                it = QTableWidgetItem(v)
                if col in (1, 2, 3, 4, 5, 6):
                    it.setTextAlignment(Qt.AlignCenter)
                if col == 5 and int(c.get("fail") or 0) > 0:
                    it.setForeground(QColor("#FF3B30"))
                elif col == 4 and int(c.get("pending") or 0) > 0:
                    it.setForeground(QColor("#007AFF"))
                elif col in (2, 3) and (int(c.get("ok") or 0) + int(c.get("recovered") or 0)) > 0:
                    it.setForeground(QColor("#248A3D"))
                tbl.setItem(r, col, it)
            bar = Timeline24hBar()
            bar.set_cells(c.get("timeline_48") or ["empty"] * 48)
            tbl.setCellWidget(r, 7, bar)
            op = QWidget()
            ol = QHBoxLayout(op)
            ol.setContentsMargins(4, 4, 4, 4)
            ol.setSpacing(4)
            b1 = _btn("明细", "", lambda _f=False, cam=dict(c): self._ur_show_camera_detail(cam))
            b2 = _btn("重传", "warn", lambda _f=False, cam=dict(c): self._ur_retry_camera(cam))
            for _b in (b1, b2):
                _b.setFixedHeight(26)
                _b.setStyleSheet("padding:2px 8px; font-size:11px;")
            ol.addWidget(b1)
            ol.addWidget(b2)
            tbl.setCellWidget(r, 8, op)

    def _ur_render_camera_list(self):
        if not hasattr(self, "list_ur_cams"):
            return
        report = getattr(self, "_ur_report", {}) or {}
        cams = list(report.get("per_camera") or [])
        self.list_ur_cams.blockSignals(True)
        self.list_ur_cams.clear()
        all_item = QListWidgetItem("全部摄像头")
        all_item.setData(Qt.UserRole, "")
        self.list_ur_cams.addItem(all_item)
        for c in cams:
            nm = str(c.get("name") or c.get("mac") or "-")
            fail_n = int(c.get("fail") or 0)
            text = f"{nm}" + (f" · {fail_n} 失败" if fail_n else "")
            it = QListWidgetItem(text)
            it.setData(Qt.UserRole, str(c.get("mac") or ""))
            if fail_n > 0:
                it.setForeground(QColor("#FF3B30"))
            self.list_ur_cams.addItem(it)
        self.list_ur_cams.setCurrentRow(0)
        self.list_ur_cams.blockSignals(False)
        self._ur_cam_filter = ""

    def _ur_on_camera_list_changed(self, current, _previous=None):
        if current is None:
            return
        self._ur_cam_filter = str(current.data(Qt.UserRole) or "")
        self._ur_apply_filters()

    def _ur_on_camera_double_click(self, row: int, _col: int):
        rows = getattr(self, "_ur_cam_rows", [])
        if 0 <= row < len(rows):
            self._ur_show_camera_detail(rows[row])

    def _ur_show_camera_detail(self, cam: dict):
        mac = str(cam.get("mac") or "")
        self._ur_cam_filter = mac
        if hasattr(self, "list_ur_cams"):
            for i in range(self.list_ur_cams.count()):
                it = self.list_ur_cams.item(i)
                if str(it.data(Qt.UserRole) or "") == mac:
                    self.list_ur_cams.setCurrentRow(i)
                    break
        self.ur_tabs.setCurrentIndex(1)
        self._ur_apply_filters()

    def _ur_retry_camera(self, cam: dict):
        mac = str(cam.get("mac") or "")
        try:
            n = self.backup.retry_failed_for_day(self._ur_date, mac=mac)
        except Exception as exc:
            QMessageBox.warning(self, "重传失败", str(exc))
            return
        self._refresh_upload_records_ui(force=True)
        QMessageBox.information(self, "重传已提交", f"已重新入队 {n} 个失败/待补切片")

    def _ur_set_status_filter(self, label: str):
        self._ur_status_filter = label
        for lb, b in getattr(self, "ur_status_btns", {}).items():
            b.setChecked(lb == label)
        self._ur_apply_filters()

    def _ur_apply_filters(self):
        if not hasattr(self, "tbl_ur_records"):
            return
        report = getattr(self, "_ur_report", {}) or {}
        recs = list(report.get("records") or [])
        mac_filter = str(getattr(self, "_ur_cam_filter", "") or "")
        if mac_filter:
            recs = [r for r in recs if str(r.get("mac") or "") == mac_filter]
        st_map = {
            "全部": None,
            "正常落云": ("ok",),
            "续传补传": ("recovered",),
            "缓存待传": ("pending",),
            "拉流失败": ("pull_fail",),
            "上传失败": ("up_fail",),
            "已过期": ("expired",),
        }
        st_target = st_map.get(getattr(self, "_ur_status_filter", "全部"))
        if st_target:
            recs = [r for r in recs if str(r.get("status") or "") in st_target]
        src = str(self.cmb_ur_source.currentData() or "")
        if src:
            recs = [r for r in recs if str(r.get("source") or "") == src]
        notify_sel = str(self.cmb_ur_notify.currentData() or "")
        if notify_sel == "yes":
            recs = [r for r in recs if r.get("dingtalk_notified")]
        elif notify_sel == "no":
            recs = [r for r in recs if not r.get("dingtalk_notified")]
        kw = self.ed_ur_search.text().strip().lower()
        if kw:
            recs = [
                r for r in recs
                if kw in " ".join(str(r.get(k) or "") for k in ("name", "mac", "slice", "err", "local_path", "cloud_path")).lower()
            ]
        self._ur_filtered_records = recs
        self._ur_render_record_table(recs)

    def _ur_status_text(self, status: str) -> str:
        return {
            "ok": "正常落云",
            "recovered": "续传补传",
            "pending": "缓存待传",
            "pull_fail": "拉流失败",
            "up_fail": "上传失败",
            "expired": "已过期",
        }.get(status, status or "-")

    def _ur_render_record_table(self, records: list[dict]):
        tbl = self.tbl_ur_records
        tbl.clearContents()
        tbl.setRowCount(0)
        tbl.setRowCount(len(records))
        for i, r in enumerate(records):
            tbl.setRowHeight(i, 38)
            st = str(r.get("status") or "")
            vals = [
                str(r.get("time_str") or ""),
                str(r.get("name") or "-"),
                str(r.get("slice") or "-"),
                str(r.get("source") or "-"),
                self._ur_status_text(st),
                fmt_bytes(int(r.get("bytes") or 0)) if r.get("bytes") else "-",
                "已推送" if r.get("dingtalk_notified") else "未推送",
            ]
            for c, v in enumerate(vals):
                it = QTableWidgetItem(v)
                if c in (3, 4, 5, 6):
                    it.setTextAlignment(Qt.AlignCenter)
                if c == 4:
                    if st == "ok":
                        it.setForeground(QColor("#248A3D"))
                    elif st == "recovered":
                        it.setForeground(QColor("#00A8E8"))
                    elif st == "pending":
                        it.setForeground(QColor("#007AFF"))
                    elif st == "expired":
                        it.setForeground(QColor("#86868B"))
                    else:
                        it.setForeground(QColor("#FF3B30"))
                tbl.setItem(i, c, it)
            op = QWidget()
            ol = QHBoxLayout(op)
            ol.setContentsMargins(4, 4, 4, 4)
            ol.setSpacing(4)
            rec_btns = [_btn("查看", "", lambda _f=False, rec=dict(r): self._ur_view_record(rec))]
            if st != "expired":
                rec_btns.append(_btn("重传", "warn", lambda _f=False, rec=dict(r): self._ur_retry_slice(rec)))
            rec_btns.append(_btn("进度", "", lambda _f=False, rec=dict(r): self._ur_show_progress(rec)))
            for _b in rec_btns:
                _b.setFixedHeight(26)
                _b.setStyleSheet("padding:2px 6px; font-size:11px;")
                ol.addWidget(_b)
            tbl.setCellWidget(i, 7, op)

    def _ur_view_record(self, rec: dict):
        md = "\n".join([
            f"### {self._ur_status_text(str(rec.get('status') or ''))} · {rec.get('name') or '-'}",
            f"- 录像时段：{rec.get('slice') or '-'}",
            f"- 归档来源：{rec.get('source') or '-'}",
            f"- 大小：{fmt_bytes(int(rec.get('bytes') or 0))}",
            f"- 云盘路径：{rec.get('cloud_path') or '-'}",
            f"- 本地路径：{rec.get('local_path') or '-'}",
            f"- 失败原因：{rec.get('err') or '无'}",
            f"- 钉钉已通知：{'是' if rec.get('dingtalk_notified') else '否'}",
        ])
        self._ur_show_markdown_dialog("切片详情", md)

    def _ur_show_progress(self, rec: dict):
        st = str(rec.get("status") or "")
        if st == "pending":
            QMessageBox.information(self, "上传进度", f"{rec.get('name')} {rec.get('slice')} 正在等待/进行后台上传")
        else:
            QMessageBox.information(self, "上传进度", f"{rec.get('name')} {rec.get('slice')}：{self._ur_status_text(st)}")

    def _ur_retry_slice(self, rec: dict):
        if str(rec.get("status") or "") == "expired":
            return
        try:
            ok = self.backup.retry_single_slice(str(rec.get("mac") or ""), int(rec.get("start") or 0), int(rec.get("end") or 0))
        except Exception as exc:
            QMessageBox.warning(self, "重传失败", str(exc))
            return
        self._refresh_upload_records_ui(force=True)
        QMessageBox.information(self, "重传", "已重新入队重传" if ok else "该切片当前未处于失败状态或已在队列中")

    def _ur_export_csv(self):
        path, _ = QFileDialog.getSaveFileName(
            self, "导出日报 CSV", f"upload_report_{self._ur_date}.csv", "CSV 文件 (*.csv)"
        )
        if not path:
            return
        try:
            n = self.backup.export_daily_csv(list((self._ur_report or {}).get("records") or []), path)
            QMessageBox.information(self, "导出成功", f"已导出 {n} 条记录到：\n{path}")
        except Exception as exc:
            QMessageBox.critical(self, "导出失败", str(exc))

    def _ur_export_filtered_csv(self):
        path, _ = QFileDialog.getSaveFileName(
            self, "导出筛选 CSV", f"upload_filtered_{self._ur_date}.csv", "CSV 文件 (*.csv)"
        )
        if not path:
            return
        try:
            n = self.backup.export_daily_csv(list(getattr(self, "_ur_filtered_records", []) or []), path)
            QMessageBox.information(self, "导出成功", f"已导出 {n} 条筛选记录到：\n{path}")
        except Exception as exc:
            QMessageBox.critical(self, "导出失败", str(exc))

    def _ur_set_fail_filter(self, label: str):
        self._ur_fail_filter = label
        for lb, b in getattr(self, "ur_fail_btns", {}).items():
            b.setChecked(lb == label)
        self._ur_update_failed_center()

    def _ur_update_failed_center(self):
        if not hasattr(self, "tbl_ur_failed"):
            return
        report = getattr(self, "_ur_report", {}) or {}
        folder = report.get("failed_folder") or {}
        n_files = int(folder.get("file_count") or 0)
        n_bytes = int(folder.get("total_bytes") or 0)
        self.lbl_ur_failed_banner.setText(
            f"独立失败待补目录：data\\failed_uploads\\（{n_files} 个 MP4 · {fmt_bytes(n_bytes)}）"
        )
        fails = [r for r in (report.get("records") or []) if str(r.get("status") or "") in ("pull_fail", "up_fail")]
        flt = getattr(self, "_ur_fail_filter", "全部")
        if flt == "拉流失败":
            fails = [r for r in fails if r.get("status") == "pull_fail"]
        elif flt == "上传失败":
            fails = [r for r in fails if r.get("status") == "up_fail"]
        elif flt == "云端校验失败":
            fails = [r for r in fails if r.get("status") in ("verify_fail", "merge_fail")]
        self._ur_failed_records = fails
        tbl = self.tbl_ur_failed
        tbl.clearContents()
        tbl.setRowCount(0)
        tbl.setRowCount(len(fails))
        for i, r in enumerate(fails):
            tbl.setRowHeight(i, 38)
            st = str(r.get("status") or "up_fail")
            label = "拉流失败" if st == "pull_fail" else ("上传失败" if st == "up_fail" else st)
            vals = [
                str(r.get("time_str") or ""),
                str(r.get("name") or "-"),
                str(r.get("slice") or "-"),
                label,
                str(r.get("err") or "-"),
                str(r.get("local_path") or "-"),
                "已推送" if r.get("dingtalk_notified") else "未推送",
            ]
            for c, v in enumerate(vals):
                it = QTableWidgetItem(v)
                if c in (3, 6):
                    it.setTextAlignment(Qt.AlignCenter)
                if c == 3:
                    it.setForeground(QColor("#FF3B30"))
                tbl.setItem(i, c, it)
            op = QWidget()
            ol = QHBoxLayout(op)
            ol.setContentsMargins(4, 4, 4, 4)
            ol.setSpacing(4)
            if r.get("local_path"):
                b_loc = _btn("定位", "", lambda _f=False, p=str(r.get("local_path")): self._ur_locate_file(p))
                b_loc.setFixedHeight(26)
                b_loc.setStyleSheet("padding:2px 8px; font-size:11px;")
                ol.addWidget(b_loc)
            b_ret = _btn("重传", "warn", lambda _f=False, rec=dict(r): self._ur_retry_slice(rec))
            b_ret.setFixedHeight(26)
            b_ret.setStyleSheet("padding:2px 8px; font-size:11px;")
            ol.addWidget(b_ret)
            tbl.setCellWidget(i, 7, op)

    def _ur_open_failed_dir(self):
        path = getattr(self.transfer, "failed_dir", "") or os.path.join(self.data_dir, "failed_uploads")
        try:
            os.makedirs(path, exist_ok=True)
            os.startfile(path)
        except Exception as exc:
            QMessageBox.information(self, "失败待补目录", f"{path}\n{exc}")

    def _ur_locate_file(self, path: str):
        if not path or not os.path.exists(path):
            QMessageBox.information(self, "定位", "该本地文件已不存在（可能已补传成功并清理）")
            return
        try:
            subprocess.Popen(["explorer", "/select,", os.path.normpath(path)])
        except Exception as exc:
            QMessageBox.information(self, "定位", f"{path}\n{exc}")

    def _ur_clear_expired(self):
        try:
            res = self.backup.clear_expired_fail_records() or {}
        except Exception as exc:
            QMessageBox.warning(self, "清理失败", str(exc))
            return
        n = int(res.get("removed", res.get("cleared", res.get("state_removed", 0))) or 0)
        try:
            self._refresh_upload_records_ui(force=True)
        except Exception:
            pass
        QMessageBox.information(
            self, "清理完成", f"已清理 {n} 条超期拉流失败记录（含本地缓存已失效记录，保留 failed_uploads 中真实待补文件）"
        )

    def _ur_retry_all_failed(self):
        try:
            n = self.backup.retry_failed_for_day(self._ur_date)
        except Exception as exc:
            QMessageBox.warning(self, "重传失败", str(exc))
            return
        self._refresh_upload_records_ui(force=True)
        QMessageBox.information(self, "一键重传", f"已重新投递 {n} 个失败/待补任务")

    def _ur_retry_day(self):
        self._ur_retry_all_failed()

    def _ur_push_failures_dingtalk(self):
        fails = list(getattr(self, "_ur_failed_records", []) or [])
        if not fails:
            QMessageBox.information(self, "推送失败清单", "当日没有未解决的失败记录")
            return
        try:
            for r in fails[:20]:
                self.notifier.notify_failure(
                    "up_fail" if r.get("status") == "up_fail" else "pull_fail",
                    r.get("name") or "", r.get("slice") or "", r.get("err") or "",
                    local_path=r.get("local_path") or "", mac=r.get("mac") or "",
                    start=int(r.get("start") or 0), end=int(r.get("end") or 0),
                    day=r.get("day") or self._ur_date,
                )
            ok = self.notifier.flush_failures(force=True)
        except Exception as exc:
            QMessageBox.warning(self, "推送失败", str(exc))
            return
        self._ur_render_history()
        QMessageBox.information(self, "推送失败清单", "失败清单已推送到钉钉" if ok else "钉钉未开启或发送失败，请检查钉钉设置")

    def _ur_set_dt_cat(self, cat: str, label: str):
        self._ur_dt_cat_filter = cat
        for ct, b in getattr(self, "ur_dt_cat_btns", {}).items():
            b.setChecked(ct == cat)
        self._ur_render_history()

    def _ur_render_history(self):
        if not hasattr(self, "tbl_ur_dt_history"):
            return
        try:
            st = self.notifier.status()
            quiet_txt = "开启" if st.get("quiet_enabled") else "关闭"
            in_q = "（当前免打扰中）" if st.get("in_quiet") else ""
            self.lbl_ur_dt_status.setText(
                f"限流 {int(st.get('rate_count') or 0)}/{int(st.get('rate_limit') or 18)} 条/分 · "
                f"夜间免打扰：{quiet_txt}{in_q} · 待合并失败 {int(st.get('pending_failures') or 0)} 条"
            )
            rows = self.notifier.list_history(limit=200, category=getattr(self, "_ur_dt_cat_filter", ""))
        except Exception:
            rows = []
        self._ur_dt_rows = rows
        cat_label = {
            "daily": "日报", "fail_alert": "失败告警", "urgent": "紧急告警",
            "ok_ev": "成功事件", "test": "测试",
        }
        tbl = self.tbl_ur_dt_history
        tbl.clearContents()
        tbl.setRowCount(0)
        tbl.setRowCount(len(rows))
        for i, r in enumerate(rows):
            tbl.setRowHeight(i, 38)
            ts = float(r.get("ts") or 0)
            vals = [
                time.strftime("%m-%d %H:%M:%S", time.localtime(ts)) if ts else "-",
                cat_label.get(str(r.get("category") or ""), str(r.get("category") or "-")),
                str(r.get("title") or "-"),
                "成功" if r.get("ok") else f"失败({r.get('errcode')})",
                str(r.get("errmsg") or ""),
            ]
            for c, v in enumerate(vals):
                it = QTableWidgetItem(v)
                if c in (1, 3):
                    it.setTextAlignment(Qt.AlignCenter)
                if c == 3:
                    it.setForeground(QColor("#248A3D" if r.get("ok") else "#FF3B30"))
                tbl.setItem(i, c, it)
            op = QWidget()
            ol = QHBoxLayout(op)
            ol.setContentsMargins(4, 4, 4, 4)
            ol.setSpacing(4)
            for _b in (
                _btn("详情", "", lambda _f=False, rec=dict(r): self._ur_history_detail(rec)),
                _btn("重发", "soft", lambda _f=False, rid=str(r.get("id") or ""): self._ur_history_resend(rid)),
            ):
                _b.setFixedHeight(26)
                _b.setStyleSheet("padding:2px 8px; font-size:11px;")
                ol.addWidget(_b)
            tbl.setCellWidget(i, 5, op)

    def _ur_show_markdown_dialog(self, title: str, markdown: str):
        dlg = QDialog(self)
        dlg.setWindowTitle(title)
        dlg.resize(560, 420)
        lay = QVBoxLayout(dlg)
        txt = QPlainTextEdit()
        txt.setReadOnly(True)
        txt.setPlainText(str(markdown or ""))
        lay.addWidget(txt, 1)
        row = QHBoxLayout()
        row.addStretch()
        row.addWidget(_btn("关闭", "primary", dlg.accept))
        lay.addLayout(row)
        dlg.exec()

    def _ur_history_detail(self, rec: dict):
        self._ur_show_markdown_dialog("钉钉推送详情", str(rec.get("markdown") or ""))

    def _ur_history_resend(self, rid: str):
        try:
            ok = self.notifier.resend(rid)
        except Exception as exc:
            QMessageBox.warning(self, "重发失败", str(exc))
            return
        self._ur_render_history()
        QMessageBox.information(self, "重发", "已重新发送" if ok else "重发失败，请检查钉钉配置或限流")

    def _ur_open_dingtalk_settings(self):
        dlg = DingTalkSettingsDialog(
            self, self.notifier, self._ur_on_dingtalk_saved,
            report_provider=self.backup.get_daily_upload_report,
            sys_status_provider=self.backup.get_system_status,
        )
        dlg.exec()
        self._ur_on_dingtalk_saved()

    def _ur_on_dingtalk_saved(self):
        try:
            enabled = bool(self.notifier.get_config().get("enabled"))
            self.btn_ur_dingtalk.setText("钉钉推送设置 · 已开启" if enabled else "钉钉推送设置")
        except Exception:
            pass
        if hasattr(self, "ur_tabs"):
            self._ur_render_history()

    def _ur_push_daily(self):
        self.btn_ur_push_daily.setEnabled(False)
        self.btn_ur_push_daily.setText("推送中...")

        def _work():
            try:
                ok = self.notifier.send_daily(self._ur_date, manual=True)
            except Exception:
                ok = False

            def _done():
                self.btn_ur_push_daily.setEnabled(True)
                self.btn_ur_push_daily.setText("立即推日报")
                self._ur_render_history()
                if not ok:
                    QMessageBox.warning(self, "推送日报", "日报推送失败，请检查钉钉 Webhook / 开关 / 限流配置")

            try:
                self.bridge.call(_done)
            except Exception:
                pass

        threading.Thread(target=_work, daemon=True, name="dingtalk-daily").start()

    # ---------- 页面 3：可选 WinFsp 挂载盘 ----------

    def _build_page_mount(self) -> QWidget:
        page = QWidget()
        lay = QVBoxLayout(page)
        lay.setContentsMargins(20, 18, 20, 18)
        lay.setSpacing(12)

        ban = QFrame()
        ban.setObjectName("InfoBanner")
        bl = QVBoxLayout(ban)
        bl.setContentsMargins(16, 12, 16, 12)
        t = QLabel(
            "可选功能：云盘上传下载与监控视频自动备份默认均走移动云盘直传通道，完全无需挂载盘。\n"
            "仅当您希望在 Windows 资源管理器中把移动云盘当作本地磁盘（M: ~ Z:）直接编辑文件时，才需安装 WinFsp 并按需挂载。\n"
            "云电脑环境如限制安装驱动，可全程使用免挂载直传功能，无需安装 WinFsp。"
        )
        t.setWordWrap(True)
        t.setStyleSheet("color:#1D1D1F; font-size:12px;")
        bl.addWidget(t)
        lay.addWidget(ban)

        self.lbl_winfsp = QLabel("")
        self.lbl_winfsp.setStyleSheet("font-size:13px; font-weight:700;")
        lay.addWidget(self.lbl_winfsp)

        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setFrameShape(QFrame.NoFrame)
        self.mount_container = QWidget()
        self.mount_layout = QVBoxLayout(self.mount_container)
        self.mount_layout.setSpacing(10)
        self.mount_layout.setContentsMargins(0, 0, 0, 0)
        scroll.setWidget(self.mount_container)
        lay.addWidget(scroll, 1)
        return page

    def _refresh_mount_cards(self):
        has_winfsp = check_winfsp_installed()
        if has_winfsp:
            self.lbl_winfsp.setText("WinFsp 驱动已就绪，可按需挂载移动云盘盘符")
            self.lbl_winfsp.setStyleSheet("font-size:13px; font-weight:700; color:#248A3D;")
        else:
            self.lbl_winfsp.setText("未检测到 WinFsp（不影响直传上传下载与监控自动备份；如需挂载请先安装 WinFsp 2.x）")
            self.lbl_winfsp.setStyleSheet("font-size:12px; font-weight:600; color:#C93400;")

        while self.mount_layout.count():
            item = self.mount_layout.takeAt(0)
            if item.widget():
                item.widget().deleteLater()

        if not self.clients:
            lbl = QLabel("尚未登录中国移动云盘账号")
            lbl.setStyleSheet("color:#6E6E73; padding:24px;")
            self.mount_layout.addWidget(lbl)
            self.mount_layout.addStretch()
            return

        used = logical_drives()
        for acc in self.clients:
            card = _make_card()
            hl = QHBoxLayout(card)
            hl.setContentsMargins(16, 14, 16, 14)
            m = self.mounts.get(acc)
            mounted = bool(m and m.get("fs") is not None)
            saved = token_store.get_drive_letter(acc) or "M"
            if saved in used and not mounted:
                for cand in AVAILABLE_DRIVES:
                    if cand not in used:
                        saved = cand
                        break

            lbl_a = QLabel(f"移动云盘  {acc}")
            lbl_a.setStyleSheet("font-size:14px; font-weight:700; color:#1D1D1F;")
            hl.addWidget(lbl_a)

            lbl_s = QLabel(f"已挂载到 {m['drive']}:" if mounted else "未挂载（直传通道正常）")
            lbl_s.setStyleSheet(f"font-size:12px; margin-left:14px; color:{'#248A3D' if mounted else '#6E6E73'};")
            hl.addWidget(lbl_s)
            hl.addStretch()

            if mounted:
                drv = m["drive"]
                hl.addWidget(_btn(f"打开 {drv}:", "soft", lambda _=False, d=drv: os.startfile(f"{d}:\\")))
                hl.addWidget(_btn("卸载盘符", "danger", lambda _=False, a=acc: self._unmount_account(a)))
            else:
                hl.addWidget(QLabel("盘符："))
                cmb = QComboBox()
                cmb.addItems(AVAILABLE_DRIVES)
                cmb.setCurrentText(saved)
                cmb.setFixedWidth(72)
                hl.addWidget(cmb)
                b_m = _btn("挂载为盘符", "primary", lambda _=False, a=acc, c=cmb: self._mount_account(a, c.currentText()))
                b_m.setEnabled(has_winfsp)
                hl.addWidget(b_m)
            self.mount_layout.addWidget(card)
        self.mount_layout.addStretch()

    def _mount_account(self, account: str, letter: str):
        cli = self.clients.get(account)
        if not cli:
            return
        if letter in logical_drives():
            QMessageBox.warning(self, "盘符冲突", f"盘符 {letter}: 已被系统占用")
            return

        def _work():
            with self._mount_lock:
                try:
                    import cloud_fs

                    tag = "".join(ch for ch in str(account)[-6:] if ch.isalnum()) or "acc"
                    tdir = os.path.join(self.data_dir, f"mount_temp_{tag}")
                    os.makedirs(tdir, exist_ok=True)
                    fs, ops = cloud_fs.mount_cloud_disk(
                        cli, f"{letter}:", f"移动云盘-{account[-4:]}", tdir, status_cb=lambda s: log.info("[mount] %s", s)
                    )
                    self.mounts[account] = {"fs": fs, "ops": ops, "drive": letter}
                    token_store.set_drive_letter(account, letter)
                    self.bridge.call(self._refresh_mount_cards)
                except Exception as exc:
                    log.exception("挂载失败")
                    self.bridge.call(lambda e=exc: QMessageBox.critical(self, "挂载失败", str(e)))

        threading.Thread(target=_work, daemon=True).start()

    def _unmount_account(self, account: str):
        m = self.mounts.pop(account, None)
        if not m:
            return

        def _work():
            try:
                if m.get("ops"):
                    m["ops"].shutdown(wait=False)
                if m.get("fs"):
                    m["fs"].stop()
            except Exception as exc:
                log.warning("卸载异常: %s", exc)
            self.bridge.call(self._refresh_mount_cards)

        threading.Thread(target=_work, daemon=True).start()

    # ---------- 页面 4：账号与系统日志 ----------

    def _build_page_accounts(self) -> QWidget:
        page = QWidget()
        lay = QVBoxLayout(page)
        lay.setContentsMargins(20, 18, 20, 18)
        lay.setSpacing(12)

        # 账号卡片
        card = _make_card()
        clay = QVBoxLayout(card)
        clay.setContentsMargins(16, 14, 16, 14)
        clay.setSpacing(10)

        h = QLabel("中国移动云盘账号")
        h.setStyleSheet("font-size:13.5px; font-weight:600; color:#1D1D1F;")
        clay.addWidget(h)

        bar = QHBoxLayout()
        bar.setSpacing(8)
        bar.addWidget(_btn("添加云盘账号", "primary", self._open_139_login, "plus"))
        bar.addWidget(_btn("续期选中", "", self._refresh_selected_139_token, "refresh"))
        bar.addWidget(_btn("移除选中", "danger", self._remove_selected_139, "trash"))
        bar.addStretch()
        clay.addLayout(bar)

        self.tbl_accs = QTableWidget()
        _style_table(self.tbl_accs, ["移动云盘账号", "Token 剩余有效期", "通道状态"], stretch_cols=(2,), center_cols=(1,))
        self.tbl_accs.setFixedHeight(112)
        clay.addWidget(self.tbl_accs)

        yk_hdr = QLabel("移动爱家摄像头账号（支持多账号自动去重）")
        yk_hdr.setStyleSheet("font-size:13.5px; font-weight:600; color:#1D1D1F; margin-top:4px;")
        clay.addWidget(yk_hdr)

        yk_bar = QHBoxLayout()
        yk_bar.setSpacing(8)
        yk_bar.addWidget(_btn("扫码添加爱家", "primary", self._open_ydkj_qr, "qrcode"))
        yk_bar.addWidget(_btn("网页导入", "soft", self._open_ydkj_web_import, "globe"))
        yk_bar.addWidget(_btn("检测并续期全部", "", self._check_and_refresh_ydkj, "refresh"))
        yk_bar.addWidget(_btn("移除选中", "danger", self._remove_selected_ydkj, "trash"))
        yk_bar.addStretch()
        clay.addLayout(yk_bar)

        self.tbl_yk_accs = QTableWidget()
        _style_table(self.tbl_yk_accs, ["移动爱家账号", "VSS 有效期", "sdToken 有效期", "设备与状态"], stretch_cols=(3,), center_cols=(1, 2))
        self.tbl_yk_accs.setFixedHeight(112)
        clay.addWidget(self.tbl_yk_accs)
        lay.addWidget(card)

        # 日志卡片
        lcard = _make_card()
        llay = QVBoxLayout(lcard)
        llay.setContentsMargins(16, 14, 16, 14)
        llay.setSpacing(8)
        lh = QHBoxLayout()
        lt = QLabel("运行日志")
        lt.setStyleSheet("font-size:13.5px; font-weight:600; color:#1D1D1F;")
        lh.addWidget(lt)
        lh.addStretch()
        lh.addWidget(_btn("打开数据目录", "", lambda: os.startfile(self.data_dir), "folder"))
        llay.addLayout(lh)

        self.txt_log = QPlainTextEdit()
        self.txt_log.setObjectName("LogBox")
        self.txt_log.setReadOnly(True)
        self.txt_log.setMaximumBlockCount(1500)
        llay.addWidget(self.txt_log, 1)
        lay.addWidget(lcard, 1)
        return page

    def _open_139_login(self):
        def _ok(res: dict):
            token_store.save_account(
                account=res["account"],
                authorization=res["authorization"],
                extra={"user_domain_id": res.get("user_domain_id"), "router_info": res.get("router_info") or []},
                provider=PROVIDER_139,
            )
            log.info("移动云盘账号 %s 登录成功！", sanitize_log_text(res["account"]))
            self.backup.cloud_auth_lost = False
            if "移动云盘登录" in (self.backup.last_error or ""):
                self.backup.last_error = ""
            self._reload_cloud_clients()
            self._sync_account_combos()
            self._refresh_accounts_table()
            self._refresh_backup_ui()
            self._refresh_browser(force=True)
            self.transfer.recover_pending_tasks(default_cloud_root=self.backup._cloud_root())

        Cloud139LoginDialog(self, _ok).exec()

    def _selected_account_phone(self) -> str:
        rows = sorted({ix.row() for ix in self.tbl_accs.selectedIndexes()})
        if not rows:
            return ""
        it = self.tbl_accs.item(rows[0], 0)
        return it.text() if it else ""

    def _refresh_selected_139_token(self):
        acc = self._selected_account_phone()
        cli = self.clients.get(acc)
        if not cli:
            return

        def _work():
            try:
                new_auth = cli.refresh_token()
                token_store.update_account_token(acc, new_auth)
                self.backup.cloud_auth_lost = False
                if "移动云盘登录" in (self.backup.last_error or ""):
                    self.backup.last_error = ""
                self.bridge.call(lambda: (self._refresh_accounts_table(), self._refresh_backup_ui(), QMessageBox.information(self, "成功", f"{acc} Token 续期成功")))
            except Exception as exc:
                self.bridge.call(lambda e=exc: QMessageBox.critical(self, "续期失败", str(e)))

        threading.Thread(target=_work, daemon=True).start()

    def _remove_selected_139(self):
        acc = self._selected_account_phone()
        if not acc:
            return
        if QMessageBox.question(self, "确认移除", f"确定移除移动云盘账号 {acc}？") != QMessageBox.Yes:
            return
        if acc in self.mounts:
            self._unmount_account(acc)
        token_store.remove_account(acc)
        self._reload_cloud_clients()
        self._sync_account_combos()
        self._refresh_accounts_table()
        self._refresh_browser(force=True)

    def _selected_ydkj_phone(self) -> str:
        rows = sorted({ix.row() for ix in self.tbl_yk_accs.selectedIndexes()})
        if not rows:
            return ""
        it = self.tbl_yk_accs.item(rows[0], 0)
        return it.text() if it else ""

    def _remove_selected_ydkj(self):
        ph = self._selected_ydkj_phone()
        if not ph:
            QMessageBox.information(self, "提示", "请先选中一个移动爱家账号")
            return
        if QMessageBox.question(self, "确认移除", f"确定移除移动爱家账号 {ph}？") != QMessageBox.Yes:
            return
        if hasattr(self.yk, "remove_account"):
            self.yk.remove_account(ph)
        self._refresh_accounts_table()
        self._refresh_backup_ui()

    def _check_and_refresh_ydkj(self):
        if not self.yk.logged_in():
            QMessageBox.warning(self, "提示", "尚未登录移动爱家账号，请先扫码或网页导入")
            return

        def _work():
            lines = []
            try:
                devs = self.yk.get_devices(force=True) or []
                lines.append(
                    f"全部爱家账号接口验证通过：共识别 {len(devs)} 台去重摄像头（云存 {sum(1 for d in devs if d.get('cloud_status')==1)} 台）"
                )
                self.backup.auth_lost = False
            except Exception as exc:
                lines.append(f"设备接口校验失败：{exc}")
            try:
                r1 = self.yk.refresh_vss_token(min_hours=9999)
                lines.append(
                    f"VSS token 已换新并落盘（{len(r1)} 个账号）" if isinstance(r1, dict) and r1 else "所有账号 VSS token 仍在有效期内（服务端 1008 无需提前换）"
                )
            except Exception as exc:
                lines.append(f"VSS 续期异常：{exc}")
            try:
                r2 = self.yk.refresh_sd_token(min_hours=9999)
                lines.append(
                    f"sdToken 已换新并落盘（{len(r2)} 个账号）" if isinstance(r2, dict) and r2 else "所有账号 sdToken 无需更新"
                )
            except Exception as exc:
                lines.append(f"sdToken 续期异常：{exc}")
            now = time.time()
            for a in (self.yk.list_accounts() if hasattr(self.yk, "list_accounts") else []):
                vl = (a["vss_expire"] / 1000.0 - now) / 3600.0 if a["vss_expire"] else 0
                sl = (a["token_expire"] / 1000.0 - now) / 3600.0 if a["token_expire"] else 0
                lines.append(f"• {a['phone']}：VSS 约剩 {max(0, vl):.1f}h · sdToken 约剩 {max(0, sl):.1f}h")
            self.bridge.call(
                lambda: (
                    self._refresh_accounts_table(),
                    self._refresh_backup_ui(),
                    QMessageBox.information(self, "移动爱家多账号检测与续期", "\n".join(lines)),
                )
            )

        threading.Thread(target=_work, daemon=True).start()

    def _open_ydkj_qr(self):
        def _ok(info: dict):
            self.backup.auth_lost = False
            log.info("移动爱家扫码登录成功：%s", sanitize_log_text(info.get("phone") or ""))
            self._refresh_backup_ui()
            self._refresh_accounts_table()
            self._refresh_cameras()

        YdkjQrDialog(self, self.yk, _ok).exec()

    def _open_ydkj_web_import(self):
        QMessageBox.information(
            self,
            "网页自动导入登录",
            "即将打开官方网页版（video.komect.com/ydkj/），\n请在弹出的浏览器中扫码或短信登录，登录成功后本软件将自动读取并导入凭证！",
        )

        def _work():
            res = web_login.import_tokens(timeout=300, on_log=lambda m: log.info("[web_login] %s", m))
            if res.get("error"):
                self.bridge.call(lambda: QMessageBox.critical(self, "导入失败", res["error"]))
                return
            try:
                self.yk.apply_web_tokens(res["token"], res.get("sd_token"), res.get("phone"))
                self.backup.auth_lost = False
                self.bridge.call(
                    lambda: (
                        self._refresh_backup_ui(),
                        self._refresh_accounts_table(),
                        self._refresh_cameras(),
                        QMessageBox.information(self, "导入成功", f"移动爱家账号 {self.yk.phone} 已导入！"),
                    )
                )
            except Exception as exc:
                self.bridge.call(lambda e=exc: QMessageBox.critical(self, "导入失败", str(e)))

        threading.Thread(target=_work, daemon=True).start()

    def _refresh_accounts_table(self):
        accs = list(self.clients.items())
        self.tbl_accs.setRowCount(len(accs))
        for i, (acc, cli) in enumerate(accs):
            days = cli.token_days_left()
            left_txt = f"剩余 {days:.1f} 天（自动续期）" if days is not None else "有效（自动续期）"
            st_txt = "● 直传通道就绪" + (f" · 已挂载 {self.mounts[acc]['drive']}:" if acc in self.mounts else "")
            self.tbl_accs.setItem(i, 0, QTableWidgetItem(acc))
            it_left = QTableWidgetItem(left_txt)
            it_left.setTextAlignment(Qt.AlignCenter)
            self.tbl_accs.setItem(i, 1, it_left)
            it_st = QTableWidgetItem(st_txt)
            it_st.setForeground(QColor("#248A3D"))
            self.tbl_accs.setItem(i, 2, it_st)
        yk_accs = self.yk.list_accounts() if hasattr(self.yk, "list_accounts") else []
        self.tbl_yk_accs.setRowCount(len(yk_accs))
        now = time.time()
        for i, a in enumerate(yk_accs):
            vl = (a["vss_expire"] / 1000.0 - now) / 3600.0 if a["vss_expire"] else 0
            sl = (a["token_expire"] / 1000.0 - now) / 3600.0 if a["token_expire"] else 0
            self.tbl_yk_accs.setItem(i, 0, QTableWidgetItem(a["phone"]))
            it_vss = QTableWidgetItem(f"约剩 {max(0, vl):.1f}h" if a["vss_expire"] else "有效")
            it_vss.setTextAlignment(Qt.AlignCenter)
            self.tbl_yk_accs.setItem(i, 1, it_vss)
            it_sd = QTableWidgetItem(f"约剩 {max(0, sl):.1f}h" if a["token_expire"] else "有效")
            it_sd.setTextAlignment(Qt.AlignCenter)
            self.tbl_yk_accs.setItem(i, 2, it_sd)
            if a.get("last_error"):
                st_it = QTableWidgetItem(f"● 异常：{a['last_error'][:50]}")
                st_it.setForeground(QColor("#D70015"))
            else:
                dc = a.get("device_count", 0)
                st_it = QTableWidgetItem(f"● 已登录 · {dc} 台设备（自动续期）" if dc else "● 已登录（自动续期）")
                st_it.setForeground(QColor("#248A3D"))
            self.tbl_yk_accs.setItem(i, 3, st_it)

    def _sync_account_combos(self):
        accs = list(self.clients.keys())
        self.cmb_file_acc.blockSignals(True)
        self.cmb_file_acc.clear()
        self.cmb_file_acc.addItems(accs)
        if self._browser_account in accs:
            self.cmb_file_acc.setCurrentText(self._browser_account)
        elif accs:
            self._browser_account = accs[0]
            self.cmb_file_acc.setCurrentText(accs[0])
        self.cmb_file_acc.blockSignals(False)

        bk_vals = ["自动选择第一个账号"] + accs
        cur_bk = self.backup.get_config().get("target_account") or ""
        self.cmb_bk_acc.blockSignals(True)
        self.cmb_bk_acc.clear()
        self.cmb_bk_acc.addItems(bk_vals)
        self.cmb_bk_acc.setCurrentText(cur_bk if cur_bk in accs else bk_vals[0])
        self.cmb_bk_acc.blockSignals(False)

    # ---------- 原生 Qt 系统托盘 & 定时刷新 ----------

    def _setup_tray(self):
        self._tray = None
        if not QSystemTrayIcon.isSystemTrayAvailable():
            return
        ico_p = _asset_path("app.ico")
        icon = QIcon(ico_p) if os.path.exists(ico_p) else self.windowIcon()
        tray = QSystemTrayIcon(icon, self)
        tray.setToolTip(f"{APP_NAME} v{APP_VERSION}")
        menu = QMenu(self)
        act_show = QAction("显示主窗口", self)
        act_show.triggered.connect(self._show_window)
        act_pause = QAction("暂停 / 继续监控备份", self)
        act_pause.triggered.connect(self._toggle_bk_pause)
        act_quit = QAction("安全退出", self)
        act_quit.triggered.connect(self._quit_app)
        menu.addAction(act_show)
        menu.addAction(act_pause)
        menu.addSeparator()
        menu.addAction(act_quit)
        tray.setContextMenu(menu)
        tray.activated.connect(lambda reason: self._show_window() if reason == QSystemTrayIcon.DoubleClick else None)
        tray.show()
        self._tray = tray

    def _show_window(self):
        self.showNormal()
        self.raise_()
        self.activateWindow()

    def closeEvent(self, event):
        if not self._force_quit and self._tray is not None and self._tray.isVisible():
            event.ignore()
            self.hide()
            log.info("主窗口已最小化至系统托盘（后台继续执行直传与监控自动备份）")
            return
        self._shutdown_engines()
        event.accept()

    def _quit_app(self):
        self._force_quit = True
        self._shutdown_engines()
        if self._tray is not None:
            self._tray.hide()
        QApplication.quit()

    def _shutdown_engines(self):
        self._stop_all = True
        try:
            if getattr(self, "_timer", None) is not None:
                self._timer.stop()
        except Exception:
            pass
        try:
            self.backup.stop()
        except Exception as exc:
            log.warning("停止监控备份引擎异常: %s", exc)
        try:
            self.transfer.stop()
        except Exception as exc:
            log.warning("停止直传引擎异常: %s", exc)
        try:
            if getattr(self, "notifier", None) is not None:
                self.notifier.stop()
        except Exception as exc:
            log.warning("停止钉钉推送引擎异常: %s", exc)
        _set_system_awake(False)
        for acc in list(self.mounts.keys()):
            m = self.mounts.pop(acc, None)
            if m:
                try:
                    if m.get("ops"):
                        m["ops"].shutdown(wait=False)
                    if m.get("fs"):
                        m["fs"].stop()
                except Exception:
                    pass

    def _flush_logs(self):
        lines = []
        for _ in range(100):
            try:
                lines.append(_UI_LOG_QUEUE.get_nowait())
            except queue.Empty:
                break
        if lines:
            self.txt_log.appendPlainText("\n".join(lines))

    def _update_keep_awake(self):
        """监控自动备份活跃或有活跃传输时阻止系统睡眠（不干扰熄屏/锁屏）。"""
        try:
            cfg = self.backup.get_config()
            backup_active = bool(
                self.backup.started
                and self.yk.logged_in()
                and cfg.get("enabled", True)
                and not cfg.get("paused", False)
            )
            want_awake = backup_active or self.board.has_active_tasks()
        except Exception:
            want_awake = False
        if want_awake != _keep_awake_active:
            _set_system_awake(want_awake)

    def _tick_ui(self):
        if self._stop_all:
            return
        if self.guard and self.guard.consume_show_request():
            self._show_window()
        # 无论窗口是否可见，持续采样流量历史并维护云电脑防休眠状态
        tf = self.board.sample_traffic_tick()
        self._update_keep_awake()
        # 离屏/最小化到托盘时零 UI 重绘，避免虚拟化无 GPU 软件渲染空耗 CPU
        if not self.isVisible() or self.isMinimized():
            return
        self._refresh_sidebar_traffic(tf)
        page = self.stack.currentIndex()
        if page == 1:
            self._refresh_backup_ui()
        elif page == 2:
            self._refresh_upload_records_ui(light=True)
        elif page == 3:
            self._refresh_transfers_ui(tf, update_sidebar=False)
        elif page == 5:
            self._flush_logs()


def main():
    key = hashlib.sha1(str(DATA_DIR).encode("utf-8")).hexdigest()[:12]
    guard = InstanceGuard(key)
    if guard.already_running:
        guard.notify_existing()
        return
    app = QApplication(sys.argv)
    app.setApplicationName(APP_NAME)
    app.setStyleSheet(FLUENT_QSS)
    app.setFont(QFont("Microsoft YaHei UI", 9))
    win = MainWindow(guard=guard)
    win.show()
    try:
        sys.exit(app.exec())
    finally:
        _set_system_awake(False)


if __name__ == "__main__":
    main()
