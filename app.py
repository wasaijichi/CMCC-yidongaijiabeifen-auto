# -*- coding: utf-8 -*-
"""移动爱家监控备份助手 —— 现代化 PySide6 (Qt 6) Windows 11 Fluent 桌面主程序。

核心特性：
1. 移动云盘直传文件管理：目录浏览、批量文件/文件夹直传上传（SHA256 秒传 + 100MB/512MB 分片断点续传）、
   Range 断点下载、新建/重命名/移入回收站，全程无需挂载盘。
2. 移动爱家监控视频自动直传备份（针对 3 天精确到秒过期深度优化）：
   - 录完默认 15 分钟即刻抓取（留足 ~71.5 小时缓冲）；
   - 两级解耦流水线：先抢救拉流转封装 MP4 落入本地防崩溃缓存池（pending_uploads/，默认上限 10GB），
     独立直传线程分片上传，仅拿到云盘 fileId 确认落云后才删本地缓存；
   - 软件崩溃/断电重启自动扫描缓存与续传账本，免重下、免重传已完成分片。
3. 可选 WinFsp 本地磁盘挂载：保留为独立页签，按需懒加载。
"""
from __future__ import annotations

import hashlib
import io
import logging
import os
import queue
import sys
import threading
import time
from logging.handlers import RotatingFileHandler
from typing import Callable, Optional

from PySide6.QtCore import QObject, Qt, QTimer, Signal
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
    QVBoxLayout,
    QWidget,
)

import token_store
import web_login
from camera_backup import CameraBackupManager, find_ffmpeg, recommend_cache_and_concurrency
from direct_transfer import (
    DirectTransferEngine,
    MonthlyStats,
    TransferBoard,
)
from providers import PROVIDER_139
from ydkj_core import YdkjAccountPool, YdkjClient
from yun139_client import Yun139Client, parse_web_cookie

try:
    import qrcode
except ImportError:
    qrcode = None

APP_NAME = "移动爱家监控备份助手"
APP_VERSION = "1.0.1"
GITHUB_REPO_URL = "https://github.com/wasaijichi/CMCC-yidongaijiabeifen-auto"
GITHUB_AUTHOR = "Wasaijichi"
AVAILABLE_DRIVES = [chr(c) for c in range(ord("M"), ord("Z") + 1)]
QR_TTL = 60

# ---------- 数据、缓存与日志（默认固定在软件当前目录 data/） ----------
DATA_DIR = token_store.APP_DIR
LOG_DIR = DATA_DIR / "logs"
for _d in (DATA_DIR, LOG_DIR, DATA_DIR / "pending_uploads", DATA_DIR / "archive_tmp"):
    _d.mkdir(parents=True, exist_ok=True)
_UI_LOG_QUEUE: queue.Queue = queue.Queue(maxsize=1000)


class _QueueLogHandler(logging.Handler):
    def emit(self, record):
        try:
            msg = self.format(record)
            if _UI_LOG_QUEUE.full():
                try:
                    _UI_LOG_QUEUE.get_nowait()
                except queue.Empty:
                    pass
            _UI_LOG_QUEUE.put_nowait(msg)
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


# ---------- 现代化 Windows 11 Fluent 全局样式表 ----------
FLUENT_QSS = """
* {
    font-family: "Microsoft YaHei UI", "Segoe UI", sans-serif;
    outline: none;
}
QMainWindow, QDialog {
    background-color: #F3F6FB;
    color: #1E293B;
}
QWidget#Sidebar {
    background-color: #FFFFFF;
    border-right: 1px solid #E5ECF5;
}
QFrame#Card {
    background-color: #FFFFFF;
    border: 1px solid #E5ECF5;
    border-radius: 14px;
}
QFrame#InfoBanner {
    background-color: #EBF4FF;
    border: 1px solid #CFE3FC;
    border-radius: 12px;
}
QFrame#CacheBanner {
    background-color: #F0FDF4;
    border: 1px solid #BBF7D0;
    border-radius: 12px;
}
QFrame#AlertBanner {
    background-color: #FEF2F2;
    border: 1px solid #FECACA;
    border-radius: 10px;
}
QFrame#SpeedCard {
    background-color: #F6F9FE;
    border: 1px solid #E2ECF9;
    border-radius: 12px;
}
QPushButton#NavBtn {
    text-align: left;
    padding: 11px 16px;
    border: none;
    border-radius: 10px;
    font-size: 13px;
    font-weight: 500;
    color: #475569;
    background-color: transparent;
}
QPushButton#NavBtn:hover {
    background-color: #F4F8FD;
    color: #1E293B;
}
QPushButton#NavBtn[active="true"] {
    background-color: #EBF4FF;
    color: #1668DC;
    font-weight: 700;
}
QPushButton {
    background-color: #F1F5FA;
    color: #1E293B;
    border: 1px solid #E2E8F0;
    border-radius: 8px;
    padding: 7px 14px;
    font-size: 12px;
    font-weight: 500;
}
QPushButton:hover {
    background-color: #E5EEF9;
    border-color: #CBD5E1;
}
QPushButton:pressed {
    background-color: #DAE6F5;
}
QPushButton:disabled {
    background-color: #F1F5F9;
    color: #94A3B8;
    border-color: #E2E8F0;
}
QPushButton[variant="primary"] {
    background-color: #1668DC;
    color: #FFFFFF;
    border: none;
    font-weight: 600;
}
QPushButton[variant="primary"]:hover {
    background-color: #1256B8;
}
QPushButton[variant="primary"]:pressed {
    background-color: #0E4799;
}
QPushButton[variant="soft"] {
    background-color: #EBF4FF;
    color: #1668DC;
    border: 1px solid #D4E6FC;
    font-weight: 600;
}
QPushButton[variant="soft"]:hover {
    background-color: #DCEBFF;
}
QPushButton[variant="warn"] {
    background-color: #FFFBEB;
    color: #B45309;
    border: 1px solid #FDE68A;
    font-weight: 600;
}
QPushButton[variant="warn"]:hover {
    background-color: #FEF3C7;
}
QPushButton[variant="success"] {
    background-color: #F0FDF4;
    color: #15803D;
    border: 1px solid #BBF7D0;
    font-weight: 600;
}
QPushButton[variant="success"]:hover {
    background-color: #DCFCE7;
}
QPushButton[variant="danger"] {
    background-color: #FEF2F2;
    color: #DC2626;
    border: 1px solid #FECACA;
    font-weight: 600;
}
QPushButton[variant="danger"]:hover {
    background-color: #FEE2E2;
}
QLineEdit, QComboBox, QSpinBox, QDoubleSpinBox {
    background-color: #FFFFFF;
    color: #1E293B;
    border: 1px solid #D7E1EE;
    border-radius: 8px;
    padding: 6px 10px;
    font-size: 12px;
    min-height: 18px;
}
QLineEdit:focus, QComboBox:focus, QSpinBox:focus, QDoubleSpinBox:focus {
    border: 1.5px solid #1668DC;
}
QComboBox::drop-down {
    border: none;
    width: 24px;
}
QComboBox QAbstractItemView {
    background-color: #FFFFFF;
    border: 1px solid #D7E1EE;
    border-radius: 8px;
    selection-background-color: #EBF4FF;
    selection-color: #1668DC;
    padding: 4px;
}
QTabWidget::pane {
    border: 1px solid #E5ECF5;
    border-radius: 12px;
    background-color: #FFFFFF;
    top: -1px;
}
QTabBar::tab {
    background-color: transparent;
    color: #64748B;
    padding: 9px 18px;
    margin-right: 4px;
    font-size: 12px;
    font-weight: 600;
    border-bottom: 2px solid transparent;
}
QTabBar::tab:hover {
    color: #1E293B;
}
QTabBar::tab:selected {
    color: #1668DC;
    border-bottom: 2.5px solid #1668DC;
}
QTableWidget {
    background-color: #FFFFFF;
    border: none;
    gridline-color: transparent;
    font-size: 12px;
    color: #1E293B;
    selection-background-color: #EBF4FF;
    selection-color: #1668DC;
}
QTableWidget::item {
    padding: 6px 10px;
    border-bottom: 1px solid #F1F5F9;
}
QTableWidget::item:selected {
    background-color: #EBF4FF;
    color: #1668DC;
}
QHeaderView::section {
    background-color: #F8FAFC;
    color: #64748B;
    padding: 9px 10px;
    border: none;
    border-bottom: 1px solid #E5ECF5;
    font-size: 12px;
    font-weight: 600;
}
QProgressBar {
    background-color: #E2E8F0;
    border: none;
    border-radius: 4px;
    height: 8px;
    text-align: center;
    font-size: 10px;
    color: transparent;
}
QProgressBar::chunk {
    background-color: #1668DC;
    border-radius: 4px;
}
QProgressBar[done="true"]::chunk {
    background-color: #16A34A;
}
QProgressBar[paused="true"]::chunk {
    background-color: #D97706;
}
QProgressBar[failed="true"]::chunk {
    background-color: #DC2626;
}
QScrollBar:vertical {
    background: transparent;
    width: 7px;
    margin: 2px;
}
QScrollBar::handle:vertical {
    background: #CBD5E1;
    border-radius: 3px;
    min-height: 28px;
}
QScrollBar::handle:vertical:hover {
    background: #94A3B8;
}
QScrollBar::add-line:vertical, QScrollBar::sub-line:vertical,
QScrollBar::add-page:vertical, QScrollBar::sub-page:vertical {
    background: none;
    height: 0px;
}
QScrollBar:horizontal {
    background: transparent;
    height: 7px;
    margin: 2px;
}
QScrollBar::handle:horizontal {
    background: #CBD5E1;
    border-radius: 3px;
    min-width: 28px;
}
QScrollBar::add-line:horizontal, QScrollBar::sub-line:horizontal {
    width: 0px;
}
QPlainTextEdit#LogBox {
    background-color: #0F172A;
    color: #E2E8F0;
    border: 1px solid #1E293B;
    border-radius: 10px;
    padding: 10px;
    font-family: "Cascadia Code", "Consolas", monospace;
    font-size: 11px;
}
QRadioButton, QCheckBox {
    color: #334155;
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
    img = qr.make_image(fill_color="#0F172A", back_color="white")
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    pm = QPixmap()
    pm.loadFromData(buf.getvalue(), "PNG")
    return pm.scaled(size, size, Qt.KeepAspectRatio, Qt.SmoothTransformation)


def _apply_card_shadow(widget: QWidget):
    eff = QGraphicsDropShadowEffect(widget)
    eff.setBlurRadius(18)
    eff.setOffset(0, 3)
    eff.setColor(QColor(15, 23, 42, 14))
    widget.setGraphicsEffect(eff)


def _make_card(parent=None) -> QFrame:
    card = QFrame(parent)
    card.setObjectName("Card")
    _apply_card_shadow(card)
    return card


class MiniTrafficSparkline(QWidget):
    """左下角 60 秒实时三通道流量波形图（零外部图表依赖）：
    - 蓝线(#1668DC): 移动云盘上行
    - 青线(#0D9488): 移动云盘下行
    - 橙线(#EA580C): 移动爱家拉流下行
    """

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setFixedHeight(44)
        self._history: list[tuple[float, float, float]] = [(0.0, 0.0, 0.0)] * 60

    def set_history(self, hist: list[tuple[float, float, float]]):
        self._history = hist[-60:] if hist else [(0.0, 0.0, 0.0)] * 60
        self.update()

    def paintEvent(self, _event):
        p = QPainter(self)
        p.setRenderHint(QPainter.Antialiasing, True)
        w = self.width()
        h = self.height()
        p.setPen(QPen(QColor("#E2E8F0"), 1))
        p.setBrush(QColor("#F8FAFC"))
        p.drawRoundedRect(0, 0, w - 1, h - 1, 6, 6)

        p.setPen(QPen(QColor("#E2E8F0"), 1, Qt.DashLine))
        p.drawLine(4, h // 2, w - 4, h // 2)

        pts = self._history
        n = len(pts)
        if n < 2:
            return
        peak = max(128 * 1024.0, max((max(a, b, c) for a, b, c in pts), default=0.0) * 1.15)
        pad_x = 4.0
        pad_y = 5.0
        usable_w = max(1.0, w - pad_x * 2)
        usable_h = max(1.0, h - pad_y * 2)

        series = (
            (0, QColor("#1668DC")),  # 云盘上行
            (1, QColor("#0D9488")),  # 云盘下行
            (2, QColor("#EA580C")),  # 爱家拉流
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
            p.setPen(QPen(col, 1.6))
            p.setBrush(Qt.NoBrush)
            p.drawPath(path)

        p.setPen(QColor("#94A3B8"))
        f = p.font()
        f.setPointSize(7)
        p.setFont(f)
        p.drawText(w - 64, 11, fmt_speed(peak))


def _btn(text: str, variant: str = "", slot=None) -> QPushButton:
    b = QPushButton(text)
    if variant:
        b.setProperty("variant", variant)
    b.setCursor(Qt.PointingHandCursor)
    if slot:
        b.clicked.connect(slot)
    return b


def _style_table(tbl: QTableWidget, headers: list[str], stretch_cols: tuple[int, ...] = (0,)):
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
    for i in range(len(headers)):
        hh.setSectionResizeMode(i, QHeaderView.Stretch if i in stretch_cols else QHeaderView.ResizeToContents)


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
        t_qr.setStyleSheet("font-size:14px; font-weight:700; color:#0F172A;")
        t_qr.setAlignment(Qt.AlignCenter)
        l_qr.addWidget(t_qr)
        self.lbl_qr = QLabel("正在生成二维码...")
        self.lbl_qr.setFixedSize(230, 230)
        self.lbl_qr.setAlignment(Qt.AlignCenter)
        self.lbl_qr.setStyleSheet("background:#F8FAFC; border:1px solid #E2E8F0; border-radius:12px;")
        l_qr.addWidget(self.lbl_qr, alignment=Qt.AlignCenter)
        self.lbl_qr_st = QLabel("请扫码并在手机端确认授权")
        self.lbl_qr_st.setStyleSheet("color:#64748B; font-size:12px;")
        self.lbl_qr_st.setAlignment(Qt.AlignCenter)
        l_qr.addWidget(self.lbl_qr_st)
        l_qr.addWidget(_btn("🔄 刷新二维码", "soft", self._refresh_qr), alignment=Qt.AlignCenter)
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
        self.lbl_sms_st.setStyleSheet("color:#64748B; font-size:12px;")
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
        hint.setStyleSheet("color:#64748B; font-size:12px;")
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
        self.lbl_qr_st.setStyleSheet("color:#64748B; font-size:12px;")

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
                        self.lbl_qr_st.setText("✅ 已扫码，请在手机端点击确认"),
                        self.lbl_qr_st.setStyleSheet("color:#15803D; font-weight:600; font-size:12px;"),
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
                        self.lbl_sms_st.setText("✅ 验证码已发送，请查收短信"),
                        self.lbl_sms_st.setStyleSheet("color:#15803D; font-size:12px;"),
                    )
                )
            except Exception as exc:
                self.bridge.call(
                    lambda e=exc: (
                        self.lbl_sms_st.setText(f"发送失败：{e}"),
                        self.lbl_sms_st.setStyleSheet("color:#DC2626; font-size:12px;"),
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
                        self.lbl_sms_st.setStyleSheet("color:#DC2626; font-size:12px;"),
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
        self._stop = True
        self.accept()
        self.on_success(res)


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
        self._qr_token = ""

        lay = QVBoxLayout(self)
        lay.setAlignment(Qt.AlignCenter)
        lay.setSpacing(12)
        lay.setContentsMargins(20, 20, 20, 20)
        title = QLabel("使用「中国移动 / 移动爱家」APP 扫码")
        title.setStyleSheet("font-size:14px; font-weight:700; color:#0F172A;")
        lay.addWidget(title, alignment=Qt.AlignCenter)

        self.lbl_qr = QLabel("正在获取二维码...")
        self.lbl_qr.setFixedSize(230, 230)
        self.lbl_qr.setAlignment(Qt.AlignCenter)
        self.lbl_qr.setStyleSheet("background:#FFFFFF; border:1px solid #E2E8F0; border-radius:12px;")
        lay.addWidget(self.lbl_qr, alignment=Qt.AlignCenter)

        self.lbl_st = QLabel("等待扫码...")
        self.lbl_st.setStyleSheet("color:#64748B; font-size:12px;")
        lay.addWidget(self.lbl_st, alignment=Qt.AlignCenter)
        lay.addWidget(_btn("🔄 刷新二维码", "soft", self._load_qr), alignment=Qt.AlignCenter)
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
                if hasattr(self.yk, "add_or_update_client"):
                    self.yk.add_or_update_client(self._login_cli)
                self.bridge.call(lambda i=info: (self.accept(), self.on_success(i)))
                return
            if st == "expired":
                self.bridge.call(lambda: self.lbl_st.setText("二维码已过期，请点击刷新"))
                return


# ---------- 弹窗 3：监控备份与缓存策略设置 ----------

class BackupSettingsDialog(QDialog):
    """按「1. 存储与缓存 → 2. 备份模式与并发 → 3. 定时上传」顺序分组的极简设置弹窗（固定紧凑尺寸，拖动绝不跳变）。"""

    def __init__(self, parent, backup_mgr: CameraBackupManager, on_saved):
        super().__init__(parent)
        self.mgr = backup_mgr
        self.on_saved = on_saved
        self.setWindowTitle("监控备份与缓存设置")
        self.setWindowFlags(self.windowFlags() | Qt.MSWindowsFixedSizeDialogHint)
        self.setFixedSize(580, 470)
        cfg = backup_mgr.get_config()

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
        self.sp_free = self._spin(cfg.get("min_free_gb", 5), 1, 1024, " GB（磁盘低于此值停拉流）")
        self.sp_keep = self._spin(cfg.get("cloud_keep_days", 30), 0, 365, " 天（0 = 永不自动删除）")

        row_tmp = QHBoxLayout()
        self.ed_tmp = QLineEdit(str(cfg.get("tmp_dir") or ""))
        self.ed_tmp.setPlaceholderText("留空=软件当前目录\\data\\archive_tmp，也可自选其他目录")
        row_tmp.addWidget(self.ed_tmp, 1)
        row_tmp.addWidget(_btn("浏览...", "", self._pick_tmp_dir))

        fs.addRow("云盘保存根目录：", self.ed_root)
        fs.addRow("摄像头云存期：", self.sp_retain)
        fs.addRow("防崩溃缓存上限：", self.sp_cache)
        fs.addRow("磁盘最小保留：", self.sp_free)
        fs.addRow("云端录像保留：", self.sp_keep)
        fs.addRow("拉流临时目录：", row_tmp)
        ls.addLayout(fs)

        tip_s = QLabel("说明：切片前后已内置固定 2 秒重叠防丢秒；拉流临时上限会自动联动并发路数与磁盘底线，无需手动折腾。")
        tip_s.setWordWrap(True)
        tip_s.setStyleSheet("color:#64748B; font-size:11px; padding-top:4px;")
        ls.addWidget(tip_s)
        ls.addStretch()
        tabs.addTab(w_store, "1. 存储与缓存")

        # ---- Tab 2：2. 备份模式与并发（连续归档 vs 整日冷备份 互斥清晰） ----
        w_mode = QWidget()
        lm = QVBoxLayout(w_mode)
        lm.setContentsMargins(14, 12, 14, 10)
        lm.setSpacing(10)

        mode_row = QHBoxLayout()
        lbl_m = QLabel("备份模式：")
        lbl_m.setStyleSheet("font-weight:700; color:#0F172A;")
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

        # 通用拉流切片并发一行
        comm_row = QHBoxLayout()
        self.sp_slice = self._spin(cfg.get("slice_min", 30), 5, 1440, " 分钟/片")
        self.sp_workers = self._spin(cfg.get("workers", 2), 1, 4, " 路并发")
        comm_row.addWidget(QLabel("切片时长："))
        comm_row.addWidget(self.sp_slice, 1)
        comm_row.addWidget(QLabel("拉流并发："))
        comm_row.addWidget(self.sp_workers, 1)
        lm.addLayout(comm_row)

        # 分组 A：连续归档专属
        self.grp_cont = QGroupBox("连续归档专属参数（选「连续归档」时生效）")
        fc = QFormLayout(self.grp_cont)
        fc.setContentsMargins(12, 12, 12, 10)
        fc.setSpacing(8)
        self.sp_safe = self._spin(cfg.get("safe_minutes", 5), 2, 1440, " 分钟（录完即抓，推荐 5）")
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
        self.chk_up_sched.setStyleSheet("font-weight:700; color:#0F172A;")
        lu.addWidget(self.chk_up_sched)

        lbl_u_desc = QLabel(
            "• 关闭：录像落本地缓存后随时后台直传上云；\n"
            "• 开启：非上传时段仅抢救拉流存本地，到点后再自动批量上传（支持跨午夜，如 23 点 至 7 点）；\n"
            "• 缓存占用达紧急阈值时会自动临时放行上传泄压，防止硬盘写满。"
        )
        lbl_u_desc.setWordWrap(True)
        lbl_u_desc.setStyleSheet("background:#F8FAFC; border:1px solid #E2E8F0; border-radius:8px; padding:10px 12px; color:#475569; font-size:12px;")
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
            "scan_min": self.sp_scan.value(),
            "cache_max_gb": self.sp_cache.value(),
            "tmp_max_gb": max(4, min(12, workers_n * 2 + 1)),
            "min_free_gb": self.sp_free.value(),
            "cloud_keep_days": self.sp_keep.value(),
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
        self._closed = False
        self.setWindowTitle("一键智能推荐设置 & 全摄像头单日容量预测")
        self.setWindowFlags(self.windowFlags() | Qt.MSWindowsFixedSizeDialogHint)
        self.setFixedSize(720, 580)

        cfg = backup_mgr.get_config()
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

        # 自动从移动爱家读取结果横幅（只读，彻底告别手填摄像头数和码率）
        probe_box = QFrame()
        probe_box.setStyleSheet(
            "QFrame { background:#EFF6FF; border:1px solid #BFDBFE; border-radius:10px; }"
        )
        pbl = QHBoxLayout(probe_box)
        pbl.setContentsMargins(12, 9, 12, 9)
        self.lbl_cam_probe = QLabel("")
        self.lbl_cam_probe.setWordWrap(True)
        self.lbl_cam_probe.setStyleSheet("border:none; background:transparent; color:#1E40AF; font-size:12px; font-weight:700;")
        pbl.addWidget(self.lbl_cam_probe, 1)
        self.btn_auto_read = _btn("🔄 重新读取爱家", "soft", self._auto_probe_cameras)
        pbl.addWidget(self.btn_auto_read)
        lr.addWidget(probe_box)
        self._refresh_probe_banner()

        form = QFormLayout()
        form.setSpacing(9)

        row_u = QHBoxLayout()
        self.cmb_unit = QComboBox()
        self.cmb_unit.addItems(["宽带兆数 (Mbps，如 100M / 30M)", "实际速度 (MB/s，如 12.5 / 3.5)"])
        self.cmb_unit.currentIndexChanged.connect(self._on_unit_changed)
        row_u.addWidget(self.cmb_unit, 1)
        self.btn_run_spd = _btn("⚡ 立即实测网速", "soft", self._run_speedtest_inline)
        row_u.addWidget(self.btn_run_spd)
        row_u.addWidget(_btn("带入最近测速", "", self._fill_from_speedtest))
        form.addRow("带宽输入单位：", row_u)

        row_bw = QHBoxLayout()
        self.sp_down = QDoubleSpinBox()
        self.sp_down.setRange(1.0, 10000.0)
        self.sp_down.setDecimals(1)
        self.sp_down.setValue(100.0)
        self.sp_down.setSuffix(" Mbps")
        self.sp_down.valueChanged.connect(self._recalc)
        self.sp_up = QDoubleSpinBox()
        self.sp_up.setRange(0.5, 5000.0)
        self.sp_up.setDecimals(1)
        self.sp_up.setValue(30.0)
        self.sp_up.setSuffix(" Mbps")
        self.sp_up.valueChanged.connect(self._recalc)
        row_bw.addWidget(QLabel("下行："))
        row_bw.addWidget(self.sp_down, 1)
        row_bw.addWidget(QLabel("上行："))
        row_bw.addWidget(self.sp_up, 1)
        form.addRow("宽带上下行：", row_bw)

        row_safe = QHBoxLayout()
        self.sp_retain = QSpinBox()
        self.sp_retain.setRange(1, 30)
        self.sp_retain.setValue(int(cfg.get("retain_days", 3) or 3))
        self.sp_retain.setSuffix(" 天云存")
        self.sp_retain.valueChanged.connect(self._recalc)

        self.sp_crash_h = QSpinBox()
        self.sp_crash_h.setRange(1, 48)
        self.sp_crash_h.setValue(24)
        self.sp_crash_h.setSuffix(" 小时（崩溃后最晚发现）")
        self.sp_crash_h.valueChanged.connect(self._recalc)

        row_safe.addWidget(self.sp_retain)
        row_safe.addWidget(QLabel("崩溃容忍："))
        row_safe.addWidget(self.sp_crash_h, 1)
        form.addRow("有效期与容忍：", row_safe)

        row_sched = QHBoxLayout()
        self.chk_sched = QCheckBox("开启定时上传窗口")
        self.chk_sched.setChecked(bool(cfg.get("upload_schedule_enabled", False)))
        self.chk_sched.toggled.connect(self._recalc)
        self.sp_st = QSpinBox()
        self.sp_st.setRange(0, 23)
        self.sp_st.setValue(int(cfg.get("upload_start_hour", 0) or 0))
        self.sp_st.setSuffix(" 点")
        self.sp_st.valueChanged.connect(self._recalc)
        self.sp_ed = QSpinBox()
        self.sp_ed.setRange(0, 23)
        self.sp_ed.setValue(int(cfg.get("upload_end_hour", 8) or 8))
        self.sp_ed.setSuffix(" 点")
        self.sp_ed.valueChanged.connect(self._recalc)
        row_sched.addWidget(self.chk_sched)
        row_sched.addWidget(self.sp_st)
        row_sched.addWidget(QLabel("至"))
        row_sched.addWidget(self.sp_ed)
        row_sched.addStretch()
        form.addRow("后台上传方式：", row_sched)

        lr.addLayout(form)

        # 推荐结论卡片
        self.res_card = _make_card()
        rlay = QVBoxLayout(self.res_card)
        rlay.setContentsMargins(14, 10, 14, 10)
        rlay.setSpacing(6)
        self.lbl_verdict = QLabel("")
        self.lbl_verdict.setWordWrap(True)
        self.lbl_verdict.setStyleSheet("font-size:12px; font-weight:700;")
        rlay.addWidget(self.lbl_verdict)
        self.lbl_detail = QLabel("")
        self.lbl_detail.setWordWrap(True)
        self.lbl_detail.setStyleSheet("font-size:12px; color:#334155;")
        rlay.addWidget(self.lbl_detail)
        self.lbl_disk_warn = QLabel("")
        self.lbl_disk_warn.setWordWrap(True)
        self.lbl_disk_warn.setStyleSheet("font-size:11px; color:#B45309; font-weight:600;")
        rlay.addWidget(self.lbl_disk_warn)
        lr.addWidget(self.res_card, 1)

        tabs.addTab(w_rec, "✨ 一键智能推荐设置")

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
        self.btn_run_est = _btn("🔍 实测预测全摄像头单日空间", "primary", self._run_day_estimate)
        eb.addWidget(self.btn_run_est)
        eb.addStretch()
        eb.addWidget(_btn("➡ 同步到一键推荐", "soft", lambda: (self._apply_est_to_form(), tabs.setCurrentIndex(0))))
        le.addLayout(eb)

        self.tbl_est = QTableWidget()
        _style_table(
            self.tbl_est,
            ["摄像头名称", "录像段数", "总时长", "实测/估码率", "全天预计占用", "尚未备份", "备注"],
            stretch_cols=(0, 6),
        )
        le.addWidget(self.tbl_est, 1)

        self.lbl_est_total = QLabel("点击上方「实测预测」查询每一台摄像头一天的真实录像时长与占用空间（GB）")
        self.lbl_est_total.setWordWrap(True)
        self.lbl_est_total.setStyleSheet("font-size:12px; font-weight:700; color:#1668DC;")
        le.addWidget(self.lbl_est_total)
        tabs.addTab(w_est, "📊 单日全摄像头容量预测")
        self.tabs = tabs

        btns = QHBoxLayout()
        btns.addStretch()
        btns.addWidget(_btn("关闭", "", self.reject))
        btns.addWidget(_btn("✅ 一键应用全部推荐设置", "primary", self._apply))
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
            self.lbl_cam_probe.setText("📡 正在从移动爱家自动读取云存摄像头数量并实测真实码率，请稍候...")
            return
        if err:
            self.lbl_cam_probe.setText(f"⚠ 自动读取失败（{err[:60]}），暂按 {self._detected_cams} 台 · {self._detected_gbh:.2f} GB/h 估算")
            return
        if not self.mgr.yk.logged_in():
            self.lbl_cam_probe.setText("⚠ 尚未登录移动爱家账号，暂按 1 台示例估算；登录后打开本窗口将自动读取真实台数与码率")
            return
        self.lbl_cam_probe.setText(
            f"📡 已自动从移动爱家读取：{self._detected_cams} 台云存摄像头 · 平均码率 {self._detected_gbh:.2f} GB/小时/台"
            f"（约 {self._detected_kbps:.0f} KB/s · 依据：{self._detected_src}）"
        )

    def _auto_probe_cameras(self):
        if not self.mgr.yk.logged_in():
            self._refresh_probe_banner()
            QMessageBox.information(self, "提示", "请先在主界面第 ① 步登录移动爱家账号，再自动读取摄像头数量与码率")
            return
        self.btn_auto_read.setEnabled(False)
        self.btn_auto_read.setText("读取中...")
        self._refresh_probe_banner(probing=True)

        def _work():
            try:
                res = self.mgr.probe_cameras_and_bitrate(sample_live=True)
            except Exception as exc:
                res = {"ok": False, "msg": str(exc)}

            def _done():
                if self._closed:
                    return
                self.btn_auto_read.setEnabled(True)
                self.btn_auto_read.setText("🔄 重新读取爱家")
                if not res.get("ok"):
                    self._refresh_probe_banner(err=str(res.get("msg") or "未知错误"))
                    return
                self._detected_cams = max(1, int(res.get("cloud_cameras") or res.get("total_cameras") or 1))
                self._detected_gbh = float(res.get("gb_per_hour") or 0.45)
                self._detected_kbps = float(res.get("kbps") or 134.0)
                self._detected_src = str(res.get("bitrate_source") or "自动实测")
                self._refresh_probe_banner()
                self._recalc()

            self.bridge.call(_done)

        threading.Thread(target=_work, daemon=True).start()

    def _run_speedtest_inline(self):
        self.btn_run_spd.setEnabled(False)
        self.btn_run_spd.setText("测速中...")

        def _work():
            try:
                res = self.mgr.speedtest(do_upload=True)
            except Exception as exc:
                res = {"ok": False, "err": str(exc)}

            def _done():
                self.btn_run_spd.setEnabled(True)
                self.btn_run_spd.setText("⚡ 立即实测网速")
                sp = res.get("speed") or self.mgr.speed or {}
                d = sp.get("down")
                u = sp.get("up")
                if d or u:
                    self.cmb_unit.setCurrentIndex(1)
                    if d:
                        self.sp_down.setValue(float(d))
                    if u:
                        self.sp_up.setValue(float(u))
                    self._recalc()
                else:
                    QMessageBox.warning(self, "测速未完成", str(res.get("err") or "未能测出有效速率，请手动输入宽带兆数"))

            self.bridge.call(_done)

        threading.Thread(target=_work, daemon=True).start()

    def _fill_from_speedtest(self):
        sp = self.mgr.speed or {}
        d = sp.get("down")
        u = sp.get("up")
        if not d and not u:
            QMessageBox.information(self, "提示", "尚未测速，请直接点击左侧「⚡ 立即实测网速」，或手动输入宽带兆数。")
            return
        self.cmb_unit.setCurrentIndex(1)  # MB/s
        if d:
            self.sp_down.setValue(float(d))
        if u:
            self.sp_up.setValue(float(u))

    def _auto_read_cameras(self):
        if not self.mgr.yk.logged_in():
            QMessageBox.warning(self, "提示", "请先登录移动爱家摄像头账号后再自动读取")
            return
        self.btn_auto_read.setEnabled(False)
        self.btn_auto_read.setText("读取中...")
        self._run_day_estimate(auto_fill=True)

    def _run_day_estimate(self, auto_fill: bool = False):
        ds = self.ed_est_date.text().strip() or time.strftime("%Y-%m-%d", time.localtime(time.time() - 86400))
        self.btn_run_est.setEnabled(False)
        self.lbl_est_total.setText(f"正在查询 {ds} 全部摄像头回放时段，请稍候...")

        def _work():
            try:
                res = self.mgr.estimate_day(ds)
            except Exception as exc:
                res = {"ok": False, "msg": str(exc)}

            def _done():
                self.btn_run_est.setEnabled(True)
                self.btn_auto_read.setEnabled(True)
                self.btn_auto_read.setText("🔄 重新读取爱家")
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
                        vals = [
                            r["name"],
                            str(r["segments"]),
                            f"{hrs:.1f} 小时",
                            f"{r['gb_per_hour']:.2f} GB/h",
                            f"{r['gb']:.2f} GB",
                            f"{r['missing_gb']:.2f} GB ({r['missing_slices']}片)",
                            "已全部备份" if r["missing_slices"] == 0 else "待备份",
                        ]
                    for c, v in enumerate(vals):
                        self.tbl_est.setItem(i, c, QTableWidgetItem(v))
                tot = res["total"]
                self.lbl_est_total.setText(
                    f"📊 {res['date']} 合计：{tot['devices']} 台云存摄像头 · 总时长 {tot['duration'] / 3600.0:.1f} 小时 · "
                    f"单日总容量约 {tot['gb']:.2f} GB（尚未备份 {tot['missing_gb']:.2f} GB）· 依据：{res['bitrate_source']}"
                )
                if auto_fill:
                    self._apply_est_to_form()

            self.bridge.call(_done)

        threading.Thread(target=_work, daemon=True).start()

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
        self.sp_down.blockSignals(True)
        self.sp_up.blockSignals(True)
        if idx == 0:
            self.sp_down.setValue(round(self.sp_down.value() * 8.0, 1))
            self.sp_up.setValue(round(self.sp_up.value() * 8.0, 1))
            self.sp_down.setSuffix(" Mbps")
            self.sp_up.setSuffix(" Mbps")
        else:
            self.sp_down.setValue(round(max(0.5, self.sp_down.value() / 8.0), 1))
            self.sp_up.setValue(round(max(0.2, self.sp_up.value() / 8.0), 1))
            self.sp_down.setSuffix(" MB/s")
            self.sp_up.setSuffix(" MB/s")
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

        color = {"ok": "#15803D", "warn": "#B45309", "danger": "#DC2626"}.get(rec["level"], "#1E293B")
        self.lbl_verdict.setStyleSheet(f"font-size:12px; font-weight:700; color:{color};")
        self.lbl_verdict.setText(rec["summary"])

        rs = rec["reasons"]
        self.lbl_detail.setText(
            f"• 预计容量：单日全摄像头约 {rec['produce_gb_day']} GB · {self.sp_retain.value()}天云存共约 {rec['retain_total_gb']} GB · 日可上传 {rec['daily_upload_cap_gb']} GB\n"
            f"• 崩溃抢救：若崩溃 {self.sp_crash_h.value()}h 后重启，需补追 {rec['catchup_gb']} GB（约 {rec['catchup_dl_hours']}h 抢救落本地盘，距过期余 {rec['survival_left_h']}h）\n"
            f"• 推荐并发与切片：{rec['workers']} 路拉流 · 每片 30 分钟 · 录完 5 分钟抓 · 前后重叠 2 秒防丢秒\n"
            f"• 推荐拉流临时缓存：{rec['tmp_max_gb']} GB （{rs['tmp_max_gb']}）\n"
            f"• 推荐崩溃保护缓存池：{rec['cache_max_gb']} GB （{rs['cache_max_gb']}）\n"
            f"• 推荐磁盘最小剩余保护：{rec['min_free_gb']} GB （{rs['min_free_gb']}）"
        )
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
                    "slice_min": r["slice_min"],
                    "safe_minutes": r["safe_minutes"],
                    "overlap_sec": 2,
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
            f"• 拉流并发：{r['workers']} 路（30分钟切片 / 5分钟安全期 / 2秒重叠）\n"
            f"• 拉流临时缓存：{r['tmp_max_gb']} GB\n"
            f"• 崩溃保护待传缓存池：{r['cache_max_gb']} GB\n"
            f"• 磁盘最小保护：{r['min_free_gb']} GB\n"
            f"• 后台上传：{'定时 %02d:00–%02d:00' % (self.sp_st.value(), self.sp_ed.value()) if self.chk_sched.isChecked() else '全天随时后台直传'}",
        )


# 兼容别名
BandwidthCalculatorDialog = SmartRecommendDialog


# ---------- 主窗口 ----------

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
        self.backup = CameraBackupManager(
            data_dir=self.data_dir,
            yk=self.yk,
            transfer_engine=self.transfer,
            ffmpeg_getter=find_ffmpeg,
            log_cb=lambda m: log.info("%s", m),
        )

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
                log.warning("初始化移动云盘账号 %s 失败: %s", phone, exc)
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
        """每 15 分钟自动巡检续期：爱家 VSS <18h、sdToken <48h、移动云盘 <7天。"""
        time.sleep(10)
        while not self._stop_all:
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
                        log.info("[auth] 移动云盘账号 %s Token 已自动续期并替换落盘", acc)
                except Exception as exc:
                    log.warning("[auth] 移动云盘账号 %s 续期失败: %s", acc, exc)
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

        # 左侧 Fluent 导航栏
        sidebar = QWidget()
        sidebar.setObjectName("Sidebar")
        sidebar.setFixedWidth(248)
        slay = QVBoxLayout(sidebar)
        slay.setContentsMargins(12, 18, 12, 12)
        slay.setSpacing(6)

        brand_title = QLabel("📹 移动爱家")
        brand_title.setStyleSheet("font-size:18px; font-weight:800; color:#1668DC; padding-left:6px;")
        brand_sub = QLabel(f"监控备份助手 · v{APP_VERSION}")
        brand_sub.setStyleSheet("font-size:11px; color:#64748B; padding-left:6px; margin-bottom:10px;")
        slay.addWidget(brand_title)
        slay.addWidget(brand_sub)

        self._nav_btns: list[QPushButton] = []
        nav_defs = [
            "☁️   云盘文件直传",
            "📹   监控自动备份",
            "🔄   传输任务队列",
            "💿   挂载盘 (可选)",
            "👤   账号与系统日志",
        ]
        for idx, text in enumerate(nav_defs):
            b = QPushButton(text)
            b.setObjectName("NavBtn")
            b.setCursor(Qt.PointingHandCursor)
            b.clicked.connect(lambda _checked=False, i=idx: self._switch_page(i))
            slay.addWidget(b)
            self._nav_btns.append(b)

        slay.addStretch()

        # 左下角：分通道实时流量实况 + 60秒波形图 + 缓存防爆水位卡片
        scard = QFrame()
        scard.setObjectName("SpeedCard")
        s_in = QVBoxLayout(scard)
        s_in.setContentsMargins(10, 9, 10, 9)
        s_in.setSpacing(4)

        lbl_tf_hdr = QLabel("📊 实时流量实况")
        lbl_tf_hdr.setStyleSheet("font-size:11px; font-weight:700; color:#0F172A;")
        s_in.addWidget(lbl_tf_hdr)

        self.sparkline = MiniTrafficSparkline()
        s_in.addWidget(self.sparkline)

        self.lbl_side_cloud_spd = QLabel("☁ 云盘  ↑ 0 B/s  ↓ 0 B/s")
        self.lbl_side_cloud_spd.setStyleSheet("font-size:11px; font-weight:700; color:#1668DC;")
        self.lbl_side_cloud_day = QLabel("今日云盘：↑ 0 B · ↓ 0 B")
        self.lbl_side_cloud_day.setStyleSheet("font-size:10px; color:#64748B;")

        self.lbl_side_ydkj_spd = QLabel("📹 爱家  ↓ 0 B/s")
        self.lbl_side_ydkj_spd.setStyleSheet("font-size:11px; font-weight:700; color:#EA580C;")
        self.lbl_side_ydkj_day = QLabel("今日爱家拉流：0 B")
        self.lbl_side_ydkj_day.setStyleSheet("font-size:10px; color:#64748B;")

        self.lbl_side_cache = QLabel("💾 缓存：0 个 · 0 B / 10 GB")
        self.lbl_side_cache.setWordWrap(True)
        self.lbl_side_cache.setStyleSheet("font-size:10px; font-weight:600; color:#15803D; margin-top:2px;")

        self.pb_side_cache = QProgressBar()
        self.pb_side_cache.setRange(0, 100)
        self.pb_side_cache.setValue(0)
        self.pb_side_cache.setTextVisible(False)
        self.pb_side_cache.setFixedHeight(5)

        s_in.addWidget(self.lbl_side_cloud_spd)
        s_in.addWidget(self.lbl_side_cloud_day)
        s_in.addWidget(self.lbl_side_ydkj_spd)
        s_in.addWidget(self.lbl_side_ydkj_day)
        s_in.addWidget(self.lbl_side_cache)
        s_in.addWidget(self.pb_side_cache)
        slay.addWidget(scard)

        # 左下角来源与署名（点击署名跳转公开 GitHub 仓库）
        self.lbl_github_credit = QLabel(
            f'来源 GitHub · <a href="{GITHUB_REPO_URL}" '
            f'style="color:#1668DC; text-decoration:none; font-weight:700;">{GITHUB_AUTHOR}</a>'
            f' · v{APP_VERSION}'
        )
        self.lbl_github_credit.setOpenExternalLinks(True)
        self.lbl_github_credit.setTextInteractionFlags(Qt.TextBrowserInteraction)
        self.lbl_github_credit.setCursor(Qt.PointingHandCursor)
        self.lbl_github_credit.setAlignment(Qt.AlignCenter)
        self.lbl_github_credit.setStyleSheet("font-size:11px; color:#64748B; padding-top:4px;")
        self.lbl_github_credit.setToolTip(f"点击打开 GitHub 公开仓库：{GITHUB_REPO_URL}")
        slay.addWidget(self.lbl_github_credit)
        root.addWidget(sidebar)

        # 右侧页面堆栈
        self.stack = QStackedWidget()
        root.addWidget(self.stack, 1)

        self.stack.addWidget(self._build_page_files())
        self.stack.addWidget(self._build_page_backup())
        self.stack.addWidget(self._build_page_transfers())
        self.stack.addWidget(self._build_page_mount())
        self.stack.addWidget(self._build_page_accounts())

    def _switch_page(self, idx: int):
        self.stack.setCurrentIndex(idx)
        for i, b in enumerate(self._nav_btns):
            b.setProperty("active", "true" if i == idx else "false")
            b.style().unpolish(b)
            b.style().polish(b)
        if idx == 0:
            self._sync_account_combos()
        elif idx == 1:
            self._sync_account_combos()
            self._refresh_backup_ui()
        elif idx == 3:
            self._refresh_mount_cards()
        elif idx == 4:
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
        self.lbl_quota.setStyleSheet("color:#64748B; font-size:12px; margin-left:10px;")
        tlay.addWidget(self.lbl_quota)
        tlay.addStretch()
        self.ed_search = QLineEdit()
        self.ed_search.setPlaceholderText("🔍 筛选当前目录文件...")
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
        bar.addWidget(_btn("📤 上传文件", "primary", self._action_upload_files))
        bar.addWidget(_btn("📁 上传文件夹", "soft", self._action_upload_folder))
        bar.addWidget(_btn("📥 直传下载", "primary", self._action_download_selected))
        bar.addWidget(_btn("➕ 新建文件夹", "", self._action_mkdir))
        bar.addWidget(_btn("✏ 重命名", "", self._action_rename))
        bar.addWidget(_btn("🗑 移入回收站", "danger", self._action_trash))
        bar.addStretch()
        clay.addLayout(bar)

        nav = QHBoxLayout()
        nav.addWidget(_btn("⬆ 上一级", "soft", self._browser_go_up))
        nav.addWidget(_btn("🔄 刷新", "", lambda: self._refresh_browser(force=True)))
        self.lbl_path = QLabel("路径：/")
        self.lbl_path.setStyleSheet("font-weight:700; color:#0F172A; font-size:13px; margin-left:8px;")
        nav.addWidget(self.lbl_path, 1)
        clay.addLayout(nav)

        self.tbl_files = QTableWidget()
        _style_table(self.tbl_files, ["名称", "类型", "大小", "修改时间"], stretch_cols=(0,))
        self.tbl_files.setSelectionMode(QTableWidget.ExtendedSelection)
        self.tbl_files.cellDoubleClicked.connect(self._on_file_double_click)
        clay.addWidget(self.tbl_files, 1)

        self.lbl_files_foot = QLabel("共 0 项 · 全程通过移动云盘直传通道，无需挂载盘")
        self.lbl_files_foot.setStyleSheet("color:#64748B; font-size:11px;")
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
            self.lbl_quota.setText("请先在「账号与系统日志」登录中国移动云盘")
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
            it0 = QTableWidgetItem(f"📁  {nm}" if is_dir else f"📄  {nm}")
            it0.setData(Qt.UserRole, orig_idx)
            tp = "文件夹" if is_dir else (os.path.splitext(nm)[1].lstrip(".").upper() or "文件")
            sz = "-" if is_dir else fmt_bytes(int(it.get("size") or 0))
            upd = fmt_ts_str(it.get("updatedAt") or it.get("updateTime") or it.get("createdAt"))
            self.tbl_files.setItem(r, 0, it0)
            self.tbl_files.setItem(r, 1, QTableWidgetItem(tp))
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
        self._switch_page(2)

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
        self._switch_page(2)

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
            self.bridge.call(lambda: self._switch_page(2))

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
        l1.setSpacing(6)
        h1 = QLabel("① 移动爱家账号（支持多账号）")
        h1.setStyleSheet("font-size:13px; font-weight:700; color:#1668DC;")
        l1.addWidget(h1)
        self.lbl_yk_state = QLabel("未登录")
        self.lbl_yk_state.setWordWrap(True)
        self.lbl_yk_state.setStyleSheet("font-size:12px; color:#475569;")
        l1.addWidget(self.lbl_yk_state)
        r1 = QHBoxLayout()
        r1.addWidget(_btn("扫码添加", "primary", self._open_ydkj_qr))
        r1.addWidget(_btn("网页导入", "soft", self._open_ydkj_web_import))
        l1.addLayout(r1)
        row_cards.addWidget(c1, 1)

        # 卡 2：第 2 步 · 目标移动云盘
        c2 = _make_card()
        l2 = QVBoxLayout(c2)
        l2.setContentsMargins(14, 12, 14, 12)
        l2.setSpacing(6)
        h2 = QLabel("② 移动云盘直传目标（免挂载）")
        h2.setStyleSheet("font-size:13px; font-weight:700; color:#1668DC;")
        l2.addWidget(h2)
        self.cmb_bk_acc = QComboBox()
        self.cmb_bk_acc.currentTextChanged.connect(self._on_bk_account_changed)
        l2.addWidget(self.cmb_bk_acc)
        self.lbl_bk_channel = QLabel("检测中...")
        self.lbl_bk_channel.setStyleSheet("font-size:12px; color:#15803D; font-weight:600;")
        l2.addWidget(self.lbl_bk_channel)
        row_cards.addWidget(c2, 1)

        # 卡 3：第 3 步 · 初始化推荐与参数设置（放最顶部最醒目！）
        c3 = _make_card()
        l3 = QVBoxLayout(c3)
        l3.setContentsMargins(14, 12, 14, 12)
        l3.setSpacing(6)
        h3 = QLabel("③ 初始化推荐与缓存设置")
        h3.setStyleSheet("font-size:13px; font-weight:700; color:#1668DC;")
        l3.addWidget(h3)
        lbl_rec_hint = QLabel("首次使用先点「一键智能推荐」自动算最优缓存")
        lbl_rec_hint.setStyleSheet("font-size:11px; color:#64748B;")
        l3.addWidget(lbl_rec_hint)
        r3_init = QHBoxLayout()
        r3_init.addWidget(_btn("✨ 一键智能推荐", "primary", self._bk_open_bw_calc))
        r3_init.addWidget(_btn("⚙ 详细设置", "soft", self._bk_open_settings))
        l3.addLayout(r3_init)
        row_cards.addWidget(c3, 1)
        lay.addLayout(row_cards)

        # 第 2 步：选择备份方式并启动（清晰的逻辑步骤：选模式 -> 看说明 -> 点开始！）
        ctrl_card = _make_card()
        cl = QVBoxLayout(ctrl_card)
        cl.setContentsMargins(16, 12, 16, 12)
        cl.setSpacing(8)

        ctrl_top = QHBoxLayout()
        ctrl_top.setSpacing(10)
        lbl_mode_t = QLabel("④ 选择备份方式并启动：")
        lbl_mode_t.setStyleSheet("font-size:13px; font-weight:700; color:#1668DC;")
        ctrl_top.addWidget(lbl_mode_t)
        self.rb_cont = QRadioButton("连续归档（一秒不漏 · 推荐）")
        self.rb_cold = QRadioButton("整日冷备份（每天定时拉前一天）")
        if (self.backup.get_config().get("mode") or "continuous") == "cold":
            self.rb_cold.setChecked(True)
        else:
            self.rb_cont.setChecked(True)
        self.rb_cont.toggled.connect(self._on_bk_mode_changed)
        ctrl_top.addWidget(self.rb_cont)
        ctrl_top.addWidget(self.rb_cold)
        ctrl_top.addStretch()
        self.lbl_bk_summary = QLabel("今日 0 成功 / 0 失败")
        self.lbl_bk_summary.setStyleSheet("font-size:12px; color:#475569; font-weight:600;")
        ctrl_top.addWidget(self.lbl_bk_summary)
        cl.addLayout(ctrl_top)

        self.lbl_mode_desc = QLabel("")
        self.lbl_mode_desc.setWordWrap(True)
        self.lbl_mode_desc.setStyleSheet("font-size:11px; color:#64748B;")
        cl.addWidget(self.lbl_mode_desc)

        ctrl_btns = QHBoxLayout()
        ctrl_btns.setSpacing(10)
        self.btn_bk_pause = _btn("▶ 开始自动备份", "primary", self._start_or_pause_backup)
        ctrl_btns.addWidget(self.btn_bk_pause)
        self.btn_cont_scan = _btn("🔍 立即扫描补漏", "soft", self._bk_scan_now)
        ctrl_btns.addWidget(self.btn_cont_scan)
        self.btn_mode_action = _btn("🚀 抢救最早 1-2 天", "warn", self._bk_mode_secondary_action)
        ctrl_btns.addWidget(self.btn_mode_action)

        # 维护菜单：仅保留与主按钮零重叠的通用事后维护项（不混入模式专属操作）
        btn_tools = QPushButton("🧰 维护 ▾")
        btn_tools.setCursor(Qt.PointingHandCursor)
        tools_menu = QMenu(btn_tools)
        tools_menu.addAction("🔄 重传失败片段", self._bk_requeue_missing)
        tools_menu.addAction("✅ 复查云端文件完整性", self._bk_verify_cloud)
        tools_menu.addSeparator()
        tools_menu.addAction("▶ 立即续传本地缓存", self._manual_recover_cache)
        tools_menu.addAction("📂 打开本地缓存目录", lambda: os.startfile(self.transfer.staging_dir))
        tools_menu.addSeparator()
        tools_menu.addAction("🧹 清理云端过期录像", self._bk_cleanup_cloud)
        btn_tools.setMenu(tools_menu)
        ctrl_btns.addWidget(btn_tools)
        ctrl_btns.addStretch()
        self.btn_force_up = _btn("⚡ 立即放行上传", "warn", self._toggle_force_upload)
        self.btn_force_up.setVisible(False)
        ctrl_btns.addWidget(self.btn_force_up)
        cl.addLayout(ctrl_btns)
        lay.addWidget(ctrl_card)

        # 防崩溃本地缓存精简状态条
        cban = QFrame()
        cban.setObjectName("CacheBanner")
        cbl = QHBoxLayout(cban)
        cbl.setContentsMargins(14, 7, 14, 7)
        self.lbl_bk_cache = QLabel("🛡 本地防崩溃待传缓存：0 个文件 · 0 B / 上限 10 GB（崩溃/断电重启自动续传）")
        self.lbl_bk_cache.setStyleSheet("color:#166534; font-size:12px; font-weight:600;")
        cbl.addWidget(self.lbl_bk_cache, 1)
        lay.addWidget(cban)

        # 异常告警横幅（默认隐藏）
        self.frm_alert = QFrame()
        self.frm_alert.setObjectName("AlertBanner")
        al = QHBoxLayout(self.frm_alert)
        al.setContentsMargins(14, 8, 14, 8)
        self.lbl_bk_alert = QLabel("")
        self.lbl_bk_alert.setStyleSheet("color:#B91C1C; font-size:12px; font-weight:600;")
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
        self.lbl_bk_qinfo.setStyleSheet("color:#475569; font-size:12px;")
        qtop.addWidget(self.lbl_bk_qinfo)
        qtop.addStretch()
        qtop.addWidget(_btn("清空待拉流队列", "", self._bk_clear_queue))
        lq.addLayout(qtop)
        self.tbl_bk_q = QTableWidget()
        _style_table(self.tbl_bk_q, ["摄像头", "录像时段", "当前阶段", "进度"], stretch_cols=(0, 1))
        lq.addWidget(self.tbl_bk_q)
        tabs.addTab(w_q, "拉流与封装队列")

        # Tab 2: 备份记录
        w_l = QWidget()
        ll = QVBoxLayout(w_l)
        ll.setContentsMargins(14, 12, 14, 12)
        ltop = QHBoxLayout()
        ltop.addWidget(_btn("⟳ 重下选中片段", "warn", self._bk_redownload_selected))
        ltop.addWidget(_btn("🔄 刷新记录", "", self._refresh_bk_logs))
        ltop.addStretch()
        ll.addLayout(ltop)
        self.tbl_bk_log = QTableWidget()
        _style_table(self.tbl_bk_log, ["时间", "摄像头", "录像时段", "大小", "状态", "云端路径 / 说明"], stretch_cols=(5,))
        ll.addWidget(self.tbl_bk_log)
        tabs.addTab(w_l, "备份落云记录（支持断片重下）")

        # Tab 3: 摄像头列表
        w_d = QWidget()
        ld = QVBoxLayout(w_d)
        ld.setContentsMargins(14, 12, 14, 12)
        dtop = QHBoxLayout()
        dtop.addWidget(_btn("🔄 刷新摄像头设备", "soft", self._refresh_cameras))
        dtop.addStretch()
        ld.addLayout(dtop)
        self.tbl_cams = QTableWidget()
        _style_table(self.tbl_cams, ["摄像头名称", "MAC / 设备ID", "所属爱家账号", "云存储状态", "在线状态"], stretch_cols=(0, 1))
        ld.addWidget(self.tbl_cams)
        tabs.addTab(w_d, "摄像头设备列表")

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
            self._bk_scan_now()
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

    def _bk_scan_now(self):
        def _work():
            r = self.backup.scan_once(force=True)
            if not r.get("ok"):
                self.bridge.call(lambda: QMessageBox.warning(self, "扫描提示", r.get("msg") or "扫描未执行"))
            self.bridge.call(self._refresh_backup_ui)

        threading.Thread(target=_work, daemon=True).start()

    def _bk_cold_day(self):
        default_day = time.strftime("%Y-%m-%d", time.localtime(time.time() - 86400))
        ds, ok = QInputDialog.getText(self, "整日冷备份", "请输入要备份的日期（YYYY-MM-DD）：", text=default_day)
        if not ok or not ds.strip():
            return

        def _work():
            try:
                r = self.backup.backup_day(ds.strip())
                msg = (
                    f"日期 {ds} 整日冷备份已入队：{r.get('queued', 0)} 片（跳过已备份 {r.get('skipped', 0)} 片）"
                    if r.get("ok")
                    else (r.get("msg") or "失败")
                )
                self.bridge.call(lambda: QMessageBox.information(self, "整日冷备份", msg))
                self.bridge.call(self._refresh_backup_ui)
            except Exception as exc:
                self.bridge.call(lambda e=exc: QMessageBox.critical(self, "错误", str(e)))

        threading.Thread(target=_work, daemon=True).start()

    def _bk_gap_fill(self):
        def _work():
            r = self.backup.backup_gap(scope="yesterday")
            msg = (
                f"查漏补缺完成：新入队 {r.get('queued', 0)} 片，跳过已备份 {r.get('skipped', 0)} 片"
                if r.get("ok")
                else (r.get("msg") or "失败")
            )
            self.bridge.call(lambda: QMessageBox.information(self, "查漏补缺", msg))
            self.bridge.call(self._refresh_backup_ui)

        threading.Thread(target=_work, daemon=True).start()

    def _bk_requeue_missing(self):
        r = self.backup.requeue_missing()
        QMessageBox.information(self, "重传缺失/失败", f"已重新排队 {r.get('requeued', 0)} 片录像")
        self._refresh_backup_ui()

    def _bk_verify_cloud(self):
        def _work():
            r = self.backup.verify_cloud(force=True)
            self.bridge.call(
                lambda: QMessageBox.information(
                    self, "云端复查完成", f"云端确认存在：{r.get('ok', 0)} 片\n云端缺失：{r.get('missing', 0)} 片"
                )
            )
            self.bridge.call(self._refresh_backup_ui)

        threading.Thread(target=_work, daemon=True).start()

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

        def _work():
            r = self.backup.rescue_earliest_days(days=days)
            msg = (
                f"🚀 紧急抢救已启动（范围 {r.get('window_str', '')}）：\n"
                f"新入队 {r.get('queued', 0)} 片（跳过已备份/已缓存 {r.get('skipped', 0)} 片），\n"
                f"正按最老优先全速抢救至本地缓存池！"
                if r.get("ok")
                else (r.get("msg") or "未能启动")
            )
            self.bridge.call(lambda: QMessageBox.information(self, "紧急抢救", msg))
            self.bridge.call(self._refresh_backup_ui)

        threading.Thread(target=_work, daemon=True).start()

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
            if st == "ok":
                st_txt = "⚠ 部分归档" if r.get("partial") else ("⚡ 秒传" if r.get("rapid") else "✅ 已落云")
            elif st == "fail":
                st_txt = "❌ 失败"
            elif st == "deleted":
                st_txt = "🧹 已清理"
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
                self.tbl_bk_log.setItem(i, c, QTableWidgetItem(v))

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
                    cs = "✅ 已开通云存" if d.get("cloud_status") == 1 else "无云存"
                    ol = "在线" if str(d.get("online", d.get("status", ""))) in ("1", "True", "online") else "-"
                    acc = d.get("_ydkj_account") or self.yk.phone or "-"
                    for c, v in enumerate((d.get("mac_name") or d.get("mac_id"), d.get("mac_id"), acc, cs, ol)):
                        self.tbl_cams.setItem(i, c, QTableWidgetItem(str(v or "")))

            self.bridge.call(_render)

        threading.Thread(target=_work, daemon=True).start()

    def _refresh_backup_ui(self):
        st = self.backup.status()
        if self.yk.logged_in():
            accs = self.yk.list_accounts() if hasattr(self.yk, "list_accounts") else []
            v_left = (self.yk.vss_expire / 1000.0 - time.time()) / 3600.0 if self.yk.vss_expire else 0
            if len(accs) > 1:
                self.lbl_yk_state.setText(f"✅ 已登录 {len(accs)} 个爱家账号（{self.yk.summary_text()}，自动续期）")
            else:
                self.lbl_yk_state.setText(f"✅ 已登录：{self.yk.phone}（VSS 余 {max(0, v_left):.0f}h，自动续期）")
            self.lbl_yk_state.setStyleSheet("font-size:12px; color:#15803D; font-weight:600;")
        else:
            self.lbl_yk_state.setText("未登录移动爱家账号")
            self.lbl_yk_state.setStyleSheet("font-size:12px; color:#DC2626; font-weight:600;")

        if st["target_ok"]:
            self.lbl_bk_channel.setText(f"✅ 直传通道就绪 -> {st['target_account']} ({st['cloud_root']})")
            self.lbl_bk_channel.setStyleSheet("font-size:12px; color:#15803D; font-weight:600;")
        else:
            self.lbl_bk_channel.setText("⚠ 请先登录中国移动云盘账号")
            self.lbl_bk_channel.setStyleSheet("font-size:12px; color:#DC2626; font-weight:600;")

        cfg = self.backup.get_config()
        ready = self.yk.logged_in() and bool(st["target_ok"])
        running = ready and bool(cfg.get("enabled", True)) and not bool(st["paused"])
        if not running:
            self.btn_bk_pause.setText("▶ 开始自动备份")
            self.btn_bk_pause.setProperty("variant", "primary")
        else:
            self.btn_bk_pause.setText("⏸ 暂停备份")
            self.btn_bk_pause.setProperty("variant", "warn")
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
                f"整日冷备份：每天 {hr:02d}:00 自动拉取前一日全天录像（支持跨天补齐）"
            )
            self.btn_cont_scan.setVisible(False)
            self.btn_mode_action.setText("📅 立即备份指定日期")
            self.btn_mode_action.setProperty("variant", "soft")
        else:
            sm = int(cfg.get("safe_minutes", 5) or 5)
            sc = int(cfg.get("scan_min", 3) or 3)
            self.lbl_mode_desc.setText(
                f"连续归档(一秒不漏)：录像结束 {sm} 分钟即抓入本地防崩溃缓存，每 {sc} 分钟自动扫描补漏 · 最老优先防过期"
            )
            self.btn_cont_scan.setVisible(True)
            self.btn_mode_action.setText("🚀 抢救最早 1-2 天")
            self.btn_mode_action.setProperty("variant", "warn")
        self.btn_mode_action.style().unpolish(self.btn_mode_action)
        self.btn_mode_action.style().polish(self.btn_mode_action)

        td = st["today"]
        self.lbl_bk_summary.setText(
            f"今日 {td.get('ok', 0)} 成功 / {td.get('fail', 0)} 失败 ({fmt_bytes(td.get('bytes', 0))}) · 云端确认 {st['cloud']['ok']} 片"
        )

        cinfo = self.transfer.cache_summary()
        cap_gb = int(cfg.get("cache_max_gb", 10) or 10)
        sched_on = bool(cfg.get("upload_schedule_enabled"))
        allow_up, gate_note = self.backup.check_backup_upload_allowed()
        if sched_on:
            self.btn_force_up.setVisible(True)
            if self.transfer._force_backup_upload:
                self.btn_force_up.setText("🌙 恢复定时上传")
                up_tag = "⚡ 已临时强制放行上传"
            elif allow_up:
                self.btn_force_up.setText("⚡ 立即放行上传")
                up_tag = gate_note or f"定时上传时段({cfg.get('upload_start_hour', 0):02d}:00–{cfg.get('upload_end_hour', 8):02d}:00)"
            else:
                self.btn_force_up.setText("⚡ 立即放行上传")
                up_tag = f"🌙 {gate_note}"
        else:
            self.btn_force_up.setVisible(False)
            up_tag = "后台实时直传"
        self.lbl_bk_cache.setText(
            f"🛡 本地待传缓存：{cinfo['staged_files']} 个 · {fmt_bytes(cinfo['staged_bytes'])} / 上限 {cap_gb} GB · {up_tag}"
        )

        warn = ""
        if st["auth_lost"]:
            warn = "⚠ 移动爱家登录态已过期，请点击「扫码登录」或「网页导入」重新授权！"
        elif st["cloud_auth_lost"]:
            warn = "⚠ 移动云盘登录态已过期，请前往「账号与系统日志」重新登录！"
        elif st["last_error"]:
            warn = f"⚠ {st['last_error']}"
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
            self.tbl_bk_q.setItem(i, 2, QTableWidgetItem(r["phase"]))
            pb = QProgressBar()
            pb.setRange(0, 100)
            pb.setValue(int(r["pct"]))
            wrap = QWidget()
            wl = QHBoxLayout(wrap)
            wl.setContentsMargins(6, 0, 6, 0)
            wl.addWidget(pb)
            lbl_p = QLabel(f"{r['pct']:.0f}%")
            lbl_p.setStyleSheet("font-size:11px; color:#475569; min-width:34px;")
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
        self.lbl_xfer_stats.setStyleSheet("font-size:13px; font-weight:700; color:#0F172A;")
        tlay.addWidget(self.lbl_xfer_stats)
        tlay.addStretch()
        self.lbl_xfer_speed = QLabel("实时：↑ 0 B/s   ↓ 0 B/s")
        self.lbl_xfer_speed.setStyleSheet("font-size:13px; font-weight:700; color:#1668DC;")
        tlay.addWidget(self.lbl_xfer_speed)
        lay.addWidget(top)

        cban = QFrame()
        cban.setObjectName("CacheBanner")
        cl = QHBoxLayout(cban)
        cl.setContentsMargins(14, 8, 14, 8)
        self.lbl_xfer_cache = QLabel("🛡 断点续传账本：待续传 0 个任务")
        self.lbl_xfer_cache.setStyleSheet("color:#166534; font-size:12px; font-weight:600;")
        cl.addWidget(self.lbl_xfer_cache, 1)
        cl.addWidget(_btn("▶ 恢复全部待续传", "soft", self._manual_recover_cache))
        lay.addWidget(cban)

        tabs = QTabWidget()
        self._xfer_tables: dict[str, QTableWidget] = {}
        for scope, title in (("backup", "📹 监控自动备份直传"), ("normal", "📤 手动上传 / 下载")):
            w = QWidget()
            wl = QVBoxLayout(w)
            wl.setContentsMargins(14, 12, 14, 12)
            tb = QHBoxLayout()
            tb.addWidget(_btn("⏸ 全部暂停", "", lambda _=False, s=scope: self.transfer.pause_all(s)))
            tb.addWidget(_btn("▶ 全部继续/重试", "soft", lambda _=False, s=scope: self.transfer.resume_all(s)))
            tb.addWidget(_btn("🧹 清除已完成", "", lambda _=False, s=scope: self.board.clear_done(s)))
            tb.addStretch()
            hint = QLabel("提示：双击某行可暂停/继续，右键可取消任务")
            hint.setStyleSheet("color:#94A3B8; font-size:11px;")
            tb.addWidget(hint)
            wl.addLayout(tb)

            tbl = QTableWidget()
            _style_table(tbl, ["类型", "文件名", "大小", "进度", "速度", "剩余", "状态", "说明 / 云端路径"], stretch_cols=(1, 7))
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

    def _xfer_context_menu(self, tbl: QTableWidget, pos):
        ix = tbl.indexAt(pos)
        if not ix.isValid():
            return
        tid = self._xfer_row_tid(tbl, ix.row())
        if tid is None:
            return
        menu = QMenu(self)
        menu.addAction("⏸ 暂停", lambda: self.transfer.pause_task(tid))
        menu.addAction("▶ 继续 / 重试", lambda: self.transfer.resume_task(tid))
        menu.addSeparator()
        menu.addAction("✖ 取消并清除", lambda: self.transfer.cancel_task(tid))
        menu.exec(tbl.viewport().mapToGlobal(pos))

    def _refresh_transfers_ui(self):
        tf = self.board.sample_traffic_tick()
        sp = tf["speeds"]
        ms = tf["stats"]
        cinfo = self.transfer.cache_summary()
        cfg = self.backup.get_config()
        cap_gb = max(1, int(cfg.get("cache_max_gb", 10) or 10))
        staged_b = int(cinfo.get("staged_bytes", 0) or 0)
        _, tmp_b = self.backup.tmp_usage()
        pct_cache = int(min(100, (staged_b / float(cap_gb * (1 << 30))) * 100.0))

        # 更新左下角实时流量实况卡片与 60s 波形图
        self.sparkline.set_history(tf["history"])
        self.lbl_side_cloud_spd.setText(
            f"☁ 云盘  ↑ {fmt_speed(sp['cloud_up'])}  ↓ {fmt_speed(sp['cloud_down'])}"
        )
        self.lbl_side_cloud_day.setText(
            f"今日云盘：↑ {fmt_bytes(ms.get('today_up', 0))} · ↓ {fmt_bytes(ms.get('today_down', 0))}"
        )
        self.lbl_side_ydkj_spd.setText(f"📹 爱家  ↓ {fmt_speed(sp['ydkj_down'])}")
        self.lbl_side_ydkj_day.setText(
            f"今日爱家拉流：{fmt_bytes(ms.get('today_ydkj_down', 0))}"
        )
        tmp_hint = f" (+临时 {fmt_bytes(tmp_b)})" if tmp_b >= 10 * 1024 * 1024 else ""
        self.lbl_side_cache.setText(
            f"💾 缓存：{cinfo['staged_files']} 个 · {fmt_bytes(staged_b)} / {cap_gb} GB{tmp_hint}"
        )
        self.pb_side_cache.setValue(pct_cache)
        if pct_cache >= 95:
            c_col = "#DC2626"
        elif pct_cache >= 80:
            c_col = "#D97706"
        else:
            c_col = "#15803D"
        self.lbl_side_cache.setStyleSheet(f"font-size:10px; font-weight:600; color:{c_col}; margin-top:2px;")
        self.pb_side_cache.setStyleSheet(
            f"QProgressBar {{ background:#E2E8F0; border:none; border-radius:2px; }}"
            f"QProgressBar::chunk {{ background:{c_col}; border-radius:2px; }}"
        )

        # 更新「传输任务队列」顶栏分通道实时流量 + 今日/本月汇总
        self.lbl_xfer_speed.setText(
            f"实时：☁云盘 ↑{fmt_speed(sp['cloud_up'])} ↓{fmt_speed(sp['cloud_down'])}  |  📹爱家 ↓{fmt_speed(sp['ydkj_down'])}"
        )
        self.lbl_xfer_stats.setText(
            f"本月({ms['month']})：云盘 ↑{fmt_bytes(ms['up'])} ↓{fmt_bytes(ms['down'])} · 爱家拉流 ↓{fmt_bytes(ms.get('ydkj_down', 0))}"
        )
        self.lbl_xfer_cache.setText(
            f"🛡 断点续传账本：待传 {cinfo['count']} 个（监控缓存 {cinfo['backup_count']} / 手动 {cinfo['normal_count']} · 占 {fmt_bytes(staged_b)} / 上限 {cap_gb} GB）"
        )

        st_label = {
            "queued": "排队中",
            "active": "直传中",
            "paused": "已暂停",
            "done": "已完成",
            "failed": "失败(已留断点)",
            "cancelled": "已取消",
        }
        for scope, tbl in self._xfer_tables.items():
            rows = self.board.snapshot(scope=scope)[:150]
            tbl.setRowCount(len(rows))
            for i, r in enumerate(rows):
                it0 = QTableWidgetItem("⬆ 上传" if r["direction"] == "上传" else "⬇ 下载")
                it0.setData(Qt.UserRole, r["id"])
                sz = f"{fmt_bytes(r['done'])} / {fmt_bytes(r['total'])}" if r["total"] else fmt_bytes(r["done"])
                tbl.setItem(i, 0, it0)
                tbl.setItem(i, 1, QTableWidgetItem(r["name"]))
                tbl.setItem(i, 2, QTableWidgetItem(sz))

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
                lp.setStyleSheet("font-size:11px; color:#475569; min-width:34px;")
                wl.addWidget(lp)
                tbl.setCellWidget(i, 3, wrap)

                tbl.setItem(i, 4, QTableWidgetItem(fmt_speed(r["speed"]) if r["state"] == "active" else "-"))
                tbl.setItem(i, 5, QTableWidgetItem(fmt_eta(r["eta"]) if r["state"] == "active" else "-"))
                it_st = QTableWidgetItem(st_label.get(r["state"], r["state"]))
                if r["state"] == "done":
                    it_st.setForeground(QColor("#15803D"))
                elif r["state"] == "failed":
                    it_st.setForeground(QColor("#DC2626"))
                elif r["state"] == "paused":
                    it_st.setForeground(QColor("#D97706"))
                else:
                    it_st.setForeground(QColor("#1668DC"))
                tbl.setItem(i, 6, it_st)
                tbl.setItem(i, 7, QTableWidgetItem(r["error"] or r["note"] or r["cloud_path"]))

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
            "💡 可选功能：云盘上传下载与监控视频自动备份默认均走移动云盘直传通道，完全无需挂载盘。\n"
            "仅当您希望在 Windows 资源管理器中把移动云盘当作本地磁盘（M: ~ Z:）直接编辑文件时，才需安装 WinFsp 并按需挂载。"
        )
        t.setWordWrap(True)
        t.setStyleSheet("color:#1E3A8A; font-size:12px;")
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
            self.lbl_winfsp.setText("✅ WinFsp 驱动已就绪，可按需挂载移动云盘盘符")
            self.lbl_winfsp.setStyleSheet("font-size:13px; font-weight:700; color:#15803D;")
        else:
            self.lbl_winfsp.setText("ℹ 未检测到 WinFsp（不影响直传上传下载与监控自动备份；如需挂载请先安装 WinFsp 2.x）")
            self.lbl_winfsp.setStyleSheet("font-size:12px; font-weight:600; color:#B45309;")

        while self.mount_layout.count():
            item = self.mount_layout.takeAt(0)
            if item.widget():
                item.widget().deleteLater()

        if not self.clients:
            lbl = QLabel("尚未登录中国移动云盘账号")
            lbl.setStyleSheet("color:#64748B; padding:24px;")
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

            lbl_a = QLabel(f"📱 移动云盘  {acc}")
            lbl_a.setStyleSheet("font-size:14px; font-weight:700; color:#0F172A;")
            hl.addWidget(lbl_a)

            lbl_s = QLabel(f"✅ 已挂载到 {m['drive']}:" if mounted else "未挂载（直传通道正常）")
            lbl_s.setStyleSheet(f"font-size:12px; margin-left:14px; color:{'#15803D' if mounted else '#64748B'};")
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

        h = QLabel("☁️ 中国移动云盘账号管理（支持多账号）")
        h.setStyleSheet("font-size:14px; font-weight:700; color:#0F172A;")
        clay.addWidget(h)

        bar = QHBoxLayout()
        bar.addWidget(_btn("➕ 添加移动云盘账号", "primary", self._open_139_login))
        bar.addWidget(_btn("🔄 续期选中 Token", "", self._refresh_selected_139_token))
        bar.addWidget(_btn("🗑 移除选中账号", "danger", self._remove_selected_139))
        bar.addStretch()
        clay.addLayout(bar)

        self.tbl_accs = QTableWidget()
        _style_table(self.tbl_accs, ["移动云盘账号", "Token 剩余有效期", "通道状态"], stretch_cols=(2,))
        self.tbl_accs.setFixedHeight(115)
        clay.addWidget(self.tbl_accs)

        yk_hdr = QLabel("📱 移动爱家摄像头账号管理（支持多账号，自动聚合设备与去重）")
        yk_hdr.setStyleSheet("font-size:14px; font-weight:700; color:#0F172A; margin-top:4px;")
        clay.addWidget(yk_hdr)

        yk_bar = QHBoxLayout()
        yk_bar.addWidget(_btn("📱 扫码添加爱家账号", "primary", self._open_ydkj_qr))
        yk_bar.addWidget(_btn("🌐 网页导入(免扫码)", "soft", self._open_ydkj_web_import))
        yk_bar.addWidget(_btn("🔄 检测并续期全部爱家", "", self._check_and_refresh_ydkj))
        yk_bar.addWidget(_btn("🗑 移除选中爱家账号", "danger", self._remove_selected_ydkj))
        yk_bar.addStretch()
        clay.addLayout(yk_bar)

        self.tbl_yk_accs = QTableWidget()
        _style_table(self.tbl_yk_accs, ["移动爱家账号", "VSS 有效期", "sdToken 有效期", "设备 / 状态"], stretch_cols=(3,))
        self.tbl_yk_accs.setFixedHeight(115)
        clay.addWidget(self.tbl_yk_accs)
        lay.addWidget(card)

        # 日志卡片
        lcard = _make_card()
        llay = QVBoxLayout(lcard)
        llay.setContentsMargins(16, 14, 16, 14)
        llay.setSpacing(8)
        lh = QHBoxLayout()
        lt = QLabel("📋 实时运行日志")
        lt.setStyleSheet("font-size:14px; font-weight:700; color:#0F172A;")
        lh.addWidget(lt)
        lh.addStretch()
        lh.addWidget(_btn("📂 打开数据与缓存目录", "soft", lambda: os.startfile(self.data_dir)))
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
            log.info("移动云盘账号 %s 登录成功！", res["account"])
            self._reload_cloud_clients()
            self._sync_account_combos()
            self._refresh_accounts_table()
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
                self.bridge.call(lambda: (self._refresh_accounts_table(), QMessageBox.information(self, "成功", f"{acc} Token 续期成功")))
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
                    f"✅ 全部爱家账号接口验证通过：共识别 {len(devs)} 台去重摄像头（云存 {sum(1 for d in devs if d.get('cloud_status')==1)} 台）"
                )
                self.backup.auth_lost = False
            except Exception as exc:
                lines.append(f"❌ 设备接口校验失败：{exc}")
            try:
                r1 = self.yk.refresh_vss_token(min_hours=9999)
                lines.append(
                    f"✅ VSS token 已换新并落盘（{len(r1)} 个账号）" if isinstance(r1, dict) and r1 else "ℹ 所有账号 VSS token 仍在有效期内（服务端 1008 无需提前换）"
                )
            except Exception as exc:
                lines.append(f"⚠ VSS 续期异常：{exc}")
            try:
                r2 = self.yk.refresh_sd_token(min_hours=9999)
                lines.append(
                    f"✅ sdToken 已换新并落盘（{len(r2)} 个账号）" if isinstance(r2, dict) and r2 else "ℹ 所有账号 sdToken 无需更新"
                )
            except Exception as exc:
                lines.append(f"⚠ sdToken 续期异常：{exc}")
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
            log.info("移动爱家扫码登录成功：%s", info.get("phone"))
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
            st_txt = "✅ 直传通道就绪" + (f" · 已挂载 {self.mounts[acc]['drive']}:" if acc in self.mounts else "")
            self.tbl_accs.setItem(i, 0, QTableWidgetItem(acc))
            self.tbl_accs.setItem(i, 1, QTableWidgetItem(left_txt))
            it_st = QTableWidgetItem(st_txt)
            it_st.setForeground(QColor("#15803D"))
            self.tbl_accs.setItem(i, 2, it_st)
        yk_accs = self.yk.list_accounts() if hasattr(self.yk, "list_accounts") else []
        self.tbl_yk_accs.setRowCount(len(yk_accs))
        now = time.time()
        for i, a in enumerate(yk_accs):
            vl = (a["vss_expire"] / 1000.0 - now) / 3600.0 if a["vss_expire"] else 0
            sl = (a["token_expire"] / 1000.0 - now) / 3600.0 if a["token_expire"] else 0
            self.tbl_yk_accs.setItem(i, 0, QTableWidgetItem(a["phone"]))
            self.tbl_yk_accs.setItem(i, 1, QTableWidgetItem(f"约剩 {max(0, vl):.1f}h" if a["vss_expire"] else "有效"))
            self.tbl_yk_accs.setItem(i, 2, QTableWidgetItem(f"约剩 {max(0, sl):.1f}h" if a["token_expire"] else "有效"))
            if a.get("last_error"):
                st_it = QTableWidgetItem(f"⚠ {a['last_error'][:50]}")
                st_it.setForeground(QColor("#DC2626"))
            else:
                dc = a.get("device_count", 0)
                st_it = QTableWidgetItem(f"✅ 已登录 · {dc} 台设备（每15分自动续期）" if dc else "✅ 已登录（每15分自动续期）")
                st_it.setForeground(QColor("#15803D"))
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
        self.backup.stop()
        self.transfer.stop()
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

    def _tick_ui(self):
        if self._stop_all:
            return
        if self.guard and self.guard.consume_show_request():
            self._show_window()
        self._flush_logs()
        self._refresh_transfers_ui()
        if self.stack.currentIndex() == 1:
            self._refresh_backup_ui()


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
    sys.exit(app.exec())


if __name__ == "__main__":
    main()
