# -*- coding: utf-8 -*-
"""sf_icons.py — Apple SF Symbols 风格轻量 2× HiDPI 矢量图标绘制库（零外部图标依赖）。

所有图标均使用 QPainter 抗锯齿细线（Rounded Cap/Join）实时绘制，
支持任意主色/选中色/反白色，彻底替代杂乱的彩色系统 Emoji。
"""
from __future__ import annotations

import math
from functools import lru_cache

from PySide6.QtCore import QPointF, QRectF, Qt
from PySide6.QtGui import QColor, QIcon, QLinearGradient, QPainter, QPainterPath, QPen, QPixmap


@lru_cache(maxsize=256)
def sf_pixmap(name: str, color: str = "#6E6E73", size: int = 16, stroke: float = 1.65) -> QPixmap:
    dpr = 2
    px = size * dpr
    pm = QPixmap(px, px)
    pm.fill(Qt.transparent)
    pm.setDevicePixelRatio(dpr)

    p = QPainter(pm)
    p.setRenderHint(QPainter.Antialiasing, True)
    pen = QPen(QColor(color), stroke, Qt.SolidLine, Qt.RoundCap, Qt.RoundJoin)
    p.setPen(pen)
    p.setBrush(Qt.NoBrush)

    s = float(size)
    u = s / 20.0  # 20×20 基准网格

    def pt(x: float, y: float) -> QPointF:
        return QPointF(x * u, y * u)

    def rc(x: float, y: float, w: float, h: float) -> QRectF:
        return QRectF(x * u, y * u, w * u, h * u)

    if name == "cloud":
        path = QPainterPath()
        path.moveTo(pt(5.5, 15.0))
        path.lineTo(pt(14.8, 15.0))
        path.arcTo(rc(12.2, 9.6, 5.4, 5.4), -90, 175)
        path.arcTo(rc(6.0, 5.2, 8.0, 8.0), 15, 165)
        path.arcTo(rc(2.5, 9.4, 5.6, 5.6), 95, 175)
        path.closeSubpath()
        p.drawPath(path)

    elif name == "camera":
        p.drawRoundedRect(rc(2.4, 5.6, 10.6, 8.8), 2.2 * u, 2.2 * u)
        tri = QPainterPath()
        tri.moveTo(pt(13.2, 8.8))
        tri.lineTo(pt(17.4, 6.4))
        tri.lineTo(pt(17.4, 13.6))
        tri.lineTo(pt(13.2, 11.2))
        tri.closeSubpath()
        p.drawPath(tri)

    elif name == "transfer":
        # 上下双向箭头
        p.drawLine(pt(6.5, 15.5), pt(6.5, 4.5))
        p.drawLine(pt(3.8, 7.2), pt(6.5, 4.5))
        p.drawLine(pt(9.2, 7.2), pt(6.5, 4.5))
        p.drawLine(pt(13.5, 4.5), pt(13.5, 15.5))
        p.drawLine(pt(10.8, 12.8), pt(13.5, 15.5))
        p.drawLine(pt(16.2, 12.8), pt(13.5, 15.5))

    elif name == "drive":
        p.drawRoundedRect(rc(2.8, 11.0, 14.4, 5.4), 1.8 * u, 1.8 * u)
        path = QPainterPath()
        path.moveTo(pt(3.2, 11.4))
        path.lineTo(pt(5.4, 5.2))
        path.lineTo(pt(14.6, 5.2))
        path.lineTo(pt(16.8, 11.4))
        p.drawPath(path)
        p.setBrush(QColor(color))
        p.drawEllipse(rc(13.6, 13.0, 1.4, 1.4))

    elif name == "person":
        p.drawEllipse(rc(6.8, 3.2, 6.4, 6.4))
        path = QPainterPath()
        path.moveTo(pt(3.6, 16.6))
        path.cubicTo(pt(3.6, 12.6), pt(16.4, 12.6), pt(16.4, 16.6))
        p.drawPath(path)

    elif name == "sparkles":
        # Apple 风格四角星
        star = QPainterPath()
        star.moveTo(pt(10.0, 2.6))
        star.quadTo(pt(10.0, 10.0), pt(17.4, 10.0))
        star.quadTo(pt(10.0, 10.0), pt(10.0, 17.4))
        star.quadTo(pt(10.0, 10.0), pt(2.6, 10.0))
        star.quadTo(pt(10.0, 10.0), pt(10.0, 2.6))
        p.drawPath(star)
        p.drawLine(pt(15.6, 3.2), pt(15.6, 5.6))
        p.drawLine(pt(14.4, 4.4), pt(16.8, 4.4))

    elif name == "sliders":
        for y, cx in ((5.4, 7.2), (10.0, 13.0), (14.6, 8.6)):
            p.drawLine(pt(3.0, y), pt(cx - 1.8, y))
            p.drawLine(pt(cx + 1.8, y), pt(17.0, y))
            p.drawEllipse(rc(cx - 1.7, y - 1.7, 3.4, 3.4))

    elif name == "play":
        tri = QPainterPath()
        tri.moveTo(pt(6.0, 4.2))
        tri.lineTo(pt(16.0, 10.0))
        tri.lineTo(pt(6.0, 15.8))
        tri.closeSubpath()
        p.setBrush(QColor(color))
        p.drawPath(tri)

    elif name == "pause":
        p.setBrush(QColor(color))
        p.drawRoundedRect(rc(5.2, 4.4, 3.0, 11.2), 1.0 * u, 1.0 * u)
        p.drawRoundedRect(rc(11.8, 4.4, 3.0, 11.2), 1.0 * u, 1.0 * u)

    elif name == "search":
        p.drawEllipse(rc(3.4, 3.4, 10.2, 10.2))
        p.drawLine(pt(12.4, 12.4), pt(16.8, 16.8))

    elif name == "bolt":
        path = QPainterPath()
        path.moveTo(pt(11.4, 2.6))
        path.lineTo(pt(4.6, 11.0))
        path.lineTo(pt(9.8, 11.0))
        path.lineTo(pt(8.6, 17.4))
        path.lineTo(pt(15.4, 9.0))
        path.lineTo(pt(10.2, 9.0))
        path.closeSubpath()
        p.drawPath(path)

    elif name == "calendar":
        p.drawRoundedRect(rc(3.0, 4.6, 14.0, 12.4), 2.0 * u, 2.0 * u)
        p.drawLine(pt(3.0, 8.4), pt(17.0, 8.4))
        p.drawLine(pt(6.8, 2.8), pt(6.8, 5.6))
        p.drawLine(pt(13.2, 2.8), pt(13.2, 5.6))

    elif name == "wrench":
        p.drawLine(pt(4.4, 15.6), pt(11.6, 8.4))
        p.drawArc(rc(10.4, 3.0, 6.6, 6.6), 45 * 16, 250 * 16)

    elif name == "more":
        p.setBrush(QColor(color))
        for cx in (4.8, 10.0, 15.2):
            p.drawEllipse(rc(cx - 1.2, 8.8, 2.4, 2.4))

    elif name == "refresh":
        p.drawArc(rc(3.6, 3.6, 12.8, 12.8), 35 * 16, 290 * 16)
        p.drawLine(pt(15.6, 4.2), pt(15.8, 7.6))
        p.drawLine(pt(12.4, 7.4), pt(15.8, 7.6))

    elif name == "upload":
        p.drawLine(pt(10.0, 13.6), pt(10.0, 4.0))
        p.drawLine(pt(6.6, 7.4), pt(10.0, 4.0))
        p.drawLine(pt(13.4, 7.4), pt(10.0, 4.0))
        path = QPainterPath()
        path.moveTo(pt(3.8, 12.6))
        path.lineTo(pt(3.8, 16.0))
        path.lineTo(pt(16.2, 16.0))
        path.lineTo(pt(16.2, 12.6))
        p.drawPath(path)

    elif name == "download":
        p.drawLine(pt(10.0, 3.6), pt(10.0, 13.0))
        p.drawLine(pt(6.6, 9.6), pt(10.0, 13.0))
        p.drawLine(pt(13.4, 9.6), pt(10.0, 13.0))
        path = QPainterPath()
        path.moveTo(pt(3.8, 12.6))
        path.lineTo(pt(3.8, 16.0))
        path.lineTo(pt(16.2, 16.0))
        path.lineTo(pt(16.2, 12.6))
        p.drawPath(path)

    elif name == "folder":
        path = QPainterPath()
        path.moveTo(pt(2.8, 6.2))
        path.lineTo(pt(2.8, 15.6))
        path.lineTo(pt(17.2, 15.6))
        path.lineTo(pt(17.2, 7.6))
        path.lineTo(pt(9.6, 7.6))
        path.lineTo(pt(7.8, 5.2))
        path.lineTo(pt(3.8, 5.2))
        path.closeSubpath()
        p.drawPath(path)

    elif name == "folder_plus":
        path = QPainterPath()
        path.moveTo(pt(2.8, 6.2))
        path.lineTo(pt(2.8, 15.6))
        path.lineTo(pt(17.2, 15.6))
        path.lineTo(pt(17.2, 7.6))
        path.lineTo(pt(9.6, 7.6))
        path.lineTo(pt(7.8, 5.2))
        path.lineTo(pt(3.8, 5.2))
        path.closeSubpath()
        p.drawPath(path)
        p.drawLine(pt(10.0, 10.0), pt(10.0, 13.6))
        p.drawLine(pt(8.2, 11.8), pt(11.8, 11.8))

    elif name == "trash":
        p.drawLine(pt(3.8, 5.6), pt(16.2, 5.6))
        p.drawLine(pt(7.6, 3.6), pt(12.4, 3.6))
        p.drawRoundedRect(rc(5.2, 5.6, 9.6, 11.2), 1.4 * u, 1.4 * u)
        p.drawLine(pt(8.4, 8.6), pt(8.4, 13.8))
        p.drawLine(pt(11.6, 8.6), pt(11.6, 13.8))

    elif name == "edit":
        p.drawLine(pt(4.4, 15.6), pt(14.8, 5.2))
        p.drawLine(pt(12.4, 4.0), pt(16.0, 7.6))
        p.drawLine(pt(4.0, 16.0), pt(7.6, 15.2))

    elif name == "plus":
        p.drawLine(pt(10.0, 4.2), pt(10.0, 15.8))
        p.drawLine(pt(4.2, 10.0), pt(15.8, 10.0))

    elif name == "up":
        p.drawLine(pt(10.0, 15.2), pt(10.0, 5.0))
        p.drawLine(pt(5.6, 9.2), pt(10.0, 4.8))
        p.drawLine(pt(14.4, 9.2), pt(10.0, 4.8))

    elif name == "activity":
        path = QPainterPath()
        path.moveTo(pt(2.4, 11.2))
        path.lineTo(pt(5.8, 11.2))
        path.lineTo(pt(8.2, 5.0))
        path.lineTo(pt(11.8, 15.0))
        path.lineTo(pt(14.2, 9.4))
        path.lineTo(pt(17.6, 9.4))
        p.drawPath(path)

    elif name == "qrcode":
        p.drawRoundedRect(rc(3.2, 3.2, 5.2, 5.2), 1.0 * u, 1.0 * u)
        p.drawRoundedRect(rc(11.6, 3.2, 5.2, 5.2), 1.0 * u, 1.0 * u)
        p.drawRoundedRect(rc(3.2, 11.6, 5.2, 5.2), 1.0 * u, 1.0 * u)
        p.drawLine(pt(11.8, 12.0), pt(16.4, 12.0))
        p.drawLine(pt(11.8, 15.8), pt(16.4, 15.8))
        p.drawLine(pt(14.2, 12.0), pt(14.2, 15.8))

    elif name == "globe":
        p.drawEllipse(rc(3.0, 3.0, 14.0, 14.0))
        p.drawEllipse(rc(6.8, 3.0, 6.4, 14.0))
        p.drawLine(pt(3.2, 10.0), pt(16.8, 10.0))

    elif name == "check":
        p.drawEllipse(rc(3.0, 3.0, 14.0, 14.0))
        p.drawLine(pt(6.6, 10.2), pt(9.0, 12.6))
        p.drawLine(pt(9.0, 12.6), pt(13.6, 7.6))

    elif name == "shield":
        path = QPainterPath()
        path.moveTo(pt(10.0, 2.8))
        path.lineTo(pt(16.2, 5.2))
        path.lineTo(pt(16.2, 10.0))
        path.cubicTo(pt(16.2, 14.0), pt(13.0, 16.4), pt(10.0, 17.4))
        path.cubicTo(pt(7.0, 16.4), pt(3.8, 14.0), pt(3.8, 10.0))
        path.lineTo(pt(3.8, 5.2))
        path.closeSubpath()
        p.drawPath(path)

    p.end()
    return pm


def sf_icon(name: str, color: str = "#6E6E73", size: int = 16, stroke: float = 1.65) -> QIcon:
    return QIcon(sf_pixmap(name, color=color, size=size, stroke=stroke))


def make_apple_brand_pixmap(size: int = 32) -> QPixmap:
    """绘制 macOS Sequoia 风格圆角方标应用图标（蓝紫柔和渐变 + 极简云与镜头环）。"""
    dpr = 2
    px = size * dpr
    pm = QPixmap(px, px)
    pm.fill(Qt.transparent)
    pm.setDevicePixelRatio(dpr)

    p = QPainter(pm)
    p.setRenderHint(QPainter.Antialiasing, True)
    s = float(size)
    grad = QLinearGradient(0, 0, s, s)
    grad.setColorAt(0.0, QColor("#0A84FF"))
    grad.setColorAt(0.55, QColor("#007AFF"))
    grad.setColorAt(1.0, QColor("#5856D6"))
    p.setPen(Qt.NoPen)
    p.setBrush(grad)
    p.drawRoundedRect(QRectF(0.5, 0.5, s - 1.0, s - 1.0), s * 0.24, s * 0.24)

    # 内层微高光描边
    p.setPen(QPen(QColor(255, 255, 255, 55), 1.0))
    p.setBrush(Qt.NoBrush)
    p.drawRoundedRect(QRectF(1.0, 1.0, s - 2.0, s - 2.0), s * 0.22, s * 0.22)

    # 居中白色极简镜头 + 云弧
    cx, cy = s * 0.5, s * 0.5
    p.setPen(QPen(QColor("#FFFFFF"), s * 0.075, Qt.SolidLine, Qt.RoundCap, Qt.RoundJoin))
    p.drawEllipse(QPointF(cx, cy), s * 0.23, s * 0.23)
    p.setPen(Qt.NoPen)
    p.setBrush(QColor("#FFFFFF"))
    p.drawEllipse(QPointF(cx, cy), s * 0.085, s * 0.085)
    # 右上角录像指示小绿点
    p.setBrush(QColor("#34C759"))
    p.drawEllipse(QPointF(s * 0.74, s * 0.26), s * 0.065, s * 0.065)
    p.end()
    return pm
