# -*- mode: python ; coding: utf-8 -*-
"""PyInstaller 单文件无控制台 EXE 打包配置（移动爱家监控备份助手 · PySide6 现代版）。"""
import os

block_cipher = None
HERE = os.path.abspath(SPECPATH)

datas = [
    (os.path.join(HERE, "assets", "app.ico"), "assets"),
    (os.path.join(HERE, "assets", "app.png"), "assets"),
]

hiddenimports = [
    "PySide6.QtCore",
    "PySide6.QtGui",
    "PySide6.QtWidgets",
    "cffi",
    "_cffi_backend",
    "pycparser",
    "Crypto.Cipher.AES",
    "Crypto.Cipher.PKCS1_v1_5",
    "Crypto.PublicKey.RSA",
    "imageio_ffmpeg",
    "sf_icons",
]

a = Analysis(
    [os.path.join(HERE, "app.py")],
    pathex=[HERE],
    binaries=[],
    datas=datas,
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[
        "tkinter",
        "_tkinter",
        "pystray",
        "matplotlib",
        "numpy",
        "scipy",
        "pandas",
        "pytest",
        "PySide6.QtWebEngine",
        "PySide6.QtWebEngineCore",
        "PySide6.QtWebEngineWidgets",
        "PySide6.QtQml",
        "PySide6.QtQuick",
        "PySide6.Qt3DCore",
        "PySide6.QtMultimedia",
        "PySide6.QtSql",
        "PySide6.QtNetwork",
        "PySide6.QtOpenGL",
    ],
    win_no_prefer_redirects=False,
    win_private_assemblies=False,
    cipher=block_cipher,
    noarchive=False,
)

pyz = PYZ(a.pure, a.zipped_data, cipher=block_cipher)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.zipfiles,
    a.datas,
    [],
    name="移动爱家监控备份助手",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=True,
    upx_exclude=[],
    runtime_tmpdir=None,
    console=False,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    icon=os.path.join(HERE, "assets", "app.ico"),
)
