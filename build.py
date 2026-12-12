# -*- coding: utf-8 -*-
"""一键打包 Windows 单文件无控制台 EXE。"""
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SPEC = os.path.join(HERE, "移动爱家监控备份助手.spec")


def main():
    cmd = [sys.executable, "-m", "PyInstaller", "--clean", "--noconfirm", SPEC]
    print("Running:", " ".join(cmd))
    rc = subprocess.call(cmd, cwd=HERE)
    if rc == 0:
        out = os.path.join(HERE, "dist", "移动爱家监控备份助手.exe")
        print(f"\n打包成功: {out}")
    sys.exit(rc)


if __name__ == "__main__":
    main()
