"""cffi ABI 模式绑定：运行时 dlopen WinFsp DLL，无需编译。

替代原 winfspy 的 CFFI API 模式（build_bindings.py 编译 _bindings.pyd）。
"""

import os
import sys
from pathlib import Path

from cffi import FFI

from .get_winfsp_dir import get_winfsp_bin_dir, get_winfsp_library_name
from . import constants
from .cdef_decls import CDEF

WINFSP_BIN_DIR = get_winfsp_bin_dir()

os.environ["PATH"] = f"{WINFSP_BIN_DIR};{os.environ.get('PATH', '')}"
if sys.version_info >= (3, 8):
    os.add_dll_directory(str(WINFSP_BIN_DIR))

ffi = FFI()
ffi.cdef(CDEF)

_dll_name = get_winfsp_library_name() + ".dll"
lib = ffi.dlopen(str(Path(WINFSP_BIN_DIR) / _dll_name))
lib_kernel32 = ffi.dlopen("kernel32.dll")
lib_advapi32 = ffi.dlopen("advapi32.dll")


STD_ERROR_HANDLE = -12


def enable_debug_log():
    stderr_handle = lib_kernel32.GetStdHandle(STD_ERROR_HANDLE)
    lib.FspDebugLogSetHandle(stderr_handle)


__all__ = ("ffi", "lib", "lib_kernel32", "lib_advapi32", "enable_debug_log", "constants")
