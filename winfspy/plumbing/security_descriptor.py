"""安全描述符：ABI 模式下 advapi32 / kernel32 / winfsp 分库取符号。

handle 统一为 PSECURITY_DESCRIPTOR（指向 incomplete struct 的指针）。
_owns 为 True 时由 Windows 堆分配（LocalFree 释放），False 时由 cffi GC 管理。
"""

from typing import NamedTuple, Any

from .status import NTSTATUS
from .exceptions import NTStatusError
from .bindings import lib, ffi, lib_kernel32, lib_advapi32
from . import constants

__all__ = ["SecurityDescriptor"]


class SecurityDescriptor(NamedTuple):

    handle: Any  # PSECURITY_DESCRIPTOR（cdata）
    size: int
    owns: bool = True

    @classmethod
    def from_cpointer(cls, handle):
        if handle == ffi.NULL:
            return cls(ffi.NULL, 0, False)
        size = lib_advapi32.GetSecurityDescriptorLength(handle)
        # 用 cffi 分配（GC 自动回收），不再使用 CRT malloc
        new_handle = ffi.cast("PSECURITY_DESCRIPTOR", ffi.new("char[]", size))
        ffi.memmove(new_handle, handle, size)
        return cls(new_handle, size, False)

    @classmethod
    def from_string(cls, string_format):
        psd = ffi.new("PSECURITY_DESCRIPTOR*")
        psd_size = ffi.new("ULONG*")
        if not lib_advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW(
            string_format, constants.WFSPY_STRING_SECURITY_DESCRIPTOR_REVISION, psd, psd_size
        ):
            raise RuntimeError(f"Cannot create security descriptor `{string_format}`")
        return cls(psd[0], psd_size[0], True)

    def to_string(self):
        pwstr = ffi.new("PWSTR*")
        flags = (
            constants.WFSPY_OWNER_SECURITY_INFORMATION
            | constants.WFSPY_GROUP_SECURITY_INFORMATION
            | constants.WFSPY_DACL_SECURITY_INFORMATION
            | constants.WFSPY_SACL_SECURITY_INFORMATION
        )
        if not lib_advapi32.ConvertSecurityDescriptorToStringSecurityDescriptorW(
            self.handle, constants.WFSPY_STRING_SECURITY_DESCRIPTOR_REVISION, flags, pwstr, ffi.NULL
        ):
            raise RuntimeError("Cannot convert the given security descriptor to string")
        result = ffi.string(pwstr[0])
        lib_kernel32.LocalFree(ffi.cast("HLOCAL", pwstr[0]))
        return result

    def evolve(self, security_information, modification_descriptor):
        psd = ffi.new("PSECURITY_DESCRIPTOR*")
        status = lib.FspSetSecurityDescriptor(
            self.handle, security_information, modification_descriptor, psd
        )
        if status != NTSTATUS.STATUS_SUCCESS:
            raise NTStatusError(status)
        handle = psd[0]
        size = lib_advapi32.GetSecurityDescriptorLength(handle)
        return type(self)(handle, size, True)

    def is_valid(self):
        return bool(lib_advapi32.IsValidSecurityDescriptor(self.handle))

    def __del__(self):
        if not getattr(self, "owns", True):
            return
        try:
            lib_kernel32.LocalFree(ffi.cast("HLOCAL", self.handle))
        except Exception:
            pass
