"""文件系统接口 trampolin：ABI 模式用 ffi.callback 替代 extern "Python"。

FSP_FILE_SYSTEM 在 ABI 模式下是 incomplete 类型，无法访问其 UserContext 字段，
改用全局映射表：FileSystem 指针地址 -> operations 对象。
所有回调持有全局引用（_registry），防止被垃圾回收。
"""

from .bindings import ffi

# 回调全局引用表
_registry = []

# FSP_FILE_SYSTEM 指针地址 -> BaseFileSystemOperations
_fs_map = {}


def register_fs(fs_ptr, operations):
    _fs_map[int(ffi.cast("size_t", fs_ptr))] = operations


def unregister_fs(fs_ptr):
    _fs_map.pop(int(ffi.cast("size_t", fs_ptr)), None)


def _ll(interface, name, restype, argtypes, method):
    """为 interface 字段注册一个转发到 operations.<method> 的回调。"""

    def wrapper(*args):
        operations = _fs_map[int(ffi.cast("size_t", args[0]))]
        return getattr(operations, method)(*args[1:])

    cb = ffi.callback(f"{restype} ({', '.join(argtypes)})")(wrapper)
    _registry.append(cb)
    setattr(interface, name, cb)


def file_system_interface_trampoline_factory(set_delete_available: bool):
    interface = ffi.new("FSP_FILE_SYSTEM_INTERFACE*")

    FS = "FSP_FILE_SYSTEM *"

    _ll(interface, "GetVolumeInfo", "NTSTATUS", [FS, "FSP_FSCTL_VOLUME_INFO *"], "ll_get_volume_info")
    _ll(interface, "SetVolumeLabel", "NTSTATUS", [FS, "PWSTR", "FSP_FSCTL_VOLUME_INFO *"], "ll_set_volume_label")
    _ll(interface, "GetSecurityByName", "NTSTATUS",
        [FS, "PWSTR", "PUINT32", "PSECURITY_DESCRIPTOR", "SIZE_T *"], "ll_get_security_by_name")
    _ll(interface, "Create", "NTSTATUS",
        [FS, "PWSTR", "UINT32", "UINT32", "UINT32", "PSECURITY_DESCRIPTOR", "UINT64", "PVOID *",
         "FSP_FSCTL_FILE_INFO *"], "ll_create")
    _ll(interface, "Open", "NTSTATUS",
        [FS, "PWSTR", "UINT32", "UINT32", "PVOID *", "FSP_FSCTL_FILE_INFO *"], "ll_open")
    _ll(interface, "Overwrite", "NTSTATUS",
        [FS, "PVOID", "UINT32", "BOOLEAN", "UINT64", "FSP_FSCTL_FILE_INFO *"], "ll_overwrite")
    _ll(interface, "Cleanup", "VOID", [FS, "PVOID", "PWSTR", "ULONG"], "ll_cleanup")
    _ll(interface, "Close", "VOID", [FS, "PVOID"], "ll_close")
    _ll(interface, "Read", "NTSTATUS", [FS, "PVOID", "PVOID", "UINT64", "ULONG", "PULONG"], "ll_read")
    _ll(interface, "Write", "NTSTATUS",
        [FS, "PVOID", "PVOID", "UINT64", "ULONG", "BOOLEAN", "BOOLEAN", "PULONG",
         "FSP_FSCTL_FILE_INFO *"], "ll_write")
    _ll(interface, "Flush", "NTSTATUS", [FS, "PVOID", "FSP_FSCTL_FILE_INFO *"], "ll_flush")
    _ll(interface, "GetFileInfo", "NTSTATUS", [FS, "PVOID", "FSP_FSCTL_FILE_INFO *"], "ll_get_file_info")
    _ll(interface, "SetBasicInfo", "NTSTATUS",
        [FS, "PVOID", "UINT32", "UINT64", "UINT64", "UINT64", "UINT64", "FSP_FSCTL_FILE_INFO *"],
        "ll_set_basic_info")
    _ll(interface, "SetFileSize", "NTSTATUS", [FS, "PVOID", "UINT64", "BOOLEAN", "FSP_FSCTL_FILE_INFO *"],
        "ll_set_file_size")
    _ll(interface, "CanDelete", "NTSTATUS", [FS, "PVOID", "PWSTR"], "ll_can_delete")
    _ll(interface, "Rename", "NTSTATUS", [FS, "PVOID", "PWSTR", "PWSTR", "BOOLEAN"], "ll_rename")
    _ll(interface, "GetSecurity", "NTSTATUS", [FS, "PVOID", "PSECURITY_DESCRIPTOR", "SIZE_T *"],
        "ll_get_security")
    _ll(interface, "SetSecurity", "NTSTATUS", [FS, "PVOID", "SECURITY_INFORMATION", "PSECURITY_DESCRIPTOR"],
        "ll_set_security")
    _ll(interface, "ReadDirectory", "NTSTATUS", [FS, "PVOID", "PWSTR", "PWSTR", "PVOID", "ULONG", "PULONG"],
        "ll_read_directory")
    _ll(interface, "ResolveReparsePoints", "NTSTATUS",
        [FS, "PWSTR", "UINT32", "BOOLEAN", "PIO_STATUS_BLOCK", "PVOID", "PSIZE_T"],
        "ll_resolve_reparse_points")
    _ll(interface, "GetReparsePoint", "NTSTATUS", [FS, "PVOID", "PWSTR", "PVOID", "PSIZE_T"],
        "ll_get_reparse_point")
    _ll(interface, "SetReparsePoint", "NTSTATUS", [FS, "PVOID", "PWSTR", "PVOID", "SIZE_T"],
        "ll_set_reparse_point")
    _ll(interface, "DeleteReparsePoint", "NTSTATUS", [FS, "PVOID", "PWSTR", "PVOID", "SIZE_T"],
        "ll_delete_reparse_point")
    _ll(interface, "GetStreamInfo", "NTSTATUS", [FS, "PVOID", "PVOID", "ULONG", "PULONG"],
        "ll_get_stream_info")
    _ll(interface, "GetDirInfoByName", "NTSTATUS", [FS, "PVOID", "PWSTR", "FSP_FSCTL_DIR_INFO *"],
        "ll_get_dir_info_by_name")
    _ll(interface, "Control", "NTSTATUS",
        [FS, "PVOID", "UINT32", "PVOID", "ULONG", "PVOID", "ULONG", "PULONG"], "ll_control")

    if set_delete_available:
        _ll(interface, "SetDelete", "NTSTATUS", [FS, "PVOID", "PWSTR", "BOOLEAN"], "ll_set_delete")

    return interface
