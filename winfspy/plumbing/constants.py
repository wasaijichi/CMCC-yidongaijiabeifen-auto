"""WinFsp 相关常量与 FSP_FSCTL_VOLUME_PARAMS 构造（替代原 C 辅助函数）。

原 winfspy 通过 CFFI API 模式编译 C 辅助函数来设置位域；本文件改为纯 Python
实现，配合 ABI 模式（dlopen）使用。
"""

# --- 原 set_source 里暴露的 #define 常量 ---
WFSPY_SECURITY_DESCRIPTOR_REVISION = 1          # SECURITY_DESCRIPTOR_REVISION
WFSPY_STRING_SECURITY_DESCRIPTOR_REVISION = 1   # SDDL_REVISION_1

WFSPY_FSP_FSCTL_DRIVER_NAME = "WinFsp"
WFSPY_FSP_FSCTL_DISK_DEVICE_NAME = "WinFsp.Disk"
WFSPY_FSP_FSCTL_NET_DEVICE_NAME = "WinFsp.Net"
WFSPY_FSP_FSCTL_MUP_DEVICE_NAME = "WinFsp.Mup"

WFSPY_FILE_DIRECTORY_FILE = 0x00000001
WFSPY_FILE_WRITE_THROUGH = 0x00000002
WFSPY_FILE_SEQUENTIAL_ONLY = 0x00000004
WFSPY_FILE_RANDOM_ACCESS = 0x00000800
WFSPY_FILE_NO_INTERMEDIATE_BUFFERING = 0x00000008
WFSPY_FILE_SYNCHRONOUS_IO_ALERT = 0x00000010
WFSPY_FILE_SYNCHRONOUS_IO_NONALERT = 0x00000020
WFSPY_FILE_COMPLETE_IF_OPLOCKED = 0x00000100
WFSPY_FILE_NO_EA_KNOWLEDGE = 0x00000200
WFSPY_FILE_CREATE_TREE_CONNECTION = 0x00000400
WFSPY_FILE_DELETE_ON_CLOSE = 0x00001000
WFSPY_FILE_OPEN_BY_FILE_ID = 0x00002000
WFSPY_FILE_OPEN_FOR_BACKUP_INTENT = 0x00004000
WFSPY_FILE_OPEN_REQUIRING_OPLOCK = 0x00008000
WFSPY_FILE_RESERVE_OPFILTER = 0x00100000
WFSPY_FILE_OPEN_REPARSE_POINT = 0x00200000
WFSPY_FILE_NON_DIRECTORY_FILE = 0x00000040

WFSPY_FILE_ATTRIBUTE_INVALID_FILE_ATTRIBUTES = 0xFFFFFFFF

WFSPY_OWNER_SECURITY_INFORMATION = 0x00000001
WFSPY_GROUP_SECURITY_INFORMATION = 0x00000002
WFSPY_DACL_SECURITY_INFORMATION = 0x00000004
WFSPY_SACL_SECURITY_INFORMATION = 0x00000008

# FSP_FSCTL_VOLUME_PARAMS::Flags（V0 位域合并后的 UINT32，低位在前）
VP_CASE_SENSITIVE_SEARCH = 1 << 0
VP_CASE_PRESERVED_NAMES = 1 << 1
VP_UNICODE_ON_DISK = 1 << 2
VP_PERSISTENT_ACLS = 1 << 3
VP_REPARSE_POINTS = 1 << 4
VP_REPARSE_POINTS_ACCESS_CHECK = 1 << 5
VP_NAMED_STREAMS = 1 << 6
VP_HARD_LINKS = 1 << 7
VP_EXTENDED_ATTRIBUTES = 1 << 8
VP_READ_ONLY_VOLUME = 1 << 9
VP_POST_CLEANUP_WHEN_MODIFIED_ONLY = 1 << 10
VP_PASS_QUERY_DIRECTORY_PATTERN = 1 << 11
VP_ALWAYS_USE_DOUBLE_BUFFERING = 1 << 12
VP_PASS_QUERY_DIRECTORY_FILE_NAME = 1 << 13
VP_FLUSH_AND_PURGE_ON_CLEANUP = 1 << 14
VP_DEVICE_CONTROL = 1 << 15
VP_UM_FILE_CONTEXT_IS_USER_CONTEXT2 = 1 << 16
VP_UM_FILE_CONTEXT_IS_FULL_CONTEXT = 1 << 17
VP_UM_NO_REPARSE_POINTS_DIR_CHECK = 1 << 18
VP_ALLOW_OPEN_IN_KERNEL_MODE = 1 << 24
VP_CASE_PRESERVED_EXTENDED_ATTRIBUTES = 1 << 25
VP_WSL_FEATURES = 1 << 26
VP_DIRECTORY_MARKER_AS_NEXT_OFFSET = 1 << 27
VP_REJECT_IRP_PRIOR_TO_TRANSACT0 = 1 << 28
VP_SUPPORTS_POSIX_UNLINK_RENAME = 1 << 29
VP_POST_DISPOSITION_WHEN_NECESSARY_ONLY = 1 << 30

# FSP_FSCTL_VOLUME_PARAMS::V1Flags
VP_VOLUME_INFO_TIMEOUT_VALID = 1 << 0
VP_DIR_INFO_TIMEOUT_VALID = 1 << 1
VP_SECURITY_TIMEOUT_VALID = 1 << 2
VP_STREAM_INFO_TIMEOUT_VALID = 1 << 3
VP_EA_TIMEOUT_VALID = 1 << 4

FSP_FSCTL_VOLUME_PARAMS_SIZE = 504  # WinFsp 2.x 静态断言值


def configure_volume_params(ffi, vp, **kwargs):
    """按 winfspy _volume_params_factory 的参数填充 FSP_FSCTL_VOLUME_PARAMS*。

    位域被合并写入 Flags / V1Flags 两个 UINT32。ffi 由调用方传入（避免循环依赖）。
    """
    g = kwargs.get

    vp.Version = FSP_FSCTL_VOLUME_PARAMS_SIZE
    vp.SectorSize = g("sector_size", 0)
    vp.SectorsPerAllocationUnit = g("sectors_per_allocation_unit", 0)
    vp.MaxComponentLength = g("max_component_length", 0)
    vp.VolumeCreationTime = g("volume_creation_time", 0)
    vp.VolumeSerialNumber = g("volume_serial_number", 0)
    vp.TransactTimeout = g("transact_timeout", 0)
    vp.IrpTimeout = g("irp_timeout", 0)
    vp.IrpCapacity = g("irp_capacity", 0)
    vp.FileInfoTimeout = g("file_info_timeout", 0)

    flags = 0
    if g("case_sensitive_search", 0):
        flags |= VP_CASE_SENSITIVE_SEARCH
    if g("case_preserved_names", 0):
        flags |= VP_CASE_PRESERVED_NAMES
    if g("unicode_on_disk", 0):
        flags |= VP_UNICODE_ON_DISK
    if g("persistent_acls", 0):
        flags |= VP_PERSISTENT_ACLS
    if g("reparse_points", 0):
        flags |= VP_REPARSE_POINTS
    if g("reparse_points_access_check", 0):
        flags |= VP_REPARSE_POINTS_ACCESS_CHECK
    if g("named_streams", 0):
        flags |= VP_NAMED_STREAMS
    if g("hard_links", 0):
        flags |= VP_HARD_LINKS
    if g("extended_attributes", 0):
        flags |= VP_EXTENDED_ATTRIBUTES
    if g("read_only_volume", 0):
        flags |= VP_READ_ONLY_VOLUME
    if g("post_cleanup_when_modified_only", 0):
        flags |= VP_POST_CLEANUP_WHEN_MODIFIED_ONLY
    if g("pass_query_directory_pattern", 0):
        flags |= VP_PASS_QUERY_DIRECTORY_PATTERN
    if g("always_use_double_buffering", 0):
        flags |= VP_ALWAYS_USE_DOUBLE_BUFFERING
    if g("pass_query_directory_file_name", 0):
        flags |= VP_PASS_QUERY_DIRECTORY_FILE_NAME
    if g("flush_and_purge_on_cleanup", 0):
        flags |= VP_FLUSH_AND_PURGE_ON_CLEANUP
    if g("device_control", 0):
        flags |= VP_DEVICE_CONTROL
    if g("um_file_context_is_user_context2", 0):
        flags |= VP_UM_FILE_CONTEXT_IS_USER_CONTEXT2
    if g("um_file_context_is_full_context", 0):
        flags |= VP_UM_FILE_CONTEXT_IS_FULL_CONTEXT
    if g("allow_open_in_kernel_mode", 0):
        flags |= VP_ALLOW_OPEN_IN_KERNEL_MODE
    if g("case_preserved_extended_attributes", 0):
        flags |= VP_CASE_PRESERVED_EXTENDED_ATTRIBUTES
    if g("wsl_features", 0):
        flags |= VP_WSL_FEATURES
    if g("directory_marker_as_next_offset", 0):
        flags |= VP_DIRECTORY_MARKER_AS_NEXT_OFFSET
    if g("reject_irp_prior_to_transact0", 0):
        flags |= VP_REJECT_IRP_PRIOR_TO_TRANSACT0
    if g("supports_posix_unlink_rename", 0):
        flags |= VP_SUPPORTS_POSIX_UNLINK_RENAME
    if g("post_disposition_when_necessary_only", 0):
        flags |= VP_POST_DISPOSITION_WHEN_NECESSARY_ONLY
    vp.Flags = flags

    # Prefix/FileSystemName 是定长 WCHAR 数组字段，按 UTF-16-LE 字节覆盖
    prefix_bytes = (g("prefix", "") or "").encode("utf-16-le")[: 192 * 2]
    fsname_bytes = (g("file_system_name", "") or "").encode("utf-16-le")[: 16 * 2]
    ffi.memmove(vp.Prefix, prefix_bytes, len(prefix_bytes))
    ffi.memmove(vp.FileSystemName, fsname_bytes, len(fsname_bytes))

    v1flags = 0
    if g("volume_info_timeout_valid", 0):
        v1flags |= VP_VOLUME_INFO_TIMEOUT_VALID
    if g("dir_info_timeout_valid", 0):
        v1flags |= VP_DIR_INFO_TIMEOUT_VALID
    if g("security_timeout_valid", 0):
        v1flags |= VP_SECURITY_TIMEOUT_VALID
    if g("stream_info_timeout_valid", 0):
        v1flags |= VP_STREAM_INFO_TIMEOUT_VALID
    vp.V1Flags = v1flags

    vp.VolumeInfoTimeout = g("volume_info_timeout", 0)
    vp.DirInfoTimeout = g("dir_info_timeout", 0)
    vp.SecurityTimeout = g("security_timeout", 0)
    vp.StreamInfoTimeout = g("stream_info_timeout", 0)
