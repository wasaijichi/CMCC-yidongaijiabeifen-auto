from .status import NTSTATUS


class WinFSPyError(Exception):
    pass


class FileSystemAlreadyStarted(WinFSPyError):
    pass


class FileSystemNotStarted(WinFSPyError):
    pass


class NTStatusError(WinFSPyError):
    @property
    def value(self):
        return self.args[0]


class NTStatusObjectNameNotFound(NTStatusError):
    value = NTSTATUS.STATUS_OBJECT_NAME_NOT_FOUND


class NTStatusObjectNameCollision(NTStatusError):
    value = NTSTATUS.STATUS_OBJECT_NAME_COLLISION


class NTStatusAccessDenied(NTStatusError):
    value = NTSTATUS.STATUS_ACCESS_DENIED


class NTStatusNotADirectory(NTStatusError):
    value = NTSTATUS.STATUS_NOT_A_DIRECTORY


class NTStatusEndOfFile(NTStatusError):
    value = NTSTATUS.STATUS_END_OF_FILE


class NTStatusDirectoryNotEmpty(NTStatusError):
    value = NTSTATUS.STATUS_DIRECTORY_NOT_EMPTY


class NTStatusMediaWriteProtected(NTStatusError):
    value = NTSTATUS.STATUS_MEDIA_WRITE_PROTECTED


class NTStatusDiskFull(NTStatusError):
    """本地磁盘（暂存镜像盘）空间不足。

    以前这种情况会漏成 STATUS_UNEXPECTED_IO_ERROR，资源管理器只报「I/O 错误」，
    用户根本看不出是盘满；单独一个状态，Windows 会明确弹「磁盘空间不足」。
    """

    value = NTSTATUS.STATUS_DISK_FULL
