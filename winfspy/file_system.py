import os
import time
import errno
import logging
import threading

from .plumbing import ffi, lib, constants, cook_ntstatus, nt_success, file_system_interface_trampoline_factory, register_fs, unregister_fs
from .plumbing import WinFSPyError, FileSystemAlreadyStarted, FileSystemNotStarted
from .operations import BaseFileSystemOperations

log = logging.getLogger(__name__)

# 挂载可达性探测的总时限（秒）。os.stat 会同步等待 WinFsp 回调返回，而回调可能
# 阻塞在网络请求上；没有硬时限就会让「挂载中…」永不返回，此时盘符已对系统可见，
# 还会把资源管理器、任务管理器的盘符枚举一起拖死。
DEFAULT_MOUNT_TIMEOUT = 12.0
# 停止派发线程的时限（秒）。回调卡在网络时 StopDispatcher 可能长时间不返回。
STOP_DISPATCHER_TIMEOUT = 5.0


def _bounded(fn, timeout):
    """在守护线程里执行 ``fn``，最多等待 ``timeout`` 秒。

    返回 ``(finished, box)``；``box`` 内含 ``"value"`` 或 ``"error"``。
    超时时返回 ``(False, {})``，调用方不应继续等待那个线程（它可能永久阻塞）。
    """
    box = {}
    done = threading.Event()

    def runner():
        try:
            box["value"] = fn()
        except BaseException as exc:  # noqa: BLE001 —— 原样带回给调用方判断
            box["error"] = exc
        finally:
            done.set()

    threading.Thread(target=runner, name="winfspy-bounded", daemon=True).start()
    return done.wait(timeout), box


def _volume_params_factory(
    sector_size=0,
    sectors_per_allocation_unit=0,
    max_component_length=0,
    volume_creation_time=0,
    volume_serial_number=0,
    transact_timeout=0,
    irp_timeout=0,
    irp_capacity=0,
    file_info_timeout=0,
    case_sensitive_search=0,
    case_preserved_names=0,
    unicode_on_disk=0,
    persistent_acls=0,
    reparse_points=0,
    reparse_points_access_check=0,
    named_streams=0,
    hard_links=0,
    extended_attributes=0,
    read_only_volume=0,
    post_cleanup_when_modified_only=0,
    pass_query_directory_pattern=0,
    always_use_double_buffering=0,
    pass_query_directory_file_name=0,
    flush_and_purge_on_cleanup=0,
    device_control=0,
    um_file_context_is_user_context2=0,
    um_file_context_is_full_context=0,
    um_reserved_flags=0,
    allow_open_in_kernel_mode=0,
    case_preserved_extended_attributes=0,
    wsl_features=0,
    directory_marker_as_next_offset=0,
    reject_irp_prior_to_transact0=0,
    km_reserved_flags=0,
    prefix="",
    file_system_name="",
    volume_info_timeout_valid=0,
    dir_info_timeout_valid=0,
    security_timeout_valid=0,
    stream_info_timeout_valid=0,
    km_additional_reserved_flags=0,
    volume_info_timeout=0,
    dir_info_timeout=0,
    security_timeout=0,
    stream_info_timeout=0,
    supports_posix_unlink_rename=0,
    post_disposition_when_necessary_only=0,
):
    volume_params = ffi.new("FSP_FSCTL_VOLUME_PARAMS*")
    constants.configure_volume_params(ffi, volume_params, **locals())
    return volume_params


class FileSystem:
    def __init__(self, mountpoint, operations, debug=False, dispatcher_count=0,
                 mount_timeout=DEFAULT_MOUNT_TIMEOUT, **volume_params):
        self.started = False
        if not isinstance(operations, BaseFileSystemOperations):
            raise ValueError(f"`operations` must be a `BaseFileSystemOperations` instance.")

        self.debug = debug
        self.dispatcher_count = max(0, int(dispatcher_count))
        self.mount_timeout = float(mount_timeout)
        self.volume_params = volume_params
        self.mountpoint = mountpoint
        self.operations = operations
        self._apply_volume_params()
        self._create_file_system()

    def _apply_volume_params(self):
        # The `pass_query_directory_pattern` mode is not supported at the moment
        if self.volume_params.get("pass_query_directory_pattern", False):
            raise ValueError(
                "The `pass_query_directory_pattern` mode is not supported at the moment"
            )

        # Enable `pass_query_directory_file_name` by default if `get_dir_info_by_name` is available
        get_dir_info_by_name_available = (
            type(self.operations).get_dir_info_by_name
            is not BaseFileSystemOperations.get_dir_info_by_name
        )
        if (
            get_dir_info_by_name_available
            and "pass_query_directory_file_name" not in self.volume_params
        ):
            self.volume_params["pass_query_directory_file_name"] = True

        self._volume_params = _volume_params_factory(**self.volume_params)
        set_delete_available = (
            type(self.operations).set_delete is not BaseFileSystemOperations.set_delete
        )
        self._file_system_interface = file_system_interface_trampoline_factory(
            set_delete_available=set_delete_available
        )
        self._file_system_ptr = ffi.new("FSP_FILE_SYSTEM**")

    def _create_file_system(self):
        # Network drive if prefix is provided
        if self.volume_params.get("prefix"):
            device_name = constants.WFSPY_FSP_FSCTL_NET_DEVICE_NAME
        else:
            device_name = constants.WFSPY_FSP_FSCTL_DISK_DEVICE_NAME

        self._device_path_wstr = _as_wstr(ffi, device_name)
        result = lib.FspFileSystemCreate(
            self._device_path_wstr,
            self._volume_params,
            self._file_system_interface,
            self._file_system_ptr,
        )
        if not nt_success(result):
            raise WinFSPyError(f"Cannot create file system: {cook_ntstatus(result).name}")

        # ABI 模式：FSP_FILE_SYSTEM incomplete，用全局映射表代替 UserContext
        register_fs(self._file_system_ptr[0], self.operations)
        self._fs_registered = True

        if self.debug:
            lib.FspFileSystemSetDebugLogF(self._file_system_ptr[0], 0xFFFFFFFF)

    def start(self):
        if self.started:
            raise FileSystemAlreadyStarted()
        self.started = True

        self._mountpoint_wstr = _as_wstr(ffi, self.mountpoint)
        result = lib.FspFileSystemSetMountPoint(self._file_system_ptr[0], self._mountpoint_wstr)
        if not nt_success(result):
            self.started = False
            raise WinFSPyError(f"Cannot mount file system: {cook_ntstatus(result).name}")
        result = lib.FspFileSystemStartDispatcher(self._file_system_ptr[0], self.dispatcher_count)
        if not nt_success(result):
            self._release()
            raise WinFSPyError(f"Cannot start file system dispatcher: {cook_ntstatus(result).name}")
        # Since winfsp 1.12.22301 (2022-2), the file system might not be reachable as soon as the dispatcher is started.
        self._wait_reachable()

    def _wait_reachable(self):
        """确认挂载点真的可访问，超过 ``mount_timeout`` 立刻回滚。

        失败一律回滚（摘除挂载点 + 停派发线程），保证不留下「系统看得见、
        但一访问就卡住」的残废卷。
        """
        attempts = 10
        delay = 0.05  # seconds

        def probe():
            last_error = None
            for i in range(attempts):
                try:
                    os.stat(self.mountpoint)
                    return
                except OSError as e:
                    last_error = e
                    if e.errno == errno.EINVAL and getattr(e, "winerror", None) in (995, 1005):
                        time.sleep(delay)
                        continue
                    if i == attempts - 1:
                        raise
                    time.sleep(delay)
            if last_error is not None:
                raise last_error

        finished, box = _bounded(probe, self.mount_timeout)
        if not finished:
            self._release()
            raise WinFSPyError(
                f"挂载点 {self.mountpoint} 在 {self.mount_timeout:.0f} 秒内无响应，"
                f"已自动回滚（未保留盘符，可重试或检查网络）"
            )
        if "error" in box:
            error = box["error"]
            self._release()
            raise WinFSPyError(f"挂载点 {self.mountpoint} 无法访问：{error}")

    def restart(self, **volume_params):
        self.stop()
        self.volume_params.update(volume_params)
        self._apply_volume_params()
        self._create_file_system()
        self.start()

    def stop(self):
        if not self.started:
            raise FileSystemNotStarted()
        return self._release()

    def _release(self):
        """摘除挂载点并释放资源，返回派发线程是否已成功停止。

        顺序很重要：先 RemoveMountPoint 让盘符立刻从系统消失（纯内核操作，
        不受阻塞回调影响），再停派发线程。停派发线程可能因回调卡在网络而超时，
        此时宁可不调 FspFileSystemDelete（避免释放仍在被使用的结构体），
        只泄漏少量内存，也不让进程/系统继续卡住。
        """
        self.started = False
        pointer = self._file_system_ptr[0]
        try:
            lib.FspFileSystemRemoveMountPoint(pointer)
        except Exception as exc:  # noqa: BLE001
            log.warning("RemoveMountPoint failed for %s: %s", self.mountpoint, exc)

        finished, box = _bounded(
            lambda: lib.FspFileSystemStopDispatcher(pointer), STOP_DISPATCHER_TIMEOUT
        )
        if not finished:
            log.error("停止派发线程超时（%.0fs），盘符已摘除但资源未释放：%s",
                      STOP_DISPATCHER_TIMEOUT, self.mountpoint)
            return False
        if "error" in box:
            log.warning("StopDispatcher error for %s: %s", self.mountpoint, box["error"])
        if getattr(self, "_fs_registered", False):
            unregister_fs(pointer)
            self._fs_registered = False
        try:
            lib.FspFileSystemDelete(pointer)
        except Exception as exc:  # noqa: BLE001
            log.warning("FspFileSystemDelete failed for %s: %s", self.mountpoint, exc)
            return False
        return True


def _as_wstr(ffi, text):
    """把 Python 字符串转成可传给 C 的 PWSTR（保持存活需由调用方持引用）。"""
    holder = ffi.new("wchar_t[]", text)
    _as_wstr._keepalive.append(holder)
    return holder
_as_wstr._keepalive = []
