# -*- coding: utf-8 -*-
"""网盘适配器基类与工厂。

挂载引擎（cloud_fs）只依赖本模块定义的鸭子接口，新增网盘只需实现这些方法：
    list_dir / get_download_url / download_range / create_folder /
    create_upload_task / get_upload_urls / complete_upload /
    rename / batch_move / trash / quota / part_size_for
"""
from yun139_client import Yun139Error  # 统一异常类型（cloud_fs 依赖它做错误匹配）

PROVIDER_139 = "139"
PROVIDER_QUARK = "quark"
PROVIDER_BAIDU = "baidu"

PROVIDER_NAMES = {
    PROVIDER_139: "移动云盘",
    PROVIDER_QUARK: "夸克网盘",
    PROVIDER_BAIDU: "百度网盘",
}


class CloudProvider:
    """网盘适配器基类（鸭子接口，子类按需覆盖）。"""

    kind = ""
    display_name = ""
    account = ""

    # ---- 目录 ----
    def list_dir(self, parent_id):
        raise NotImplementedError

    def create_folder(self, parent_id, name):
        raise NotImplementedError

    # ---- 下载 ----
    def get_download_url(self, file_id):
        raise NotImplementedError

    def download_range(self, url, start, length, timeout=60):
        raise NotImplementedError

    # ---- 上传 ----
    def part_size_for(self, size):
        """上传分片大小（云端任务若在 create 响应给出 partSize，会以云端为准）。"""
        return 100 * 1024 * 1024

    def create_upload_task(self, parent_id, name, size, hashes, part_infos):
        """创建上传任务。hashes={"sha256","md5","sha1"}（大写/小写依各网盘约定）。

        返回 (data, exist)；data 至少含 fileId/uploadId，可含 partSize。
        """
        raise NotImplementedError

    def get_upload_urls(self, file_id, upload_id, part_infos):
        """返回 [{partNumber, uploadUrl, headers?}]。"""
        raise NotImplementedError

    def complete_upload(self, file_id, upload_id, hashes):
        raise NotImplementedError

    # ---- 管理 ----
    def rename(self, file_id, new_name):
        raise NotImplementedError

    def batch_move(self, file_ids, to_parent_id):
        raise NotImplementedError

    def trash(self, file_ids):
        raise NotImplementedError

    def quota(self):
        return {}
