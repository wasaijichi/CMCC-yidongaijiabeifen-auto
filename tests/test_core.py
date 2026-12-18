# -*- coding: utf-8 -*-
"""核心引擎自动化单元测试（纯内存离线桩：直传、崩溃恢复续传、一秒不漏精确差集）。"""
import base64
import hashlib
import json
import os
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import camera_backup
import direct_transfer
import token_store
import ydkj_core
import yun139_client


class _FakeResponse:
    def __init__(self, status_code: int, body: bytes = b"", headers: dict | None = None):
        self.status_code = status_code
        self._body = body
        self.headers = dict(headers or {})
        self.closed = False

    def iter_content(self, chunk_size: int = 512 * 1024):
        pos = 0
        while pos < len(self._body):
            yield self._body[pos : pos + chunk_size]
            pos += chunk_size

    def close(self):
        self.closed = True


class _FakeHttpTransport:
    """进程内 HTTP 传输桩：完整验证 _FileSlice 流式 PUT、断点续传跳过已完成分片、Range 断点 GET。"""

    def __init__(self):
        self.puts: dict[str, bytes] = {}
        self.put_calls: list[str] = []
        self.fail_on_url_substr: str = ""
        self.download_blobs: dict[str, bytes] = {}
        self.last_get_headers: dict[str, dict] = {}

    def make_session(self):
        transport = self

        class _Sess:
            trust_env = False
            headers = {}

            def mount(self, *_a, **_kw):
                return None

            def post(self, *_a, **_kw):
                raise NotImplementedError

            def put(self, url, data=None, timeout=None, headers=None):
                transport.put_calls.append(url)
                if transport.fail_on_url_substr and transport.fail_on_url_substr in url:
                    raise RuntimeError("模拟软件崩溃/断网中断")
                chunks = []
                while True:
                    b = data.read(8192)
                    if not b:
                        break
                    chunks.append(b)
                raw = b"".join(chunks)
                transport.puts[url] = raw
                etag = f'"{hashlib.md5(raw).hexdigest()}"'
                return _FakeResponse(200, b"", {"ETag": etag})

            def get(self, url, headers=None, timeout=None, stream=True):
                transport.last_get_headers[url] = dict(headers or {})
                blob = transport.download_blobs.get(url)
                if blob is None:
                    return _FakeResponse(404)
                rng = (headers or {}).get("Range")
                if rng and rng.startswith("bytes="):
                    spec = rng[6:].split("-", 1)
                    start = int(spec[0]) if spec[0] else 0
                    end = int(spec[1]) if spec[1] else len(blob) - 1
                    chunk = blob[start : end + 1]
                    return _FakeResponse(
                        206,
                        chunk,
                        {
                            "Content-Range": f"bytes {start}-{end}/{len(blob)}",
                            "Content-Length": str(len(chunk)),
                        },
                    )
                return _FakeResponse(200, blob, {"Content-Length": str(len(blob))})

        return _Sess()


class _FakeYun139Client:
    kind = "139"
    display_name = "移动云盘"
    supports_part_resume = True

    def __init__(self, part_size: int = 64 * 1024):
        self.account = "13800138000"
        self._part_size = part_size
        self._seq = 100
        self.folders: dict[str, list[dict]] = {"/": []}
        self.files_by_id: dict[str, dict] = {}
        self.rapid_hashes: set[str] = set()
        self.trashed: list[str] = []
        self.completed: list[tuple[str, str]] = []
        self._pending: dict[str, dict] = {}

    def part_size_for(self, _size: int) -> int:
        return self._part_size

    def _new_id(self, prefix: str) -> str:
        self._seq += 1
        return f"{prefix}_{self._seq}"

    def list_dir(self, parent_id: str = "/"):
        return list(self.folders.get(parent_id, []))

    def create_folder(self, parent_id: str, name: str) -> str:
        fid = self._new_id("dir")
        item = {"fileId": fid, "name": name, "type": "folder", "parentFileId": parent_id}
        self.folders.setdefault(parent_id, []).append(item)
        self.folders.setdefault(fid, [])
        return fid

    def create_upload_task(self, parent_id: str, name: str, size: int, hashes: dict, part_infos: list):
        sha = (hashes or {}).get("sha256") or ""
        fid = self._new_id("file")
        actual_name = name
        if any(it["name"] == name for it in self.folders.get(parent_id, [])):
            actual_name = name + "_dup"
        if sha in self.rapid_hashes:
            item = {"fileId": fid, "name": actual_name, "type": "file", "size": size, "parentFileId": parent_id}
            self.folders.setdefault(parent_id, []).append(item)
            self.files_by_id[fid] = item
            return {"fileId": fid, "uploadId": "", "exist": True}, True
        uid = self._new_id("up")
        self._pending[uid] = {"fileId": fid, "parentId": parent_id, "name": actual_name, "size": size}
        return {"fileId": fid, "uploadId": uid, "exist": False, "partInfos": []}, False

    def get_upload_urls(self, file_id: str, upload_id: str, part_infos: list):
        return [
            {"partNumber": pi["partNumber"], "uploadUrl": f"https://mock.yun139.test/put/{upload_id}/{pi['partNumber']}"}
            for pi in part_infos
        ]

    def complete_upload(self, file_id: str, upload_id: str, hashes: dict, etags=None):
        info = self._pending.pop(upload_id)
        item = {
            "fileId": file_id,
            "name": info["name"],
            "type": "file",
            "size": info["size"],
            "parentFileId": info["parentId"],
        }
        self.folders.setdefault(info["parentId"], []).append(item)
        self.files_by_id[file_id] = item
        self.completed.append((file_id, upload_id))

    def rename(self, file_id: str, new_name: str):
        self.files_by_id[file_id]["name"] = new_name

    def trash(self, file_ids):
        for fid in file_ids:
            self.trashed.append(fid)
            for lst in self.folders.values():
                lst[:] = [it for it in lst if it.get("fileId") != fid]
            self.files_by_id.pop(fid, None)

    def get_download_url(self, file_id: str) -> str:
        return f"https://mock.yun139.test/dl/{file_id}"


class _FakeYdkjClient:
    def __init__(self):
        self.phone = "13900001111"
        self.vss_token = "vss_tok"
        self.sd_token = "sd_tok"
        self.vss_expire = int((time.time() + 86400) * 1000)
        self.token_expire = int((time.time() + 86400 * 5) * 1000)

    def logged_in(self):
        return True

    def get_devices(self, force=False):
        return [{"mac_id": "AABBCCDDEEFF", "mac_name": "客厅摄像头", "cloud_status": 1}]

    def get_playback_channels(self, mac, start, end):
        return [{"start_time": start, "end_time": start + 3600}]

    def create_playback(self, mac, start_ms, end_ms):
        return {"url": "https://mock.komect.test/fake.m3u8"}


def _load_cloud_fs_with_stubs():
    """TASK-007 测试：无 WinFsp 环境下注入最小 winfspy 桩后导入 cloud_fs。"""
    if "cloud_fs" in sys.modules:
        return sys.modules["cloud_fs"]

    class _BaseFileSystemOperations:
        def __init__(self, *a, **kw):
            pass

    class _BaseFileContext:
        def __init__(self, *a, **kw):
            pass

    class _FileSystem(_BaseFileSystemOperations):
        def __init__(self, *a, **kw):
            pass

    class _NTStatusError(Exception):
        def __init__(self, *a, **kw):
            super().__init__(*a)

    class _NTStatusObjectNameNotFound(Exception):
        pass

    class _NTStatusObjectNameCollision(Exception):
        pass

    class _NTStatusAccessDenied(Exception):
        pass

    class _NTStatusNotADirectory(Exception):
        pass

    class _NTStatusEndOfFile(Exception):
        pass

    class _NTStatusDirectoryNotEmpty(Exception):
        pass

    class _NTStatusDiskFull(Exception):
        pass

    class _SecurityDescriptor:
        @classmethod
        def from_string(cls, _s):
            return SimpleNamespace(handle=0, size=0)

    winfspy = types.ModuleType("winfspy")
    winfspy.__path__ = []
    winfspy.FileSystem = _FileSystem
    winfspy.BaseFileSystemOperations = _BaseFileSystemOperations
    winfspy.BaseFileContext = _BaseFileContext
    winfspy.FILE_ATTRIBUTE = SimpleNamespace(
        FILE_ATTRIBUTE_DIRECTORY=0x10,
        FILE_ATTRIBUTE_NORMAL=0x80,
        FILE_ATTRIBUTE_ARCHIVE=0x20,
    )
    winfspy.CREATE_FILE_CREATE_OPTIONS = SimpleNamespace(
        FILE_DIRECTORY_FILE=0x1,
        FILE_NON_DIRECTORY_FILE=0x40,
    )
    winfspy.NTStatusObjectNameNotFound = _NTStatusObjectNameNotFound
    winfspy.NTStatusObjectNameCollision = _NTStatusObjectNameCollision
    winfspy.NTStatusAccessDenied = _NTStatusAccessDenied
    winfspy.NTStatusNotADirectory = _NTStatusNotADirectory
    winfspy.NTStatusEndOfFile = _NTStatusEndOfFile
    winfspy.NTStatusDirectoryNotEmpty = _NTStatusDirectoryNotEmpty
    winfspy.NTStatusDiskFull = _NTStatusDiskFull

    plumbing = types.ModuleType("winfspy.plumbing")
    plumbing.__path__ = []
    exceptions = types.ModuleType("winfspy.plumbing.exceptions")
    exceptions.NTStatusError = _NTStatusError
    status = types.ModuleType("winfspy.plumbing.status")
    status.NTSTATUS = SimpleNamespace(STATUS_INTERNAL_ERROR=0xC0000001, STATUS_SUCCESS=0)
    win32_filetime = types.ModuleType("winfspy.plumbing.win32_filetime")
    win32_filetime.dt_to_filetime = lambda _dt: 0
    win32_filetime.filetime_now = lambda: int(time.time() * 10000000) + 116444736000000000
    win32_filetime.filetime_to_dt = lambda _ft: None
    security_descriptor = types.ModuleType("winfspy.plumbing.security_descriptor")
    security_descriptor.SecurityDescriptor = _SecurityDescriptor

    winfspy.plumbing = plumbing
    plumbing.exceptions = exceptions
    plumbing.status = status
    plumbing.win32_filetime = win32_filetime
    plumbing.security_descriptor = security_descriptor
    sys.modules["winfspy"] = winfspy
    sys.modules["winfspy.plumbing"] = plumbing
    sys.modules["winfspy.plumbing.exceptions"] = exceptions
    sys.modules["winfspy.plumbing.status"] = status
    sys.modules["winfspy.plumbing.win32_filetime"] = win32_filetime
    sys.modules["winfspy.plumbing.security_descriptor"] = security_descriptor

    import importlib
    return importlib.import_module("cloud_fs")


class CoreUnitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        token_store.configure_data_dir(self.base / "store")
        self.transport = _FakeHttpTransport()
        self._sess_patch = mock.patch("direct_transfer.requests.Session", side_effect=self.transport.make_session)
        self._sess_patch.start()
        self.client = _FakeYun139Client(part_size=64 * 1024)
        self.stats = direct_transfer.MonthlyStats(str(self.base / "stats.json"))
        self.board = direct_transfer.TransferBoard(self.stats)
        self.engine = direct_transfer.DirectTransferEngine(
            data_dir=str(self.base),
            board=self.board,
            client_getter=lambda _acc=None: self.client,
            max_workers=2,
        )

    def tearDown(self):
        self.engine.stop()
        self._sess_patch.stop()
        self.tmp.cleanup()

    def test_token_store_save_update_and_remove(self):
        # 验证未设置 CMCC_DATA_DIR 时，默认缓存数据目录严格位于软件当前目录 data/ 下，绝不跑到 AppData
        with mock.patch.dict(os.environ, {"CMCC_DATA_DIR": ""}, clear=False):
            resolved = token_store._resolve_app_dir()
            self.assertEqual(resolved.name, "data")
            self.assertEqual(resolved.parent.resolve(), Path(token_store.__file__).resolve().parent)
            self.assertNotIn("appdata", str(resolved).lower())

        token_store.save_account("13800001111", "auth_v1", {"user_domain_id": "u1"})
        accs = token_store.load_accounts(provider="139")
        self.assertIn("13800001111", accs)
        self.assertTrue(token_store.update_account_token("13800001111", "auth_v2"))
        self.assertEqual(token_store.load_accounts()["13800001111"]["authorization"], "auth_v2")
        token_store.set_drive_letter("13800001111", "N")
        self.assertEqual(token_store.get_drive_letter("13800001111"), "N")
        token_store.remove_account("13800001111")
        self.assertNotIn("13800001111", token_store.load_accounts())

    def test_direct_multipart_upload_and_rapid_and_skip_if_larger(self):
        f1 = self.base / "video_150k.mp4"
        payload = os.urandom(150 * 1024)
        f1.write_bytes(payload)

        res = self.engine.upload_file_sync(
            local_path=str(f1),
            cloud_dir_path="/摄像头回放/客厅摄像头/2026-12-12",
            cloud_name="0800-0830.mp4",
            scope="backup",
            overwrite_mode="skip_if_larger",
        )
        self.assertFalse(res["rapid"])
        self.assertFalse(res["skipped"])
        self.assertEqual(len(self.transport.puts), 3)
        rebuilt = b"".join(self.transport.puts[k] for k in sorted(self.transport.puts.keys()))
        self.assertEqual(rebuilt, payload)

        # 小文件不覆盖更大云端文件
        f_small = self.base / "video_small.mp4"
        f_small.write_bytes(b"x" * (40 * 1024))
        res_skip = self.engine.upload_file_sync(
            local_path=str(f_small),
            cloud_dir_path="/摄像头回放/客厅摄像头/2026-12-12",
            cloud_name="0800-0830.mp4",
            scope="backup",
            overwrite_mode="skip_if_larger",
        )
        self.assertTrue(res_skip["skipped"])

        # 更大文件覆盖旧文件
        f_big = self.base / "video_big.mp4"
        f_big.write_bytes(os.urandom(200 * 1024))
        res_big = self.engine.upload_file_sync(
            local_path=str(f_big),
            cloud_dir_path="/摄像头回放/客厅摄像头/2026-12-12",
            cloud_name="0800-0830.mp4",
            scope="backup",
            overwrite_mode="skip_if_larger",
        )
        self.assertIn(res["file_id"], self.client.trashed)
        self.assertEqual(self.client.files_by_id[res_big["file_id"]]["name"], "0800-0830.mp4")

        # SHA256 秒传
        f_rapid = self.base / "rapid.bin"
        rbytes = b"rapid-upload-content" * 2048
        f_rapid.write_bytes(rbytes)
        self.client.rapid_hashes.add(hashlib.sha256(rbytes).hexdigest().upper())
        res_rapid = self.engine.upload_file_sync(str(f_rapid), "/测试秒传", scope="normal")
        self.assertTrue(res_rapid["rapid"])

    def test_crash_staging_cache_and_restart_resume_from_exact_part(self):
        """验证崩溃本地缓存与重启断点续传：第 3 片崩掉后重启只补第 3 片，落云后才删本地缓存并回写账本。"""
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_crash"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        a = int(time.mktime(time.strptime("2026-12-12 09:00:00", "%Y-%m-%d %H:%M:%S")))
        b = a + 1800
        staged = Path(self.engine.staging_dir) / f"cam__客厅摄像头__2026-12-12__0900-0930__AABBCCDDEEFF_{a}_{b}.mp4"
        payload = os.urandom(150 * 1024)  # 3 parts: 64K + 64K + 22K
        staged.write_bytes(payload)

        # 模拟传到第 3 片时崩溃/断网
        self.transport.fail_on_url_substr = "/3"
        with mock.patch("direct_transfer.time.sleep", return_value=None):
            with self.assertRaises(Exception):
                self.engine.upload_file_sync(
                    local_path=str(staged),
                    cloud_dir_path="/摄像头回放/客厅摄像头/2026-12-12",
                    cloud_name="0900-0930.mp4",
                    scope="backup",
                    overwrite_mode="skip_if_larger",
                    delete_local_on_success=True,
                    backup_meta={"job_key": f"AABBCCDDEEFF|{a}|{b}", "mac": "AABBCCDDEEFF", "start": a, "end": b, "name": "客厅摄像头", "dur": 1800, "partial": False},
                )
        # 崩溃后：本地缓存文件必须完整保留！且续传账本已记录 parts_done == [1, 2]
        self.assertTrue(staged.exists())
        pending = self.engine.journal.pending_tasks(scope="backup")
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["parts_done"], [1, 2])

        # 模拟重启：新建 engine + mgr，网络恢复，自动调用 recover_pending_tasks()
        self.engine.stop()
        self.transport.fail_on_url_substr = ""
        self.transport.put_calls.clear()
        engine2 = direct_transfer.DirectTransferEngine(
            data_dir=str(self.base),
            board=self.board,
            client_getter=lambda _acc=None: self.client,
            max_workers=1,
        )
        mgr2 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_crash"),
            yk=yk,
            transfer_engine=engine2,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        try:
            rec = engine2.recover_pending_tasks()
            self.assertEqual(rec["uploads"], 1)
            # 等待后台 worker 续传完成
            deadline = time.time() + 5.0
            while time.time() < deadline and staged.exists():
                time.sleep(0.05)
            # 确认：只补传了第 3 片（没有重传第 1/2 片）！
            self.assertEqual(len(self.transport.put_calls), 1)
            self.assertTrue(self.transport.put_calls[0].endswith("/3"))
            # 云端确认落云后：本地缓存已自动删除，归档账本已自动回写 done + cloud="ok"
            self.assertFalse(staged.exists())
            self.assertIn(f"AABBCCDDEEFF|{a}|{b}", mgr2.state["done"])
            self.assertEqual(mgr2.state["done"][f"AABBCCDDEEFF|{a}|{b}"]["cloud"], "ok")
        finally:
            engine2.stop()

    def test_zero_second_loss_exact_interval_subtraction_and_short_tail(self):
        """验证一秒不漏：精确秒级差集能抓出 5 秒空洞，且 12 秒短尾片绝不被丢弃。"""
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_zero"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        # 即使 1800 秒里已经覆盖了 1795 秒（99.7%），剩下 5 秒空洞也绝不能跳过！
        mgr.state["done"]["MAC1|1000|2795"] = {"cloud": "ok"}
        cov = {}
        gaps = mgr._uncovered_intervals("MAC1", 1000, 2800, cov, min_gap_sec=2)
        self.assertEqual(gaps, [(2795, 2800)])
        self.assertFalse(mgr._covered("MAC1", 1000, 2800, cov))

        # 12 秒真实短尾片完整下载应判定为 (True, False)，不丢弃也不误判残缺
        self.assertEqual(mgr._judge_duration(12.0, 12), (True, False))
        # 1800 秒长片只下到 900 秒应判定为 (True, True) 触发截断补拉
        self.assertEqual(mgr._judge_duration(900.0, 1800), (True, True))
        # 1800 秒长片下到 1795 秒（完整）判定为 (True, False)
        self.assertEqual(mgr._judge_duration(1795.0, 1800), (True, False))

    def test_direct_range_resumable_download(self):
        blob = os.urandom(180 * 1024)
        url = "https://mock.yun139.test/dl/file_999"
        self.transport.download_blobs[url] = blob
        dl_dir = self.base / "downloads"
        dl_dir.mkdir()
        (dl_dir / "sample.mp4.downloading").write_bytes(blob[: 50 * 1024])
        out = self.engine.download_file_sync(
            file_id="file_999", name="sample.mp4", local_dir=str(dl_dir), size=len(blob)
        )
        self.assertEqual(Path(out).read_bytes(), blob)
        self.assertEqual(self.transport.last_get_headers[url]["Range"], f"bytes={50 * 1024}-")
        self.assertFalse((dl_dir / "sample.mp4.downloading").exists())

    def test_camera_backup_direct_pipeline_verify_and_cleanup(self):
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        a = int(time.mktime(time.strptime("2026-10-01 08:00:00", "%Y-%m-%d %H:%M:%S")))
        b = a + 1800

        def fake_dl(job, idx=0):
            ts = os.path.join(mgr.tmp_dir, "fake.ts")
            Path(ts).write_bytes(b"T" * (80 * 1024))
            return ts, ""

        def fake_remux(ts, mp4):
            Path(mp4).write_bytes(b"M" * (96 * 1024))
            return mp4

        with mock.patch.object(mgr, "_download", side_effect=fake_dl), \
             mock.patch.object(mgr, "_remux_mp4", side_effect=fake_remux), \
             mock.patch.object(mgr, "_probe_video_codec", return_value=("hevc", "aac", 1796.0)):
            ok = mgr._run_job(
                {"key": f"AABBCCDDEEFF|{a}|{b}", "mac": "AABBCCDDEEFF", "start": a, "end": b, "name": "客厅摄像头"},
                idx=0,
                sync_upload=True,
            )
        self.assertTrue(ok)
        rec = mgr.state["done"][f"AABBCCDDEEFF|{a}|{b}"]
        self.assertEqual(rec["cloud"], "ok")
        self.assertEqual(os.listdir(mgr.tmp_dir), [])
        self.assertEqual(os.listdir(self.engine.staging_dir), [])

        v1 = mgr.verify_cloud(force=True)
        self.assertEqual(v1["ok"], 1)
        self.client.trash([rec["file_id"]])
        v2 = mgr.verify_cloud(force=True)
        self.assertEqual(v2["missing"], 1)
        cln = mgr.cleanup_cloud(force=True)
        self.assertEqual(cln["dirs"], 1)

    def test_bandwidth_cache_recommendation_levels(self):
        # 带宽充裕：100M 下行 / 50M 上行，2 台摄像头，崩溃容忍 24h
        r_ok = camera_backup.recommend_cache_and_concurrency(
            down_mbs=12.5, up_mbs=6.25, cameras=2, gb_per_hour_per_cam=0.45,
            slice_min=30, disk_free_gb=200.0, retain_days=3, crash_tolerance_hours=24, upload_window_hours=24,
        )
        self.assertEqual(r_ok["level"], "ok")
        self.assertGreaterEqual(r_ok["cache_max_gb"], 10)
        self.assertAlmostEqual(r_ok["produce_gb_day"], 21.6, places=1)
        self.assertEqual(r_ok["survival_left_h"], 48.0)

        # 定时上传仅开放 4 小时导致日上传能力不足 -> 应触发 danger 警告并加大缓存池推荐
        r_sched = camera_backup.recommend_cache_and_concurrency(
            down_mbs=12.5, up_mbs=1.5, cameras=4, gb_per_hour_per_cam=0.45,
            slice_min=30, disk_free_gb=500.0, retain_days=3, crash_tolerance_hours=24, upload_window_hours=4,
        )
        self.assertEqual(r_sched["level"], "danger")

        # 上行严重不足 + 磁盘空间偏紧
        r_bad = camera_backup.recommend_cache_and_concurrency(
            down_mbs=12.5, up_mbs=0.5, cameras=8, gb_per_hour_per_cam=0.45, slice_min=30, disk_free_gb=30.0
        )
        self.assertEqual(r_bad["level"], "danger")
        self.assertTrue(bool(r_bad["disk_warning"]))

    def test_upload_schedule_gate_and_estimate_day_and_rescue(self):
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_sched"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        # 测试定时上传窗口（含跨午夜 23:00 -> 07:00）
        mgr.set_config({"upload_schedule_enabled": True, "upload_start_hour": 23, "upload_end_hour": 7})
        self.assertTrue(mgr.check_backup_upload_allowed(now_hour=23)[0])
        self.assertTrue(mgr.check_backup_upload_allowed(now_hour=3)[0])
        self.assertFalse(mgr.check_backup_upload_allowed(now_hour=14)[0])
        self.assertEqual(mgr.upload_window_hours(), 8)

        # 测试单日全摄像头容量预测
        est = mgr.estimate_day("2026-12-12")
        self.assertTrue(est["ok"])
        self.assertEqual(est["total"]["devices"], 1)
        self.assertGreater(est["total"]["bytes"], 0)

        # 测试一键抢救最早 2 天录像按最老优先入队
        r = mgr.rescue_earliest_days(days=2.0)
        self.assertTrue(r["ok"])
        self.assertGreater(r["queued"], 0)
        mgr.stop()

    def test_token_replacement_and_auto_renewal_for_both_services(self):
        """验证移动爱家与移动云盘的登录态替换、401自动续期重试及落盘持久化。"""
        from ydkj_core import YdkjClient
        from yun139_client import Yun139Client, build_authorization

        # 1) 移动爱家：网页导入重置过期时间 + refresh_vss_token / refresh_sd_token 替换落盘
        state_file = str(self.base / "ydkj_state.json")
        yk = YdkjClient(state_file=state_file)
        yk.vss_expire = int((time.time() - 3600) * 1000)  # 模拟旧过期时间戳
        with mock.patch.object(
            yk,
            "third_login",
            return_value={"token": "sd_new_1", "refreshToken": "rf_1", "expireDate": int((time.time() + 86400 * 7) * 1000)},
        ):
            yk.apply_web_tokens("vss_imported_1", phone="13900001111")
        # 确认旧过期时间已被重置为未来 ~3 天
        self.assertGreater(yk.vss_expire, int((time.time() + 2.5 * 86400) * 1000))
        self.assertEqual(yk.sd_token, "sd_new_1")

        # 模拟 VSS 快到期，调用 refresh_vss_token 替换 token + refreshToken 并落盘
        yk.vss_expire = int((time.time() + 3600) * 1000)
        new_exp = int((time.time() + 3 * 86400) * 1000)
        with mock.patch("ydkj_core.web_post", return_value={"code": 0, "data": {"token": "vss_renewed_2", "refreshToken": "rf_2", "expired": new_exp}}):
            res = yk.refresh_vss_token(min_hours=18)
        self.assertIsNotNone(res)
        yk_reloaded = YdkjClient(state_file=state_file)
        self.assertEqual(yk_reloaded.vss_token, "vss_renewed_2")
        self.assertEqual(yk_reloaded.refresh_token, "rf_2")
        self.assertEqual(yk_reloaded.vss_expire, new_exp)

        # 2) 移动云盘：401 自动触发 refresh_token -> 替换内存凭证 + 回调更新 token_store + 重试成功
        exp1 = int((time.time() + 86400) * 1000)
        exp2 = int((time.time() + 30 * 86400) * 1000)
        tok1 = f"A|B|C|{exp1}|D"
        tok2 = f"A|B|C|{exp2}|NEW"
        auth1 = build_authorization("13800138000", tok1)
        token_store.save_account("13800138000", auth1)
        cli = Yun139Client(auth1, on_token_refreshed=token_store.update_account_token)
        cli._personal_host = "https://mock.yun139.test/hcy"

        class _R:
            def __init__(self, code, text="", js=None):
                self.status_code = code
                self.text = text
                self._js = js

            def json(self):
                return self._js

        calls = []

        def fake_post(url, **kwargs):
            calls.append(url)
            if "authTokenRefresh.do" in url:
                return _R(200, f"<root><token>{tok2}</token></root>")
            if len(calls) == 1:
                return _R(401, "unauthorized")
            return _R(200, "", {"code": "0000", "data": {"items": []}})

        with mock.patch.object(cli._session, "post", side_effect=fake_post):
            items = cli.list_dir("/")
        self.assertEqual(items, [])
        self.assertEqual(cli.auth_token, tok2)
        self.assertGreater(cli.token_days_left(), 29.0)
        # 确认磁盘上的 auth.json 也同步替换成了新 token
        saved = token_store.load_accounts()["13800138000"]["authorization"]
        self.assertEqual(saved, build_authorization("13800138000", tok2))

    def test_priority_oldest_first_and_unattended_upload_auto_retry_and_short_name(self):
        """验证：1) 任何时刻最早片段绝对优先；2) 短尾片带秒命名防冲突；3) 断网失败后无人值守自动退避补传成功。"""
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_rel"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        # 1) 先入新片再入旧片，出队顺序必须严格最早优先
        mgr.enqueue("MAC1", 5000, 6800, force=True, name="A")
        mgr.enqueue("MAC1", 2000, 3800, force=True, name="A")
        mgr.enqueue("MAC1", 3800, 5000, force=True, name="A")
        order = [mgr.q.get_nowait()[2]["start"] for _ in range(3)]
        self.assertEqual(order, [2000, 3800, 5000])

        # 2) 短尾片（同分钟 25 秒）应带秒命名 HHMMSS-HHMMSS.mp4 且可被孤儿正则认领
        a = int(time.mktime(time.strptime("2026-12-12 08:15:10", "%Y-%m-%d %H:%M:%S")))
        b = a + 25
        tmp_mp4 = self.base / "tail.mp4"
        tmp_mp4.write_bytes(b"Z" * 1024)
        staged_p, _sub, fname = mgr._stage_mp4_for_upload(str(tmp_mp4), "客厅", "MAC1", a, b)
        self.assertEqual(fname, "081510-081535.mp4")
        self.assertIsNotNone(self.engine._ORPHAN_RE.match(os.path.basename(staged_p)))

        # 3) 模拟临时断网导致监控直传失败 -> 无人值守自动退避补传成功并清理缓存 & 回写账本
        self.engine.RETRY_BASE_SEC = 0.1
        self.transport.fail_on_url_substr = "/1"
        meta = {"job_key": f"MAC1|{a}|{b}", "mac": "MAC1", "start": a, "end": b, "name": "客厅", "dur": 25, "partial": False}
        with mock.patch("direct_transfer.time.sleep", return_value=None):
            self.engine.enqueue_staged_backup(
                staged_path=staged_p,
                cloud_dir_path="/摄像头回放/客厅/2026-12-12",
                cloud_name=fname,
                account=self.client.account,
                backup_meta=meta,
            )
            # 等第一次失败进入自动重试队列，然后恢复网络
            time.sleep(0.15)
            self.transport.fail_on_url_substr = ""
            deadline = time.time() + 4.0
            while time.time() < deadline and os.path.exists(staged_p):
                time.sleep(0.05)
        self.assertFalse(os.path.exists(staged_p))
        self.assertIn(f"MAC1|{a}|{b}", mgr.state["done"])
        self.assertEqual(mgr.state["done"][f"MAC1|{a}|{b}"]["cloud"], "ok")

    def test_ydkj_multi_account_pool_migration_dedup_and_routing(self):
        """验证移动爱家多账号池：旧版单账号迁移、多账号聚合去重、同名摄像头自动消歧与按MAC路由。"""
        import ydkj_core

        st_file = self.base / "ydkj_pool.json"
        # 1) 写入旧版单账号格式，确认自动迁移
        st_file.write_text(
            json.dumps(
                {
                    "device_id": "dev-a",
                    "phone": "13800001111",
                    "vss_token": "vss_a",
                    "sd_token": "sd_a",
                    "vss_expire": int((time.time() + 72 * 3600) * 1000),
                    "token_expire": int((time.time() + 72 * 3600) * 1000),
                }
            ),
            encoding="utf-8",
        )
        pool = ydkj_core.YdkjAccountPool(state_file=str(st_file))
        self.assertTrue(pool.logged_in())
        self.assertEqual(pool.account_count(), 1)
        self.assertEqual(pool.phone, "13800001111")

        # 2) 添加第二个移动爱家账号，绝不覆盖第一个
        c2 = pool.create_login_client()
        c2.phone = "13900002222"
        c2.vss_token = "vss_b"
        c2.sd_token = "sd_b"
        c2.vss_expire = int((time.time() + 70 * 3600) * 1000)
        c2.token_expire = int((time.time() + 70 * 3600) * 1000)
        pool.add_or_update_client(c2)
        self.assertEqual(pool.account_count(), 2)

        # 重载验证持久化
        pool2 = ydkj_core.YdkjAccountPool(state_file=str(st_file))
        self.assertEqual(pool2.account_count(), 2)

        # 3) 两个账号各自有同名“客厅”设备，外加一台家庭共享同 MAC 设备（应自动去重）
        c_a = pool2.get_client("13800001111")
        c_b = pool2.get_client("13900002222")
        c_a.get_devices = lambda force=False: [
            {"mac_id": "MAC_AAAA1111", "mac_name": "客厅", "cloud_status": 1},
            {"mac_id": "MAC_SHARED99", "mac_name": "大门口", "cloud_status": 1},
        ]
        c_b.get_devices = lambda force=False: [
            {"mac_id": "MAC_BBBB2222", "mac_name": "客厅", "cloud_status": 1},
            {"mac_id": "MAC_SHARED99", "mac_name": "大门口", "cloud_status": 1},
        ]
        routed = []
        c_a.create_playback = lambda mac, a, b: (routed.append(("A", mac)), {"url": "http://a"})[1]
        c_b.create_playback = lambda mac, a, b: (routed.append(("B", mac)), {"url": "http://b"})[1]

        devs = pool2.get_devices(force=True)
        self.assertEqual(len(devs), 3)  # 共享设备去重后应为 3 台，而非 4 台
        pool2.create_playback("MAC_AAAA1111", 1000, 2000)
        pool2.create_playback("MAC_BBBB2222", 1000, 2000)
        self.assertEqual(routed, [("A", "MAC_AAAA1111"), ("B", "MAC_BBBB2222")])

        # 4) 验证多账号同名摄像头自动消歧，防止云端目录互相覆盖
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_multi"),
            yk=pool2,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        mgr._refresh_name_disambig(devs)
        n1 = mgr.device_name("MAC_AAAA1111", devs[0])
        n2 = mgr.device_name("MAC_BBBB2222", devs[2])
        n3 = mgr.device_name("MAC_SHARED99", devs[1])
        self.assertNotEqual(n1, n2)
        self.assertIn("1111", n1)
        self.assertIn("2222", n2)
        self.assertEqual(n3, "大门口")

        # 5) 移除第二个账号后不影响第一个
        self.assertTrue(pool2.remove_account("13900002222"))
        self.assertEqual(pool2.account_count(), 1)
        self.assertEqual(pool2.phone, "13800001111")

    def test_split_cloud_and_ydkj_live_traffic_telemetry(self):
        """验证分通道实时流量实况：移动云盘上行/下行与移动爱家拉流下行独立精确统计与60s历史队列。"""
        tid_u = self.board.begin("上传", "a.mp4", 10000)
        self.board.set_done(tid_u, 4000, delta_bytes=4000)
        tid_d = self.board.begin("下载", "b.mp4", 10000)
        self.board.set_done(tid_d, 2500, delta_bytes=2500)
        self.board.record_ydkj_down(9000)

        tf = self.board.sample_traffic_tick()
        sp = tf["speeds"]
        st = tf["stats"]
        self.assertGreater(sp["cloud_up"], 0)
        self.assertGreater(sp["cloud_down"], 0)
        self.assertGreater(sp["ydkj_down"], 0)
        self.assertEqual(st["today_up"], 4000)
        self.assertEqual(st["today_down"], 2500)
        self.assertEqual(st["today_ydkj_down"], 9000)
        self.assertEqual(st["ydkj_down"], 9000)
        self.assertEqual(len(tf["history"]), 60)
        self.assertGreater(tf["history"][-1][2], 0)

    def test_anti_cache_explosion_inflight_reserve_tmp_cap_and_orphan_cleanup(self):
        """验证防缓存爆炸三重保护：并发在途预留防超发、临时目录孤儿自动清理、已落云/损坏孤儿缓存清理。"""
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_guard"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        mgr.set_config({"cache_max_gb": 2, "min_free_gb": 1, "tmp_max_gb": 2})

        # 1) 模拟已落盘缓存 1.6GB + 在途预留 500MB -> 再尝试放行 200MB 必须熔断拦截
        with mock.patch.object(
            self.engine, "cache_summary", return_value={"staged_bytes": int(1.6 * (1 << 30)), "staged_files": 4}
        ):
            mgr._inflight_reserve[0] = int(0.5 * (1 << 30))
            ok, msg = mgr._disk_guard(extra_reserve_bytes=int(0.2 * (1 << 30)))
            self.assertFalse(ok)
            self.assertIn("在途预留", msg)
            mgr._inflight_reserve.clear()

        # 2) 临时目录中超过30分钟的孤儿 .ts 必须被清掉，而正在活跃拉流的 .ts 必须保留
        old_ts = Path(mgr.tmp_dir) / "MAC1_1000_2800.ts"
        act_ts = Path(mgr.tmp_dir) / "MAC1_3000_4800.ts"
        old_ts.write_bytes(b"O" * 4096)
        act_ts.write_bytes(b"A" * 4096)
        old_mtime = time.time() - 3600
        os.utime(old_ts, (old_mtime, old_mtime))
        os.utime(act_ts, (old_mtime, old_mtime))
        mgr.active[0] = {"mac": "MAC1", "start": 3000, "end": 4800}
        res_clean = mgr.cleanup_tmp(force=False)
        self.assertEqual(res_clean["removed"], 1)
        self.assertFalse(old_ts.exists())
        self.assertTrue(act_ts.exists())
        mgr.active.clear()

        # 3) pending_uploads 中损坏小文件(<32KB)和已落云记账的残留文件，启动恢复时必须直接清理
        bad_f = Path(self.engine.staging_dir) / "cam__客厅__2026-12-12__0800-0830__MAC1_1000_2800.mp4"
        bad_f.write_bytes(b"tiny")
        done_f = Path(self.engine.staging_dir) / "cam__客厅__2026-12-12__0830-0900__MAC1_2800_4600.mp4"
        done_f.write_bytes(b"X" * (64 * 1024))
        mgr.state["done"]["MAC1|2800|4600"] = {"cloud": "ok", "end": 4600}
        self.engine.recover_pending_tasks()
        self.assertFalse(bad_f.exists())
        self.assertFalse(done_f.exists())

    def test_probe_cameras_and_bitrate_auto_read(self):
        """TASK-005 E/G：逐台检测全部云存摄像头：历史归档 + 并发单台采样（兼容 start_time/end_time、优先白天段）、精准求和、明细完整、临时 .ts 清理与回退。"""
        yk = _FakeYdkjClient()
        yk.get_devices = lambda force=False: [
            {"mac_id": "M1", "mac_name": "客厅", "cloud_status": 1},
            {"mac_id": "M2", "mac_name": "门口", "cloud_status": 1},
            {"mac_id": "M3", "mac_name": "后院", "cloud_status": 1},
            {"mac_id": "M4", "mac_name": "无云存", "cloud_status": 0},
        ]
        day = int(time.mktime(time.strptime("2026-12-17 00:00:00", "%Y-%m-%d %H:%M:%S")))
        night_a, night_b = day + 2 * 3600, day + 2 * 3600 + 1800
        day_a, day_b = day + 10 * 3600, day + 10 * 3600 + 1800

        def fake_channels(mac, start, end):
            # 同时返回夜间段与白天段，且只使用 start_time/end_time 字段（验证字段兼容 + 优先白天）
            return [
                {"start_time": night_a, "end_time": night_b},
                {"start_time": day_a, "end_time": day_b},
            ]

        yk.get_playback_channels = fake_channels
        picked_pb = []
        orig_pb = yk.create_playback
        yk.create_playback = lambda mac, s, e: (picked_pb.append((mac, s // 1000, e // 1000)) or orig_pb(mac, s, e))

        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_probe"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        # M1 有完整含白天历史归档（>=7200s 且白天 >=1800s）；M2/M3 无历史，走并发实测
        hist_a, hist_b = day + 9 * 3600, day + 11 * 3600  # 09:00–11:00 白天 7200s
        mgr.state["done"][f"M1|{hist_a}|{hist_b}"] = {"bytes": 216 * 1024 * 1024 * 4, "cloud": "ok"}
        m2_bps = 300 * 1024.0
        m3_bps = 150 * 1024.0

        def fake_sample(mac, name="", target_secs=20):
            bps = m2_bps if mac == "M2" else m3_bps
            return bps, f"爱家云回放实测({target_secs}秒样本)", ""

        progress = []
        with mock.patch.object(mgr, "_sample_one_camera_bps", side_effect=fake_sample):
            res = mgr.probe_cameras_and_bitrate(
                sample_live=True, progress_cb=lambda d, t, n="": progress.append((d, t, n))
            )
        self.assertTrue(res["ok"])
        self.assertEqual(res["total_cameras"], 4)
        self.assertEqual(res["cloud_cameras"], 3)
        self.assertEqual(res["probed_count"], 3)
        self.assertEqual(len(res["per_camera"]), 3)
        by_mac = {x["mac"]: x for x in res["per_camera"]}
        self.assertEqual(by_mac["M1"]["source"], "历史归档实测(含白天)")
        self.assertIn("爱家云回放实测", by_mac["M2"]["source"])
        self.assertIn("爱家云回放实测", by_mac["M3"]["source"])
        self.assertAlmostEqual(by_mac["M1"]["bps"], 216 * 1024 * 1024 / 1800, delta=1.0)
        self.assertAlmostEqual(by_mac["M2"]["bps"], m2_bps, delta=1.0)
        self.assertAlmostEqual(by_mac["M3"]["bps"], m3_bps, delta=1.0)
        expect_total = sum(x["gb_per_hour"] for x in res["per_camera"])
        self.assertAlmostEqual(res["total_gb_per_hour"], round(expect_total, 2), places=2)
        self.assertAlmostEqual(res["total_gb_per_day"], round(expect_total * 24.0, 1), places=1)
        self.assertAlmostEqual(res["gb_per_hour"], round(expect_total / 3.0, 2), places=2)
        self.assertIn("爱家云回放实测", res["bitrate_source"])
        self.assertEqual(len(progress), 3)
        self.assertEqual(progress[-1][0], 3)
        self.assertEqual(progress[-1][1], 3)
        self.assertIn("M2", mgr._probed_per_bps)
        self.assertIn("M3", mgr._probed_per_bps)
        # 无历史归档时 _bitrate_estimate 复用逐台采样缓存
        mgr.state["done"].clear()
        bps_est, per_est, src_est = mgr._bitrate_estimate()
        self.assertIn("M2", per_est)
        self.assertIn("M3", per_est)
        self.assertIn("逐台", src_est)

        # 真实单台采样路径：start_time/end_time 兼容 + 优先白天段 + 临时 .ts 立即清理
        yk2 = _FakeYdkjClient()
        yk2.get_playback_channels = fake_channels
        picked2 = []
        yk2.create_playback = lambda mac, s, e: (picked2.append((mac, s // 1000, e // 1000)) or orig_pb(mac, s, e))
        mgr2 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_probe_single"),
            yk=yk2,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )

        def fake_run(cmd, **kw):
            ts = cmd[-1]
            Path(ts).write_bytes(b"T" * (7 * 200 * 1024))
            return 0, b"", b""

        local_hls2 = Path(mgr2.tmp_dir) / "mock_local.m3u8"
        local_hls2.write_text("#EXTM3U\n#EXT-X-ENDLIST\n", encoding="utf-8")
        with mock.patch.object(mgr2, "_fetch_hls_to_local", return_value=(str(local_hls2), 7.0, 0)), \
             mock.patch.object(mgr2, "_run_subprocess", side_effect=lambda cmd, **kw: fake_run(cmd, **kw)), \
             mock.patch.object(mgr2, "_probe_video_codec", return_value=("h264", "aac", 7.0)):
            bps, src, reason = mgr2._sample_one_camera_bps("M2")
        self.assertAlmostEqual(bps, 200 * 1024.0, delta=1024)
        self.assertIn("爱家云回放实测", src)
        self.assertEqual(reason, "")
        self.assertEqual(picked2 and picked2[-1][0], "M2")
        self.assertGreaterEqual(picked2[-1][1], day_a, "应优先选择白天时段（08:00-18:00）片段")
        self.assertEqual([f for f in os.listdir(mgr2.tmp_dir) if f.endswith(".ts")], [])

        # 单台采样失败回退到已测得其他摄像头均值；全部失败回退 0.45 GB/h 默认值
        mgr3 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_probe_fallback"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        mgr3.state["done"][f"M1|{hist_a}|{hist_b}"] = {"bytes": 216 * 1024 * 1024 * 4, "cloud": "ok"}
        with mock.patch.object(mgr3, "_sample_one_camera_bps", return_value=(0.0, "", "")):
            r_fb = mgr3.probe_cameras_and_bitrate(sample_live=True)
        self.assertTrue(r_fb["ok"])
        self.assertEqual(r_fb["probed_count"], 1)
        fb = {x["mac"]: x for x in r_fb["per_camera"]}
        self.assertEqual(fb["M2"]["source"], "回退均值估算")
        self.assertAlmostEqual(fb["M2"]["bps"], fb["M1"]["bps"], delta=2.0)

        mgr4 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_probe_default"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        with mock.patch.object(mgr4, "_sample_one_camera_bps", return_value=(0.0, "", "")):
            r_def = mgr4.probe_cameras_and_bitrate(sample_live=True)
        self.assertEqual(r_def["probed_count"], 0)
        self.assertTrue(all(x["source"] == "默认估算(0.45 GB/h)" for x in r_def["per_camera"]))

    def test_ffmpeg_bundled_available(self):
        ff = camera_backup.find_ffmpeg()
        self.assertTrue(bool(ff and os.path.isfile(ff)), f"ffmpeg not found: {ff}")

    def test_cancel_backup_preserves_local_cache(self):
        """TASK-002 A1：取消/中断监控备份上传任务绝不能删除 pending_uploads 本地缓存，转为暂停保留断点。"""
        # 1) upload_file_sync 遇到取消标记时：backup 范围转为暂停并保留本地缓存与账本
        f1 = Path(self.engine.staging_dir) / "cam__客厅__2026-12-15__1000-1030__AABBCCDDEEFF_1700000000_1700001800.mp4"
        f1.write_bytes(b"V" * (64 * 1024))
        key1 = "AABBCCDDEEFF|1700000000|1700001800"
        jkey1 = self.engine.journal.make_key("13800138000", "/摄像头回放/客厅/2026-12-15/1000-1030.mp4", str(f1))
        meta1 = {"job_key": key1, "mac": "AABBCCDDEEFF", "start": 1700000000, "end": 1700001800, "name": "客厅", "dur": 1800, "partial": False}
        self.engine.journal.register_intent(
            key=jkey1,
            account="13800138000",
            local_path=str(f1),
            cloud_dir="/摄像头回放/客厅/2026-12-15",
            cloud_name="1000-1030.mp4",
            size=f1.stat().st_size,
            scope="backup",
            overwrite_mode="skip_if_larger",
            delete_local_on_success=True,
            backup_meta=meta1,
        )
        tid1 = self.board.begin(
            "上传", "1000-1030.mp4", f1.stat().st_size,
            cloud_path="/摄像头回放/客厅/2026-12-15/1000-1030.mp4",
            local_path=str(f1), scope="backup", state="active",
            account="13800138000", journal_key=jkey1,
        )
        with self.board._lock:
            self.board._tasks[tid1]["cancel_flag"] = True
        with self.assertRaises(direct_transfer.TransferPaused):
            self.engine.upload_file_sync(
                local_path=str(f1),
                cloud_dir_path="/摄像头回放/客厅/2026-12-15",
                cloud_name="1000-1030.mp4",
                account="13800138000",
                scope="backup",
                overwrite_mode="skip_if_larger",
                delete_local_on_success=True,
                backup_meta=meta1,
                journal_key=jkey1,
                tid=tid1,
            )
        self.assertTrue(f1.exists(), "backup 上传取消后本地缓存必须保留")
        self.assertEqual((self.board.get_task(tid1) or {}).get("state"), "paused")
        self.assertTrue(any(t["key"] == jkey1 for t in self.engine.journal.pending_tasks()))

        # 2) cancel_task 对失败的 backup 上传任务：转为暂停保留缓存，并清除失败/重试残留
        f2 = Path(self.engine.staging_dir) / "cam__客厅__2026-12-15__1030-1100__AABBCCDDEEFF_1700001800_1700003600.mp4"
        f2.write_bytes(b"K" * (64 * 1024))
        key2 = "AABBCCDDEEFF|1700001800|1700003600"
        jkey2 = self.engine.journal.make_key("13800138000", "/摄像头回放/客厅/2026-12-15/1030-1100.mp4", str(f2))
        self.engine.journal.register_intent(
            key=jkey2,
            account="13800138000",
            local_path=str(f2),
            cloud_dir="/摄像头回放/客厅/2026-12-15",
            cloud_name="1030-1100.mp4",
            size=f2.stat().st_size,
            scope="backup",
            overwrite_mode="skip_if_larger",
            delete_local_on_success=True,
            backup_meta={"job_key": key2, "mac": "AABBCCDDEEFF", "start": 1700001800, "end": 1700003600},
        )
        tid2 = self.board.begin(
            "上传", "1030-1100.mp4", f2.stat().st_size, scope="backup", state="failed", journal_key=jkey2
        )
        job2 = {
            "kind": "upload", "tid": tid2, "jkey": jkey2, "local_path": str(f2),
            "delete_local_on_success": True, "scope": "backup",
            "cloud_dir_path": "/摄像头回放/客厅/2026-12-15", "cloud_name": "1030-1100.mp4",
        }
        with self.engine._jobs_lock:
            self.engine._failed_jobs[tid2] = job2
            self.engine._retry_backup_jobs.append((time.time() + 999, job2))
        self.assertTrue(self.engine.cancel_task(tid2))
        self.assertTrue(f2.exists(), "cancel_task 不得删除 backup 本地缓存")
        self.assertEqual((self.board.get_task(tid2) or {}).get("state"), "paused")
        self.assertFalse(any(rj.get("tid") == tid2 for _, rj in self.engine._retry_backup_jobs))
        self.assertIn(tid2, self.engine._paused_jobs)
        self.assertTrue(any(t["key"] == jkey2 for t in self.engine.journal.pending_tasks()))

        # 3) 手动 normal 任务仍可正常取消并清理
        f3 = self.base / "normal_cancel.bin"
        f3.write_bytes(b"N" * (32 * 1024))
        jkey3 = self.engine.journal.make_key("13800138000", "/normal_cancel.bin", str(f3))
        self.engine.journal.register_intent(
            key=jkey3, account="13800138000", local_path=str(f3),
            cloud_dir="/", cloud_name="normal_cancel.bin", size=f3.stat().st_size,
            scope="normal", delete_local_on_success=True,
        )
        tid3 = self.board.begin("上传", "normal_cancel.bin", f3.stat().st_size, scope="normal", state="failed", journal_key=jkey3)
        job3 = {"kind": "upload", "tid": tid3, "jkey": jkey3, "local_path": str(f3), "delete_local_on_success": True, "scope": "normal"}
        with self.engine._jobs_lock:
            self.engine._failed_jobs[tid3] = job3
        self.assertTrue(self.engine.cancel_task(tid3))
        self.assertEqual((self.board.get_task(tid3) or {}).get("state"), "cancelled")
        self.assertFalse(f3.exists())

    def test_orphan_recovery_mac_with_underscores(self):
        """TASK-002 A2：含下划线 MAC 的孤儿缓存必须被 _ORPHAN_RE 准确解析并认领续传。"""
        fname = "cam__客厅__2026-12-15__1000-1030__MAC_AAAA1111_1700000000_1700001800.mp4"
        m = direct_transfer.DirectTransferEngine._ORPHAN_RE.match(fname)
        self.assertIsNotNone(m, "含下划线 MAC 的孤儿文件名必须匹配")
        self.assertEqual(m.group("dev"), "客厅")
        self.assertEqual(m.group("day"), "2026-12-15")
        self.assertEqual(m.group("span_name"), "1000-1030")
        self.assertEqual(m.group("mac"), "MAC_AAAA1111")
        self.assertEqual(int(m.group("a")), 1700000000)
        self.assertEqual(int(m.group("b")), 1700001800)

        # 停止后台 worker 后模拟启动认领，确保它被登记为待续传而不是被误删
        self.engine.stop()
        for th in list(self.engine._workers):
            try:
                th.join(timeout=2.5)
            except Exception:
                pass
        fp = Path(self.engine.staging_dir) / fname
        fp.write_bytes(b"O" * (64 * 1024))
        old = time.time() - 7200
        os.utime(fp, (old, old))
        rec = self.engine.recover_pending_tasks(default_cloud_root="/摄像头回放")
        self.assertEqual(rec["adopted"], 1)
        self.assertTrue(fp.exists(), "已认领的孤儿缓存不得被删除")
        pending = self.engine.journal.pending_tasks()
        self.assertEqual(len(pending), 1)
        bm = pending[0].get("backup_meta") or {}
        self.assertEqual(bm.get("mac"), "MAC_AAAA1111")
        self.assertEqual(int(bm.get("start")), 1700000000)
        self.assertEqual(int(bm.get("end")), 1700001800)
        # 再次恢复也不应误删/重复认领
        rec2 = self.engine.recover_pending_tasks(default_cloud_root="/摄像头回放")
        self.assertTrue(fp.exists())
        self.assertEqual(rec2["adopted"], 0)

    def test_resume_clears_stale_retry_queue(self):
        """TASK-002 A3：手动 resume_task 清除同 tid 自动重试条目，_pump_due_retries 不重复入队。"""
        self.engine.stop()
        for th in list(self.engine._workers):
            try:
                th.join(timeout=2.5)
            except Exception:
                pass
        tid = self.board.begin("上传", "resume_test.mp4", 100, scope="backup", state="failed", journal_key="jk_resume")
        job = {"kind": "upload", "tid": tid, "jkey": "jk_resume", "local_path": str(self.base / "nope.mp4"), "scope": "backup"}
        with self.engine._jobs_lock:
            self.engine._failed_jobs[tid] = job
            self.engine._retry_backup_jobs.append((time.time() - 1, job))
        self.assertTrue(self.engine.resume_task(tid))
        self.assertEqual((self.board.get_task(tid) or {}).get("state"), "queued")
        self.assertFalse(any(rj.get("tid") == tid for _, rj in self.engine._retry_backup_jobs))
        self.assertNotIn(tid, self.engine._failed_jobs)
        q_before = self.engine._q.qsize()
        # 即使再有陈旧条目到点，守卫也会因任务已 queued 而跳过
        stale_job = dict(job)
        with self.engine._jobs_lock:
            self.engine._retry_backup_jobs.append((time.time() - 5, stale_job))
        self.engine._pump_due_retries()
        self.assertEqual(self.engine._q.qsize(), q_before, "_pump_due_retries 不得对已恢复任务重复入队")

    def test_long_slice_inflight_reserve_and_cloud_pc_workers(self):
        """TASK-002 A4/B3：长切片预留不被 600MB 截断、单切片超池允许放行，workers 上限放宽到 6。"""
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_long"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        self.assertEqual(camera_backup.CONFIG_RANGES["workers"], (1, 6))
        cfg = mgr.set_config({"workers": 6})
        self.assertEqual(cfg["workers"], 6)
        cfg2 = mgr.set_config({"workers": 99})
        self.assertEqual(cfg2["workers"], 6)

        started = []

        class _FakeThread:
            def __init__(self, *a, **kw):
                self.name = kw.get("name", "")
                self.daemon = True
                self._alive = False

            def start(self):
                self._alive = True
                started.append(self.name)

            def is_alive(self):
                return self._alive

        with mock.patch.object(camera_backup.threading, "Thread", side_effect=lambda *a, **kw: _FakeThread(*a, **kw)):
            mgr._ensure_workers()
        self.assertEqual(len(mgr._workers), 6)
        self.assertEqual(len(started), 6)
        self.assertEqual(set(mgr._workers.keys()), set(range(6)))

        # 120 分钟切片 × 1MB/s 码率 = 7200MB 预留，不能被 600MB 截断
        mgr.set_config({"workers": 2, "cache_max_gb": 2, "min_free_gb": 1, "tmp_max_gb": 2})
        job = {"key": "MAC_LONG|1000|8200", "mac": "MAC_LONG", "start": 1000, "end": 8200}
        with mock.patch.object(
            mgr, "_bitrate_estimate", return_value=(1024 * 1024.0, {"MAC_LONG": 1024 * 1024.0}, "mock")
        ):
            reserve_b = mgr._estimate_job_reserve(job)
        self.assertEqual(reserve_b, 7200 * 1024 * 1024)
        self.assertGreater(reserve_b, 600 * 1024 * 1024)
        mgr._inflight_reserve.clear()
        with mock.patch.object(
            mgr, "_bitrate_estimate", return_value=(1024 * 1024.0, {"MAC_LONG": 1024 * 1024.0}, "mock")
        ), mock.patch.object(mgr, "_disk_guard", return_value=(True, "")) as dg, mock.patch.object(
            self.engine, "cache_summary", return_value={"staged_bytes": 0, "staged_files": 0}
        ):
            ok, msg = mgr._reserve_job_space(job, 0)
            self.assertTrue(ok, msg)
            # 单切片本身超 cache_max_gb 且当前缓存为空：允许放行 1 片，不因 extra >= cap 永久阻塞
            extra_used = dg.call_args.kwargs.get("extra_reserve_bytes")
            self.assertLess(extra_used, 2 * (1 << 30))
            self.assertEqual(mgr._inflight_reserve[0], reserve_b)

    def test_upload_rate_limiter_headroom(self):
        """TASK-002 B3：全局令牌桶限速生效（0.2MB/s 传 64KB 约 0.3s），智能推荐预留约 25% 上行余量。"""
        rec = camera_backup.recommend_cache_and_concurrency(
            down_mbs=12.5, up_mbs=12.5, cameras=1, gb_per_hour_per_cam=0.45, upload_window_hours=24
        )
        self.assertGreaterEqual(rec["upload_limit_mbs"], 9.0)
        self.assertLessEqual(rec["upload_limit_mbs"], 9.5)
        self.assertAlmostEqual(rec["upload_limit_mbs"], 9.4, places=1)
        self.assertIn("upload_limit_mbs", rec["reasons"])

        # camera_backup set_config 自动同步到 DirectTransferEngine 令牌桶
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_limit"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        cfg = mgr.set_config({"upload_limit_mbs": 3.5})
        self.assertAlmostEqual(cfg["upload_limit_mbs"], 3.5, places=2)
        self.assertAlmostEqual(self.engine.upload_limit_mbs, 3.5, places=2)
        self.assertAlmostEqual(self.engine._rate_limiter.limit_mbs, 3.5, places=2)

        # 令牌桶实测：限速 0.2 MB/s 上传 64KB 约需 0.305s
        payload = os.urandom(64 * 1024)
        fpath = self.base / "rate_limit_64k.bin"
        fpath.write_bytes(payload)
        self.engine.set_upload_limit_mbs(0.2)
        try:
            t0 = time.monotonic()
            res = self.engine.upload_file_sync(
                local_path=str(fpath),
                cloud_dir_path="/限速测试",
                cloud_name="rate_limit_64k.bin",
                scope="normal",
                overwrite_mode="auto_rename",
            )
            elapsed = time.monotonic() - t0
        finally:
            self.engine.set_upload_limit_mbs(0.0)
        self.assertEqual(res["size"], len(payload))
        self.assertEqual(res["name"], "rate_limit_64k.bin")
        self.assertGreaterEqual(elapsed, 0.24, f"0.2MB/s 限速 64KB 耗时过短: {elapsed:.3f}s")
        self.assertLess(elapsed, 2.0, f"令牌桶等待过长: {elapsed:.3f}s")
        # 取消限速后立即可用
        self.assertAlmostEqual(self.engine.upload_limit_mbs, 0.0, places=3)

        # v1.0.7 回归：Windows 15.6ms 定时器粒度下，8KB/16KB 小块单线程与多线程并发令牌桶均不塌陷（误差 ±15% 内）
        lim_single = direct_transfer._UploadRateLimiter(2.8)
        target_bytes = int(2.8 * 1024 * 1024 * 0.6)
        t0 = time.monotonic()
        sent = 0
        while sent < target_bytes:
            c = min(8192, target_bytes - sent)
            lim_single.acquire(c)
            sent += c
        dt_single = time.monotonic() - t0
        actual_single = (sent / (1024 * 1024)) / dt_single
        self.assertGreaterEqual(actual_single, 2.45, f"8KB 小块单线程限速严重偏低: {actual_single:.2f} MB/s")
        self.assertLessEqual(actual_single, 3.15, f"8KB 小块单线程限速偏高: {actual_single:.2f} MB/s")

        # 3 线程共享 6.0 MB/s 配额（16KB urllib3 分块）：聚合速率贴合 6.0 MB/s（不会塌陷到 3.0 MB/s）
        lim_multi = direct_transfer._UploadRateLimiter(6.0)
        per_thread = int(6.0 * 1024 * 1024 * 0.5 / 3)
        t0 = time.monotonic()

        def _worker():
            rem = per_thread
            while rem > 0:
                c = min(16384, rem)
                lim_multi.acquire(c)
                rem -= c

        threads = [threading.Thread(target=_worker) for _ in range(3)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=10)
        dt_multi = time.monotonic() - t0
        actual_multi = ((per_thread * 3) / (1024 * 1024)) / dt_multi
        self.assertGreaterEqual(actual_multi, 5.2, f"3 线程 16KB 并发限速偏低: {actual_multi:.2f} MB/s")
        self.assertLessEqual(actual_multi, 6.8, f"3 线程 16KB 并发限速偏高: {actual_multi:.2f} MB/s")

    def test_mac_containing_401_does_not_false_trigger_cloud_auth_lost(self):
        """回归验证：摄像头 MAC/URL 含 '401'（如 1008200129111120440195619）拉流失败绝不可误报移动云盘登录过期；真 TokenExpiredError 才置位，续传成功后自动清除。"""
        from yun139_client import TokenExpiredError

        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_mac401"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        now = int(time.time())
        mac_with_401 = "1008200129111120440195619"
        job = {"key": f"{mac_with_401}|{now - 3600}|{now - 1800}", "mac": mac_with_401, "start": now - 3600, "end": now - 1800, "name": "门右"}

        # 1) 模拟该 MAC 拉流失败（错误信息中包含含 401 的 MAC 与含 1009 的时间戳），不得误报 cloud_auth_lost 或 auth_lost
        err_msg = (
            "下载文件过小或失败: [tls @ 001] I/O error | "
            f"https://streamschz-api.hyregion.zjcloud.com:9443/channels/{mac_with_401}/1797100999.m3u8"
        )
        with mock.patch.object(mgr, "_download", side_effect=RuntimeError(err_msg)):
            ok = mgr._run_job(job, idx=0, sync_upload=False)
        self.assertFalse(ok)
        self.assertFalse(mgr.cloud_auth_lost, "MAC 含 401 的拉流错误绝不能误报移动云盘过期")
        self.assertFalse(mgr.auth_lost, "拉流错误中的时间戳 1009 绝不能误报移动爱家过期")

        # 2) 真实 TokenExpiredError 必须正确置位 cloud_auth_lost，且异步上传成功后自动清除
        with mock.patch.object(mgr, "_download", side_effect=TokenExpiredError("401", "登录态已失效", 401)):
            ok2 = mgr._run_job(job, idx=0, sync_upload=False)
        self.assertFalse(ok2)
        self.assertTrue(mgr.cloud_auth_lost)
        mgr.mark_recovered_upload_done(
            {"job_key": job["key"], "mac": mac_with_401, "start": job["start"], "end": job["end"], "name": "门右"},
            {"file_id": "FID_OK", "cloud_path": "/摄像头回放/门右/2026-12-17/test.mp4", "size": 12345},
        )
        self.assertFalse(mgr.cloud_auth_lost)

    def test_ffmpeg_9_hls_args_and_error_formatting(self):
        """回归验证：FFmpeg 9.x gnutls 构建对 HTTPS:9443 节点自动关闭 tls_verify 与 extension_picky，且报错提取不被长 URL 截断。"""
        https_args = camera_backup.CameraBackupManager._ffmpeg_hls_input_args(
            "https://streamschz-api.hyregion.zjcloud.com:9443/stream/openstream/media/channels/1008/playback/1.m3u8"
        )
        self.assertIn("-tls_verify", https_args)
        self.assertEqual(https_args[https_args.index("-tls_verify") + 1], "0")
        self.assertIn("-extension_picky", https_args)
        self.assertEqual(https_args[https_args.index("-extension_picky") + 1], "0")
        self.assertIn("-allowed_extensions", https_args)

        http_args = camera_backup.CameraBackupManager._ffmpeg_hls_input_args(
            "http://example.com/live/1.m3u8"
        )
        self.assertNotIn("-tls_verify", http_args)
        self.assertIn("-extension_picky", http_args)

        errbuf = [
            "[tls @ 000001] The certificate is NOT trusted. The certificate issuer is unknown.",
            "[https @ 000002] Failed to connect: I/O error",
            "Error opening input file https://streamschz-api.hyregion.zjcloud.com:9443/stream/openstream/media/channels/1008200129111120440195619/playback/1797281051667_1797282863667.m3u8?session=abcdef1234567890&sign=verylongsignvalue.",
            "Error opening input files",
        ]
        summary = camera_backup.CameraBackupManager._format_ffmpeg_error(errbuf)
        self.assertIn("certificate is NOT trusted", summary)
        self.assertIn("I/O error", summary)
        self.assertNotIn("verylongsignvalue", summary)

    def test_upload_workers_range_and_dynamic_engine_sync(self):
        """TASK-003 B：upload_workers 默认2、范围1-4，并动态同步到 DirectTransferEngine。"""
        self.engine.set_max_workers(1)
        self.assertEqual(self.engine.max_workers, 1)
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_upload_workers"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        self.assertEqual(mgr.get_config()["upload_workers"], 2)
        self.assertEqual(self.engine.max_workers, 2)
        self.assertEqual(self.engine._max_workers, 2)

        mgr.set_config({"upload_workers": 4})
        self.assertEqual(mgr.get_config()["upload_workers"], 4)
        self.assertEqual(self.engine.max_workers, 4)
        self.assertEqual(self.engine._max_workers, 4)

        mgr.set_config({"upload_workers": 99})
        self.assertEqual(mgr.get_config()["upload_workers"], 4)
        self.assertEqual(self.engine.max_workers, 4)

        mgr.set_config({"upload_workers": 0})
        self.assertEqual(mgr.get_config()["upload_workers"], 1)
        self.assertEqual(self.engine.max_workers, 1)
        self.assertEqual(self.engine.set_max_workers(9), 4)
        self.assertEqual(self.engine.max_workers, 4)
        self.assertEqual(self.engine._max_workers, 4)

    def test_upload_file_sync_reports_pure_put_elapsed_and_bypasses_limiter(self):
        """TASK-003 B：upload_file_sync 返回纯 PUT 耗时，rapid=0.0，bypass_limiter 不受限速器拖慢。"""
        self.client._part_size = 32 * 1024 * 1024
        f = self.base / "bypass.bin"
        f.write_bytes(os.urandom(64 * 1024))
        self.engine.set_upload_limit_mbs(0.01)
        t0 = time.monotonic()
        res = self.engine.upload_file_sync(
            str(f), "/测试纯PUT", cloud_name="bypass.bin", bypass_limiter=True
        )
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 2.0)
        self.assertGreater(res["put_elapsed"], 0.0)
        self.assertGreaterEqual(res["put_finished"], res["put_started"])

        self.client.rapid_hashes.add(hashlib.sha256(f.read_bytes()).hexdigest().upper())
        res2 = self.engine.upload_file_sync(
            str(f), "/测试纯PUT2", cloud_name="rapid.bin", bypass_limiter=True
        )
        self.assertTrue(res2["rapid"])
        self.assertEqual(res2["put_elapsed"], 0.0)
        self.assertEqual(res2["put_started"], 0.0)
        self.assertEqual(res2["put_finished"], 0.0)
        self.engine.set_upload_limit_mbs(0.0)

    def test_speedtest_upload_two_lane_pure_put_bypass_and_cleanup(self):
        """TASK-003 B：测速最多2路、绕过限速、按纯PUT墙钟计时，并清理云端与本地临时文件。"""
        self.client._part_size = 32 * 1024 * 1024
        yk = _FakeYdkjClient()
        logs = []
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_speed"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            log_cb=logs.append,
        )
        mgr.set_config({"upload_workers": 4, "upload_limit_mbs": 0.01, "speedtest_upload_mb": 40})
        self.assertAlmostEqual(self.engine.upload_limit_mbs, 0.01, places=4)
        calls = []
        orig_upload = self.engine.upload_file_sync

        def _wrapped(*args, **kwargs):
            calls.append(dict(kwargs))
            return orig_upload(*args, **kwargs)

        t0 = time.monotonic()
        with mock.patch.object(self.engine, "upload_file_sync", side_effect=_wrapped):
            mbps = mgr._speedtest_upload()
        elapsed = time.monotonic() - t0
        self.assertGreater(mbps, 1.0)
        self.assertLess(elapsed, 5.0)
        self.assertEqual(len(calls), 2)
        self.assertTrue(all(c.get("bypass_limiter") is True for c in calls))
        self.assertEqual(len(self.client.trashed), 2)
        self.assertEqual([n for n in os.listdir(mgr.tmp_dir) if n.endswith(".bin")], [])
        self.assertTrue(any("纯传输聚合速率" in item and "Mbps" in item for item in logs))
        self.engine.set_upload_limit_mbs(0.0)

    def test_smart_recommend_dialog_offscreen_layout_and_refresh(self):
        """TASK-003 A：离屏初始化、上次测速带入、低样本历史归档提示、刷新与无裁切几何检查。"""
        os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
        import logging
        from PySide6.QtCore import Qt
        from PySide6.QtWidgets import QApplication, QPushButton
        import app

        qapp = QApplication.instance() or QApplication([])

        class _FakeYk:
            def logged_in(self):
                return True

        class _FakeMgr:
            def __init__(self, gbh, src, speed, base_dir):
                self.devices_seen = {"cloud": 2, "total": 2}
                self.tmp_dir = str(base_dir)
                self.speed = speed
                self.yk = _FakeYk()
                self._gbh = gbh
                self._src = src
                self.cfg = {
                    "retain_days": 3,
                    "upload_schedule_enabled": False,
                    "upload_start_hour": 0,
                    "upload_end_hour": 8,
                    "upload_workers": 2,
                }
                self.transfer = mock.Mock()

            def get_config(self):
                return dict(self.cfg)

            def _bitrate_estimate(self):
                return self._gbh * (1 << 30) / 3600.0, {}, self._src

            def probe_cameras_and_bitrate(self, sample_live=False, progress_cb=None):
                return {"ok": False, "msg": "测试静默"}

        mgr = _FakeMgr(0.10, "历史归档实测码率", {}, self.base)
        dlg = app.SmartRecommendDialog(None, mgr, lambda: None)
        dlg.show()
        qapp.processEvents()

        self.assertEqual([dlg.cmb_unit.itemText(i) for i in range(dlg.cmb_unit.count())], ["Mbps", "MB/s"])
        btn_texts = [b.text() for b in dlg.findChildren(QPushButton)]
        self.assertIn("实测云盘真实网速", btn_texts)
        self.assertNotIn("带入最近测速", btn_texts)
        self.assertNotIn("立即实测网速", btn_texts)
        self.assertIn("当前样本偏低", dlg.lbl_cam_probe.text())
        self.assertIn("白天高峰码率", dlg.lbl_cam_probe.text())
        self.assertIsNotNone(dlg._last_rec)
        self.assertIn("GB/天", dlg.lbl_card_day_val.text())
        self.assertIn("小时", dlg.lbl_card_catch_val.text())
        self.assertIn("MB/s", dlg.lbl_card_limit_val.text())
        self.assertIn("点击下方", dlg.lbl_detail.text())
        self.assertIn("上传并发：2 路", dlg.lbl_detail.text())
        self.assertIn("≈ 12.5 / 3.8 MB/s", dlg.lbl_conv.text())
        before_day = dlg.lbl_card_day_val.text()
        dlg.sp_retain.setValue(5)
        qapp.processEvents()
        self.assertIn("5天共", dlg.lbl_card_day_sub.text())
        self.assertEqual(dlg._last_rec["produce_gb_day"], 4.8)
        self.assertEqual(before_day, dlg.lbl_card_day_val.text())

        # 无裁切 / 固定尺寸防跳变
        self.assertTrue(bool(dlg.windowFlags() & Qt.MSWindowsFixedSizeDialogHint))
        self.assertLessEqual(dlg.minimumSizeHint().width(), dlg.width())
        self.assertLessEqual(dlg.minimumSizeHint().height(), dlg.height())
        for i in range(dlg.tabs.count()):
            page = dlg.tabs.widget(i)
            self.assertLessEqual(page.minimumSizeHint().width(), page.width())
            self.assertLessEqual(page.minimumSizeHint().height(), page.height())
        dlg.close()

        # 已有上次测速结果：自动带入 MB/s 并注明
        mgr2 = _FakeMgr(0.10, "历史归档实测码率", {"down": 12.5, "up": 3.5}, self.base)
        dlg2 = app.SmartRecommendDialog(None, mgr2, lambda: None)
        dlg2.show()
        qapp.processEvents()
        self.assertEqual(dlg2.cmb_unit.currentIndex(), 1)
        self.assertAlmostEqual(dlg2.sp_down.value(), 12.5, places=1)
        self.assertAlmostEqual(dlg2.sp_up.value(), 3.5, places=1)
        self.assertEqual(dlg2.lbl_speed_note.text(), "已带入上次实测")
        self.assertTrue(dlg2.lbl_speed_note.isVisible())
        self.assertIn("≈ 100 / 28 Mbps", dlg2.lbl_conv.text())
        self.assertLessEqual(dlg2.minimumSizeHint().height(), dlg2.height())
        dlg2.close()
        # 关闭 app 模块日志文件句柄，避免 Windows 下临时目录清理被占用
        for h in list(logging.getLogger().handlers):
            fn = getattr(h, "baseFilename", "")
            if fn.startswith(str(self.base)):
                try:
                    h.close()
                except Exception:
                    pass
                logging.getLogger().removeHandler(h)

    def test_scan_once_no_duplicate_grid_aligned_and_fail_cooldown(self):
        """TASK-004：连续扫描窗口前移 3 分钟时，queued/active 区间绝不重复入队；切点整点网格对齐零空洞；失败冷却生效且 force 可跳过。"""
        mac = "AABBCCDDEEFF"
        now = time.time()
        ws1 = int(now - 3 * 86400 + 180)
        we = int(now - 300)
        yk = _FakeYdkjClient()
        yk.get_devices = lambda force=True: [{"mac_id": mac, "mac_name": "客厅", "cloud_status": 1}]
        seg_stop = we - 120  # 真正停录 >60s 的尾片应立刻补齐（TASK-011：实时录制中尾片等待整片）
        yk.get_playback_channels = lambda m, start, end: [{"start_time": ws1, "end_time": seg_stop}]
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_scan"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        mgr.set_config({"slice_min": 30, "safe_minutes": 5, "retain_days": 3, "scan_min": 3, "retry_delay_min": 3, "min_free_gb": 1, "tmp_max_gb": 2})
        window = {"ws": ws1}
        mgr._scan_window = lambda now_, cfg, deep=False: (window["ws"], we)
        with mock.patch.object(mgr, "_ensure_workers"):
            r1 = mgr.scan_once()
            self.assertTrue(r1["ok"], r1)
            self.assertGreater(r1["queued"], 0)
            slices = []
            for key in list(mgr.queued):
                p = str(key).split("|")
                if len(p) == 3 and p[0] == mac:
                    slices.append((int(p[1]), int(p[2])))
            slices.sort()
            self.assertEqual(slices[0][0], ws1)
            self.assertEqual(slices[-1][1], seg_stop)
            for i, (a, b) in enumerate(slices):
                self.assertLess(a, b)
                if i:
                    self.assertEqual(a, slices[i - 1][1], "切片之间不得有空洞或重叠")
            lt = time.localtime(ws1)
            day0 = int(time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1)))
            # 第一片结束与后续所有切点都对齐到 :00/:30 网格
            self.assertEqual((slices[0][1] - day0) % 1800, 0)
            for a, _b in slices[1:]:
                self.assertEqual((a - day0) % 1800, 0, f"切片起点未对齐时钟网格: {a}")

            # 第 2 次扫描 ws 前移 3 分钟：已排队/拉流中的区间必须被去重，不再重复入队
            window["ws"] = ws1 + 180
            r2 = mgr.scan_once()
            self.assertTrue(r2["ok"], r2)
            self.assertEqual(r2["queued"], 0, "queued/active 区间必须纳入覆盖去重，第二次扫描不得重复入队")
            self.assertGreater(r2["segments"], 0)

        # active 拉流中区间同样纳入去重；estimate_day 口径 include_inflight=False 仍按 done+staged 统计
        a0 = ws1 + 3600
        mgr.active[0] = {"mac": "MAC_ACT", "start": a0, "end": a0 + 1800}
        self.assertEqual(mgr._uncovered_intervals("MAC_ACT", a0, a0 + 1800, {}), [])
        self.assertEqual(
            mgr._uncovered_intervals("MAC_ACT", a0, a0 + 1800, {}, include_inflight=False),
            [(a0, a0 + 1800)],
        )
        mgr.active.clear()

        # 失败冷却：3 分钟内不重复刷入队；force=True 立即放行；冷却过期后自动重试
        mac2 = "MAC_COOLDOWN"
        day_ts = int(time.mktime(time.strptime("2026-12-15 08:00:00", "%Y-%m-%d %H:%M:%S")))
        seg_a, seg_b = day_ts, day_ts + 1800
        yk2 = _FakeYdkjClient()
        yk2.get_devices = lambda force=True: [{"mac_id": mac2, "mac_name": "测试", "cloud_status": 1}]
        yk2.get_playback_channels = lambda m, start, end: [{"start_time": seg_a, "end_time": seg_b}]
        mgr2 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_cool"),
            yk=yk2,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        mgr2.set_config({"slice_min": 30, "safe_minutes": 5, "retain_days": 3, "scan_min": 3, "retry_delay_min": 3, "min_free_gb": 1, "tmp_max_gb": 2})
        mgr2._scan_window = lambda now_, cfg, deep=False: (seg_a - 600, seg_b + 600)
        key2 = mgr2._key(mac2, seg_a, seg_b)
        with mock.patch.object(mgr2, "_ensure_workers"):
            ra = mgr2.scan_once()
            self.assertEqual(ra["queued"], 1)
            mgr2.queued.discard(key2)
            mgr2.state["fail"][key2] = {"count": 1, "last": int(time.time()), "err": "mock", "name": "测试"}
            rb = mgr2.scan_once()
            self.assertEqual(rb["queued"], 0, "冷却期内的失败切片不得重复入队")
            self.assertGreaterEqual(rb.get("cooldown_skipped", 0), 1)
            rc = mgr2.scan_once(force=True)
            self.assertEqual(rc["queued"], 1, "force=True 必须跳过冷却限制立即入队")
            mgr2.queued.discard(key2)
            mgr2.state["fail"][key2]["last"] = int(time.time()) - 1000  # 超过 3 分钟冷却
            rd = mgr2.scan_once()
            self.assertEqual(rd["queued"], 1, "冷却到期后应自动重试且不放弃")

    def test_split_slice_grid_alignment_and_zero_gap(self):
        """TASK-004：split_slice 首片后可对齐本地零点的整点网格，跨午夜/短尾均无空洞。"""
        def ts(s):
            return int(time.mktime(time.strptime(s, "%Y-%m-%d %H:%M:%S")))

        a, b = ts("2026-12-15 08:14:16"), ts("2026-12-15 10:07:19")
        parts = camera_backup.CameraBackupManager.split_slice(a, b, 1800)
        self.assertEqual(
            [(x - a, y - a) for x, y in parts],
            [(0, 15 * 60 + 44), (15 * 60 + 44, 45 * 60 + 44), (45 * 60 + 44, 75 * 60 + 44),
             (75 * 60 + 44, 105 * 60 + 44), (105 * 60 + 44, b - a)],
        )
        self.assertEqual(parts[0][0], a)
        self.assertEqual(parts[-1][1], b)
        for i in range(1, len(parts)):
            self.assertEqual(parts[i][0], parts[i - 1][1])
        midnight = ts("2026-12-15 00:00:00")
        for x, _y in parts[1:]:
            self.assertEqual((x - midnight) % 1800, 0)
        # 短于/等于一片时保持完整不拆
        self.assertEqual(camera_backup.CameraBackupManager.split_slice(a, a + 1800, 1800), [(a, a + 1800)])
        self.assertEqual(camera_backup.CameraBackupManager.split_slice(a, a + 12, 1800), [(a, a + 12)])
        # 跨午夜网格对齐
        c, d = ts("2026-12-15 23:45:00"), ts("2026-12-16 00:20:00")
        cross = camera_backup.CameraBackupManager.split_slice(c, d, 1800)
        self.assertEqual(cross, [(c, ts("2026-12-16 00:00:00")), (ts("2026-12-16 00:00:00"), d)])

    def test_download_cleans_partial_ts_on_pause_and_size_failure(self):
        """TASK-004：_download 暂停/超时/文件过小异常时，在 proc.wait 后立即删除半成品 .ts。"""
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_dl_clean"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        mgr.set_config({"min_free_gb": 1, "tmp_max_gb": 2})
        local_hls = Path(mgr.tmp_dir) / "mock_local.m3u8"
        local_hls.write_text("#EXTM3U\n#EXT-X-ENDLIST\n", encoding="utf-8")
        mgr._fetch_hls_to_local = mock.Mock(return_value=(str(local_hls), 0.0, 0))
        now = int(time.time())
        job = {"key": "AABBCCDDEEFF|%d|%d" % (now - 3600, now - 1800), "mac": "AABBCCDDEEFF",
               "start": now - 3600, "end": now - 1800, "name": "测试"}
        made = []

        class _Stream:
            def __init__(self, lines):
                self.lines = list(lines)

            def readline(self):
                return self.lines.pop(0) if self.lines else b""

        class _FakeProc:
            def __init__(self, cmd, lines, size):
                self.cmd = cmd
                self.ts = cmd[-1]
                made.append(self.ts)
                Path(self.ts).write_bytes(b"T" * size)
                self.stdout = _Stream(lines)
                self.stderr = _Stream([])
                self.killed = False

            def kill(self):
                self.killed = True

            def wait(self, timeout=None):
                return 0

        # 1) 暂停：循环读到一行进度后触发 paused -> RuntimeError("已暂停")，半成品必须被清理
        mgr.cfg["paused"] = True
        try:
            with mock.patch(
                "camera_backup.subprocess.Popen",
                side_effect=lambda cmd, **kw: _FakeProc(cmd, [b"out_time_us=1000000\n"], 64 * 1024),
            ):
                with self.assertRaises(RuntimeError) as cm:
                    mgr._download(job, idx=0)
            self.assertIn("已暂停", str(cm.exception))
            self.assertTrue(made)
            self.assertFalse(os.path.exists(made[-1]), "暂停后残留的半成品 .ts 必须立即清理")
        finally:
            mgr.cfg["paused"] = False

        # 2) 文件过小失败：同样清理 .ts
        made.clear()
        with mock.patch(
            "camera_backup.subprocess.Popen",
            side_effect=lambda cmd, **kw: _FakeProc(cmd, [b"progress=end\n"], 1024),
        ):
            with self.assertRaises(RuntimeError) as cm2:
                mgr._download(job, idx=0)
        self.assertIn("过小", str(cm2.exception))
        self.assertTrue(made)
        self.assertFalse(os.path.exists(made[-1]), "失败后残留的半成品 .ts 必须立即清理")

    def test_mark_recovered_upload_done_distinguishes_normal_and_recovered(self):
        """TASK-004：正常异步直传记录 recovered=False 且日志为直传落云；真实崩溃恢复记录 recovered=True。"""
        logs = []
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_recovered_log"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            log_cb=logs.append,
        )
        base_meta = {"mac": "M1", "name": "客厅", "dur": 1800, "partial": False}
        res = {"size": 12345, "cloud_path": "/摄像头回放/客厅/2026-12-15/a.mp4", "file_id": "F1", "rapid": False}
        mgr.mark_recovered_upload_done(
            dict(base_meta, job_key="M1|1000|2800", start=1000, end=2800, recovered=False), res
        )
        mgr.mark_recovered_upload_done(
            dict(base_meta, job_key="M1|2800|4600", start=2800, end=4600, recovered=True),
            {"size": 23456, "cloud_path": "/摄像头回放/客厅/2026-12-15/b.mp4", "file_id": "F2", "rapid": False},
        )
        rows = {r["start"]: r for r in mgr.log_tail(limit=10)}
        self.assertFalse(rows[1000]["recovered"])
        self.assertTrue(rows[2800]["recovered"])
        self.assertEqual(sum(1 for m in logs if "直传落云完成并入账" in m), 1)
        self.assertEqual(sum(1 for m in logs if "崩溃恢复续传完成并入账" in m), 1)

        # direct_transfer 写账本标记：正常 enqueue_staged_backup -> False；显式 True 不被覆盖
        self.engine.stop()
        for th in list(self.engine._workers):
            try:
                th.join(timeout=2.5)
            except Exception:
                pass
        f1 = Path(self.engine.staging_dir) / "cam__客厅__2026-12-15__1000-1030__M1_1000_2800.mp4"
        f2 = Path(self.engine.staging_dir) / "cam__客厅__2026-12-15__1030-1100__M1_2800_4600.mp4"
        f1.write_bytes(b"A" * (64 * 1024))
        f2.write_bytes(b"B" * (64 * 1024))
        self.engine.enqueue_staged_backup(
            staged_path=str(f1), cloud_dir_path="/摄像头回放/客厅/2026-12-15", cloud_name="a.mp4",
            account="acc", backup_meta={"job_key": "M1|1000|2800", "mac": "M1", "start": 1000, "end": 2800},
        )
        self.engine.enqueue_staged_backup(
            staged_path=str(f2), cloud_dir_path="/摄像头回放/客厅/2026-12-15", cloud_name="b.mp4",
            account="acc",
            backup_meta={"job_key": "M1|2800|4600", "mac": "M1", "start": 2800, "end": 4600, "recovered": True},
        )
        by_name = {t["cloud_name"]: t for t in self.engine.journal.pending_tasks(scope="backup")}
        self.assertIs(by_name["a.mp4"]["backup_meta"]["recovered"], False)
        self.assertIs(by_name["b.mp4"]["backup_meta"]["recovered"], True)

    def test_ydkj_qr_dialog_success_callback_only_once(self):
        """TASK-004：YdkjQrDialog 扫码成功回调一次性防重入，重复完成只触发一次 on_success。"""
        import app
        from PySide6.QtWidgets import QApplication

        qapp = QApplication.instance() or QApplication([])

        class _Timer:
            def __init__(self):
                self.stopped = 0

            def stop(self):
                self.stopped += 1

        class _LoginCli:
            def query_qrcode(self):
                return ("https://example.invalid/qr?token=T", "T")

            def login_by_qrcode(self, tok):
                return ("waiting", {})

        class _Pool:
            def __init__(self):
                self.cli = _LoginCli()
                self.added = []
                self.accounts = {}

            def create_login_client(self):
                return self.cli

            def add_or_update_client(self, c):
                self.added.append(c)

        pool = _Pool()
        calls = []
        dlg = app.YdkjQrDialog(None, pool, lambda info: calls.append(info))
        tm = _Timer()
        dlg._timer = tm
        try:
            r1 = dlg._finish({"phone": "test"})
            r2 = dlg._finish({"phone": "test"})
            self.assertTrue(r1)
            self.assertFalse(r2)
            self.assertEqual(len(calls), 1, "on_success 只能触发一次")
            self.assertEqual(len(pool.added), 1)
            self.assertTrue(dlg._completed)
            self.assertTrue(dlg._stop)
            self.assertGreaterEqual(tm.stopped, 1)
        finally:
            dlg.close()
            qapp.processEvents()

    def test_recommend_cache_calibration_and_workers_scenarios(self):
        """TASK-005 A：拉流并发/上传并发/临时缓存/限速口径校准（10路86M/100M、2路100M、1路、6路、4K高码率）。"""
        def rec(**kw):
            base = dict(down_mbs=12.5, up_mbs=12.5, cameras=10, gb_per_hour_per_cam=0.45,
                        slice_min=30, disk_free_gb=200.0, retain_days=3,
                        crash_tolerance_hours=24, upload_window_hours=24)
            base.update(kw)
            return camera_backup.recommend_cache_and_concurrency(**base)

        # 用户真实场景：10 台摄像头 + 下行 10.7 MB/s + 上行 4.5 MB/s + 夜间 0.09 GB/h
        r_user = rec(down_mbs=10.7, up_mbs=4.5, cameras=10, gb_per_hour_per_cam=0.09)
        self.assertEqual(r_user["workers"], 3)
        self.assertEqual(r_user["upload_workers"], 3)
        self.assertGreaterEqual(r_user["tmp_max_gb"], 5)
        self.assertEqual(r_user["tmp_max_gb"], 5)
        self.assertEqual(r_user["upload_limit_mbs"], 3.4)
        self.assertEqual(r_user["safe_minutes"], 10)
        self.assertAlmostEqual(r_user["eff_up_mbs"], 3.4, places=2)
        self.assertAlmostEqual(r_user["eff_down_mbs"], round(10.7 * 0.85, 2), places=2)
        self.assertGreaterEqual(r_user["cache_max_gb"], 12)  # 夜间低码率保底覆盖 cams*0.18*4+4
        self.assertIn("upload_workers", r_user["reasons"])
        self.assertIn("白天峰值切片", r_user["reasons"]["tmp_max_gb"])

        # 100M 对等 10 台
        r_100 = rec(down_mbs=12.5, up_mbs=12.5, cameras=10, gb_per_hour_per_cam=0.45)
        self.assertEqual(r_100["workers"], 4)
        self.assertEqual(r_100["upload_workers"], 3)
        self.assertGreaterEqual(r_100["tmp_max_gb"], 6)
        self.assertEqual(r_100["tmp_max_gb"], 6)
        self.assertEqual(r_100["upload_limit_mbs"], 9.4)
        self.assertEqual(r_100["safe_minutes"], 10)

        # 2 路摄像头 100M
        r_2 = rec(cameras=2)
        self.assertEqual(r_2["workers"], 2)
        self.assertEqual(r_2["upload_workers"], 2)
        self.assertEqual(r_2["tmp_max_gb"], 4)

        # 1 路摄像头：单路且上行 <2.0 -> upload_workers=1
        r_1 = rec(cameras=1, up_mbs=1.5)
        self.assertEqual(r_1["workers"], 1)
        self.assertEqual(r_1["upload_workers"], 1)
        self.assertEqual(r_1["tmp_max_gb"], 4)
        self.assertEqual(r_1["upload_limit_mbs"], 1.1)

        # 6 路并发 -> tmp_max_gb=8（需足够下行才推荐 6 路）
        r_6 = rec(down_mbs=25.0, up_mbs=15.0, cameras=6, gb_per_hour_per_cam=0.45)
        self.assertEqual(r_6["workers"], 6)
        self.assertEqual(r_6["tmp_max_gb"], 8)
        self.assertEqual(r_6["upload_workers"], 3)

        # 4K 高码率 4 路 -> tmp_max_gb=10
        r_4k = rec(cameras=4, gb_per_hour_per_cam=1.0)
        self.assertEqual(r_4k["workers"], 4)
        self.assertEqual(r_4k["tmp_max_gb"], 10)

        # recommend_speed 同步 2.8 MB/s 与上行 2.0 系数口径
        sp = camera_backup.recommend_speed(10.7, 4.5, 10)
        self.assertIn("每路约 2.8 MB/s", sp["basis"]["down"])
        self.assertEqual(sp["workers"], 2)
        self.assertEqual(camera_backup.recommend_speed(12.5, 6.0, 10)["workers"], 3)
        self.assertEqual(camera_backup.recommend_speed(25.0, 15.0, 10)["workers"], 4)

    def test_safe_minutes_default_10(self):
        """TASK-005 D：默认录完等待安全期由 5 分钟统一改为 10 分钟。"""
        self.assertEqual(camera_backup.DEFAULT_CONFIG["safe_minutes"], 10)
        rec = camera_backup.recommend_cache_and_concurrency(
            down_mbs=12.5, up_mbs=12.5, cameras=10, gb_per_hour_per_cam=0.45
        )
        self.assertEqual(rec["safe_minutes"], 10)
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_safe10"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        self.assertEqual(mgr.get_config()["safe_minutes"], 10)
        now = 1700000000.0
        ws, we = camera_backup.CameraBackupManager._scan_window(now, {"safe_minutes": 10, "retain_days": 3})
        self.assertEqual(we, now - 600)
        # 显式传入 5 仍兼容（历史测试语义保留）
        _, we5 = camera_backup.CameraBackupManager._scan_window(now, {"safe_minutes": 5, "retain_days": 3})
        self.assertEqual(we5, now - 300)

    def test_speedtest_url_custom_persist_fallback_and_validation(self):
        """TASK-005 F：speedtest_url 自定义持久化、留空回退默认、非法协议抛友好 ValueError。"""
        default_url = camera_backup.DEFAULT_CONFIG["speedtest_url"]
        data_dir = str(self.base / "bk_speed_url")
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=data_dir, yk=yk, transfer_engine=self.engine, ffmpeg_getter=lambda: "fake_ffmpeg"
        )
        cfg = mgr.set_config({"speedtest_url": "https://example.test/custom-test.bin"})
        self.assertEqual(cfg["speedtest_url"], "https://example.test/custom-test.bin")
        # 重新加载仍持久化
        mgr2 = camera_backup.CameraBackupManager(
            data_dir=data_dir, yk=yk, transfer_engine=self.engine, ffmpeg_getter=lambda: "fake_ffmpeg"
        )
        self.assertEqual(mgr2.get_config()["speedtest_url"], "https://example.test/custom-test.bin")
        # 留空/纯空白回退默认
        cfg2 = mgr2.set_config({"speedtest_url": "   "})
        self.assertEqual(cfg2["speedtest_url"], default_url)
        # http:// 合法
        self.assertEqual(mgr2.set_config({"speedtest_url": "http://mirror.test/f.zip"})["speedtest_url"], "http://mirror.test/f.zip")
        # 非法协议拦截且不改变当前配置
        with self.assertRaises(ValueError) as cm:
            mgr2.set_config({"speedtest_url": "ftp://mirror.test/f.zip"})
        self.assertIn("http:// 或 https://", str(cm.exception))
        self.assertEqual(mgr2.get_config()["speedtest_url"], "http://mirror.test/f.zip")

    def test_backup_settings_dialog_tmp_cache_speedtest_url_and_geometry(self):
        """TASK-005 B/C/F：详细设置可见可改拉流临时缓存与下载测速链接，保存不被静默覆盖；离屏几何无裁切。"""
        os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
        import logging
        import app
        from PySide6.QtWidgets import QApplication

        qapp = QApplication.instance() or QApplication([])
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_dlg"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        saved = []
        dlg = app.BackupSettingsDialog(None, mgr, lambda: saved.append(True))
        dlg.show()
        qapp.processEvents()
        try:
            self.assertTrue(bool(dlg.windowFlags() & app.Qt.MSWindowsFixedSizeDialogHint))
            self.assertLessEqual(dlg.minimumSizeHint().width(), dlg.width())
            self.assertLessEqual(dlg.minimumSizeHint().height(), dlg.height())
            self.assertLessEqual(dlg.layout().minimumSize().width(), dlg.width())
            self.assertLessEqual(dlg.layout().minimumSize().height(), dlg.height())
            for i in range(dlg.findChild(app.QTabWidget).count()):
                dlg.findChild(app.QTabWidget).setCurrentIndex(i)
                qapp.processEvents()
                page = dlg.findChild(app.QTabWidget).widget(i)
                self.assertLessEqual(page.minimumSizeHint().width(), page.width(), f"Tab{i} 宽度裁切")
                self.assertLessEqual(page.minimumSizeHint().height(), page.height(), f"Tab{i} 高度裁切")

            for attr in ("sp_retain", "sp_cache", "sp_tmp_max", "sp_free", "sp_keep",
                         "sp_slice", "sp_workers", "sp_upload_workers", "sp_upload_limit",
                         "sp_safe", "sp_scan", "ed_speedtest_url", "sp_upload_limit"):
                self.assertTrue(hasattr(dlg, attr), f"详细设置缺少控件 {attr}")

            # 手动设置 tmp_max_gb=9 与自定义测速链接，保存后必须真实落盘、绝不静默覆写
            dlg.sp_tmp_max.setValue(9)
            dlg.sp_workers.setValue(2)  # 旧静默公式会写成 max(4, min(12, 2*2+1)) = 5，不能覆盖为 9
            dlg.ed_speedtest_url.setText("https://example.test/speed.bin")
            with mock.patch.object(app, "set_autostart_enabled", return_value=(True, "")):
                dlg._save()
            qapp.processEvents()
            cfg = mgr.get_config()
            self.assertEqual(cfg["tmp_max_gb"], 9)
            self.assertNotEqual(cfg["tmp_max_gb"], max(4, min(12, 2 * 2 + 1)))
            self.assertEqual(cfg["speedtest_url"], "https://example.test/speed.bin")
            self.assertTrue(saved)
        finally:
            try:
                dlg.close()
            except Exception:
                pass
            qapp.processEvents()
            for h in list(logging.getLogger().handlers):
                fn = getattr(h, "baseFilename", "")
                if fn.startswith(str(self.base)):
                    try:
                        h.close()
                    except Exception:
                        pass
                    logging.getLogger().removeHandler(h)

    def test_smart_recommend_apply_sync_and_speedtest_source(self):
        """TASK-005 B/F：SmartRecommend _apply 写入 upload_workers/tmp_max_gb/safe_minutes 并同步引擎；测速源可编辑/恢复默认。"""
        os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
        import logging
        import app
        from PySide6.QtWidgets import QApplication

        qapp = QApplication.instance() or QApplication([])
        yk = _FakeYdkjClient()
        yk.logged_in = lambda: False  # 避免测试期间自动后台探测
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_apply"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        mgr.devices_seen = {"cloud": 10, "total": 10, "ts": time.time()}
        applied = []
        dlg = app.SmartRecommendDialog(None, mgr, lambda: applied.append(True))
        dlg.show()
        qapp.processEvents()
        try:
            dlg.cmb_unit.blockSignals(True)
            dlg.cmb_unit.setCurrentIndex(1)
            dlg.cmb_unit.blockSignals(False)
            dlg._apply_unit_ranges_and_suffix(1)
            dlg.sp_down.setValue(10.7)
            dlg.sp_up.setValue(4.5)
            qapp.processEvents()
            rec = dlg._last_rec
            self.assertIsNotNone(rec)
            self.assertEqual(rec["workers"], 3)
            self.assertEqual(rec["upload_workers"], 3)
            self.assertEqual(rec["tmp_max_gb"], 5)
            self.assertEqual(rec["upload_limit_mbs"], 3.4)
            self.assertIn("上传并发：3 路", dlg.lbl_detail.text())
            self.assertIn("录完 10 分钟抓", dlg.lbl_detail.text())

            # 测速源按钮逻辑：自定义 -> 生效；留空 -> 回退默认；非法 -> 拦截提示
            default_url = camera_backup.DEFAULT_CONFIG["speedtest_url"]
            with mock.patch.object(app.QInputDialog, "getText", return_value=("https://example.test/s.bin", True)):
                dlg._edit_speedtest_url()
            self.assertEqual(mgr.get_config()["speedtest_url"], "https://example.test/s.bin")
            with mock.patch.object(app.QInputDialog, "getText", return_value=("", True)):
                dlg._edit_speedtest_url()
            self.assertEqual(mgr.get_config()["speedtest_url"], default_url)
            with mock.patch.object(app.QInputDialog, "getText", return_value=("ftp://bad.test/x", True)), \
                 mock.patch.object(app.QMessageBox, "warning", return_value=None) as mwarn:
                dlg._edit_speedtest_url()
            self.assertTrue(mwarn.called)
            self.assertEqual(mgr.get_config()["speedtest_url"], default_url)

            # 一键应用：写入推荐 upload_workers 与 tmp_max_gb 并动态同步到 DirectTransferEngine
            with mock.patch.object(app.QMessageBox, "information", return_value=None):
                dlg._apply()
            qapp.processEvents()
            cfg = mgr.get_config()
            self.assertEqual(cfg["upload_workers"], 3)
            self.assertEqual(cfg["tmp_max_gb"], 5)
            self.assertEqual(cfg["safe_minutes"], 10)
            self.assertEqual(self.engine.max_workers, 3)
            self.assertEqual(self.engine._max_workers, 3)
            self.assertTrue(applied)
        finally:
            try:
                dlg.close()
            except Exception:
                pass
            qapp.processEvents()
            for h in list(logging.getLogger().handlers):
                fn = getattr(h, "baseFilename", "")
                if fn.startswith(str(self.base)):
                    try:
                        h.close()
                    except Exception:
                        pass
                    logging.getLogger().removeHandler(h)

    def test_smart_recommend_per_camera_ui_and_active_speedtest_note(self):
        """TASK-005 E/B：逐台码率进度/汇总横幅自动填充 Tab2 明细；后台活跃时测速附温和提示。"""
        os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
        import app
        from PySide6.QtWidgets import QApplication

        qapp = QApplication.instance() or QApplication([])

        class _Yk:
            def logged_in(self):
                return True

        class _Board:
            def __init__(self, active=False):
                self.active = active

            def has_active_tasks(self):
                return self.active

        class _Transfer:
            def __init__(self, active=False):
                self.board = _Board(active)

            def release_scheduled_backups(self):
                return 0

        class _FakeMgr:
            def __init__(self, base_dir):
                self.devices_seen = {"cloud": 2, "total": 2}
                self.tmp_dir = str(base_dir)
                self.speed = {}
                self.yk = _Yk()
                self.active = {}
                self.transfer = _Transfer(active=True)
                self.cfg = {
                    "retain_days": 3, "upload_schedule_enabled": False,
                    "upload_start_hour": 0, "upload_end_hour": 8,
                    "upload_workers": 2, "workers": 2, "tmp_max_gb": 5,
                    "cache_max_gb": 10, "min_free_gb": 5,
                    "speedtest_url": camera_backup.DEFAULT_CONFIG["speedtest_url"],
                }

            def get_config(self):
                return dict(self.cfg)

            def set_config(self, patch):
                self.cfg.update(patch)
                return dict(self.cfg)

            def _bitrate_estimate(self):
                return 0.5 * (1 << 30) / 3600.0, {}, "逐台实测"

            def probe_cameras_and_bitrate(self, sample_live=True, progress_cb=None):
                if progress_cb:
                    progress_cb(1, 2, "客厅")
                    progress_cb(2, 2, "门口")
                return {
                    "ok": True,
                    "total_cameras": 2,
                    "cloud_cameras": 2,
                    "gb_per_hour": 0.75,
                    "kbps": 213.0,
                    "bitrate_source": "逐台实测（历史归档实测 + 爱家云回放实测）",
                    "per_camera": [
                        {"mac": "M1", "name": "客厅", "bps": 142000, "kbps": 142.0,
                         "gb_per_hour": 0.5, "gb_per_day": 12.0, "source": "历史归档实测"},
                        {"mac": "M2", "name": "门口", "bps": 284000, "kbps": 284.0,
                         "gb_per_hour": 1.0, "gb_per_day": 24.0, "source": "爱家云回放实测(7秒样本)"},
                    ],
                    "probed_count": 2,
                    "total_gb_per_hour": 1.5,
                    "total_gb_per_day": 36.0,
                }

            def speedtest(self, do_upload=True):
                return {"ok": True, "speed": {"down": 10.7, "up": 4.5}}

        mgr = _FakeMgr(self.base)
        dlg = app.SmartRecommendDialog(None, mgr, lambda: None)
        dlg.show()
        try:
            deadline = time.time() + 2.0
            while time.time() < deadline and "已实测" not in dlg.lbl_cam_probe.text():
                qapp.processEvents()
                time.sleep(0.02)
            qapp.processEvents()
            banner = dlg.lbl_cam_probe.text()
            self.assertIn("已实测 2/2 台云存摄像头", banner)
            self.assertIn("合计约 36.0 GB/天", banner)
            self.assertIn("均 0.75 GB/h/台", banner)
            self.assertIn("最高 门口 1.00 GB/h", banner)
            self.assertEqual(dlg.tbl_est.rowCount(), 2)
            self.assertIn("0.50 GB/h", dlg.tbl_est.item(0, 3).text())
            self.assertIn("KB/s", dlg.tbl_est.item(0, 3).text())
            self.assertIn("12.00 GB", dlg.tbl_est.item(0, 4).text())
            self.assertEqual(dlg.tbl_est.item(0, 6).text(), "历史归档实测")
            self.assertIn("1.00 GB/h", dlg.tbl_est.item(1, 3).text())
            # 进度文案
            dlg._on_probe_progress(3, 10, "门口")
            self.assertIn("正在逐台实测摄像头真实码率 (3/10)", dlg.lbl_cam_probe.text())
            # 活跃任务测速提示
            dlg._run_speedtest_inline()
            deadline = time.time() + 2.0
            while time.time() < deadline and "已更新最新实测" not in dlg.lbl_speed_note.text():
                qapp.processEvents()
                time.sleep(0.02)
            qapp.processEvents()
            self.assertIn("已更新最新实测", dlg.lbl_speed_note.text())
            self.assertIn("测速期间后台有活跃任务", dlg.lbl_speed_note.text())
        finally:
            dlg.close()
            qapp.processEvents()


    def test_task007_download_name_sanitization_and_path_boundary(self):
        """TASK-007 H(P0-1)：下载文件名净化与路径穿越防护。"""
        from direct_transfer import _safe_download_name, _safe_join_under

        self.assertEqual(_safe_download_name("../../evil.txt"), "evil.txt")
        self.assertEqual(_safe_download_name("C:\\evil.txt"), "evil.txt")
        self.assertEqual(_safe_download_name("dir/sub\\a.mp4"), "a.mp4")
        self.assertEqual(_safe_download_name("CON"), "_CON")
        self.assertEqual(_safe_download_name("NUL.txt"), "_NUL.txt")
        for bad in ("", ".", "..", "...", "dir/.."):
            with self.assertRaises(ValueError):
                _safe_download_name(bad)

        base_dir = self.base / "safe_dl"
        safe_path = _safe_join_under(str(base_dir), "..\\..\\evil.txt")
        self.assertEqual(os.path.dirname(os.path.abspath(safe_path)), os.path.abspath(str(base_dir)))
        self.assertEqual(os.path.basename(safe_path), "evil.txt")

        self.transport.download_blobs["https://mock.yun139.test/dl/fid_traversal"] = b"hello"
        final = self.engine.download_file_sync(
            "fid_traversal", "..\\..\\evil.txt", str(base_dir), size=5
        )
        self.assertEqual(os.path.basename(final), "evil.txt")
        self.assertEqual(Path(final).read_bytes(), b"hello")
        self.assertFalse((self.base / "evil.txt").exists())

        resolver = self.engine.get_resolver(self.client)
        for i in range(resolver.DIR_CACHE_MAX + 20):
            resolver._put_dir_cache_locked(f"dir_{i}", [])
        self.assertLessEqual(len(resolver._dir_cache), resolver.DIR_CACHE_MAX)
        for i in range(resolver.PATH_ID_MAX + 50):
            resolver._put_path_id_locked(f"/p_{i}", f"id_{i}")
        self.assertLessEqual(len(resolver._path_id), resolver.PATH_ID_MAX)
        self.assertIn("/", resolver._path_id)

    def test_task007_cloud_fs_orphan_keep_trim_and_shutdown_pools(self):
        """TASK-007 H(P0-2/P1-10)：cloud_fs 孤儿镜像不删除、缓存有界、shutdown 关闭双池。"""
        cf = _load_cloud_fs_with_stubs()
        temp_dir = self.base / "mount_temp_task007"
        temp_dir.mkdir(parents=True)

        class _Client:
            account = "13800138000"

            def list_dir(self, *_a, **_kw):
                return []

        ops = cf.Cloud139Operations(_Client(), "test", str(temp_dir))
        try:
            fp = temp_dir / "1700000000000_test.bin"
            fp.write_bytes(b"X" * 4096)
            now = time.time()
            ent = cf.Entry("fid1", "test.bin", False, 4096, now, now)
            with ops._cache_lock:
                ops._dirs["\\"] = {"items": {"test.bin": ent}, "ts": now, "at": now}

            adopted = ops._adopt_orphan_temps(limit=10, min_age=0)
            self.assertTrue(fp.exists())
            self.assertIn("\\test.bin", adopted)
            task = ops.journal.task("\\test.bin")
            self.assertIsNotNone(task)
            self.assertTrue(task.get("hold"))

            up = temp_dir / "1700000000001_old.uploading"
            up.write_bytes(b"Y" * 128)
            old_ts = time.time() - 1000
            os.utime(up, (old_ts, old_ts))
            ops._adopt_orphan_temps(limit=10, min_age=0)
            self.assertTrue(up.exists())
            up_task = ops.journal.task("\\old.uploading")
            self.assertIsNotNone(up_task)
            self.assertTrue(up_task.get("hold"))

            with ops._cache_lock:
                for i in range(cf.ENTRIES_MAX + 5):
                    e = cf.Entry(f"id{i}", f"p{i}", False, 1)
                    e.last_access = float(i)
                    ops._entries[f"\\p{i}"] = e
                keep = cf.Entry("id_keep", "keep", False, 1)
                keep.last_access = -1.0
                ops._entries["\\keep"] = keep
                ops._opens[999] = SimpleNamespace(path="\\keep")
                neg_now = time.time()
                ops._neg = {
                    f"\\n{i}": neg_now - 50 + (i % 50)
                    for i in range(cf.NEG_MAX + 5)
                }
            ops._trim_caches(now=neg_now)
            self.assertLessEqual(len(ops._entries), cf.ENTRIES_MAX)
            self.assertIn("\\keep", ops._entries)
            self.assertLessEqual(len(ops._neg), cf.NEG_MAX)

            # clear_account_cache 必须拒绝非 token_store.APP_DIR 下的 mount_temp_* 目录
            bad = self.base / "not_a_mount_cache"
            bad.mkdir()
            with self.assertRaises(ValueError):
                cf.clear_account_cache(str(bad))
            with self.assertRaises(ValueError):
                cf.clear_account_cache(str(Path(token_store.APP_DIR) / "other"))
            valid = Path(token_store.APP_DIR) / "mount_temp_ok"
            valid.mkdir(parents=True, exist_ok=True)
            (valid / "junk.bin").write_bytes(b"123")
            (valid / "upload_queue.json").write_text('{"tasks": []}', encoding="utf-8")
            removed, freed = cf.clear_account_cache(str(valid))
            self.assertEqual(removed, 1)
            self.assertEqual(freed, 3)
            self.assertTrue((valid / "upload_queue.json").exists())

            ops.shutdown(wait=False)
            self.assertTrue(ops._upload_pool._shutdown)
            self.assertTrue(ops._net_pool._shutdown)
        finally:
            try:
                ops.shutdown(wait=False)
            except Exception:
                pass

    def test_task007_log_sanitization_phone_mask_and_ffmpeg_stderr(self):
        """TASK-007 H(P1-1/P1-2)：URL query/手机号脱敏、_mask_val 短值掩码、ffmpeg stderr 脱敏。"""
        raw = "err https://cdn.test/live.m3u8?session=abc&sign=xyz phone=13712345678"
        clean = yun139_client.sanitize_log_text(raw)
        self.assertNotIn("session=abc", clean)
        self.assertNotIn("sign=xyz", clean)
        self.assertNotIn("13712345678", clean)
        self.assertIn("137****5678", clean)
        self.assertIn("https://cdn.test/live.m3u8?...", clean)
        self.assertTrue(hasattr(camera_backup, "sanitize_log_text"))
        self.assertTrue(hasattr(ydkj_core, "sanitize_log_text"))
        self.assertEqual(ydkj_core._mask_val("123456"), "1***")
        self.assertEqual(ydkj_core._mask_val(""), "")

        class _Lines:
            def __init__(self, lines=None, delay=0.0):
                self.lines = list(lines or [])
                self.delay = delay
                self.lock = threading.Lock()

            def readline(self):
                if self.delay:
                    time.sleep(self.delay)
                with self.lock:
                    return self.lines.pop(0) if self.lines else b""

        class _FakeProc:
            def __init__(self):
                self.stdout = _Lines([], delay=0.1)
                self.stderr = _Lines([b"https://cdn.test/live.m3u8?session=abc&sign=xyz\n"])
                self.returncode = None

            def poll(self):
                return self.returncode

            def wait(self, timeout=None):
                if self.returncode is None:
                    self.returncode = 0
                return self.returncode

            def kill(self):
                self.returncode = -9

        logs = []
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_sanitize"),
            yk=_FakeYdkjClient(),
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "ffmpeg",
            log_cb=logs.append,
        )
        local_hls = Path(mgr.tmp_dir) / "mock_local.m3u8"
        local_hls.write_text("#EXTM3U\n#EXT-X-ENDLIST\n", encoding="utf-8")
        mgr._fetch_hls_to_local = mock.Mock(return_value=(str(local_hls), 0.0, 0))
        with mock.patch.object(camera_backup.subprocess, "Popen", return_value=_FakeProc()):
            with self.assertRaises(RuntimeError):
                mgr._download({"mac": "AABBCCDDEEFF", "start": 1000, "end": 1001}, idx=0)
        err_lines = [m for m in logs if "ffmpeg stderr" in m]
        self.assertTrue(err_lines)
        joined = "\n".join(err_lines)
        self.assertNotIn("session=abc", joined)
        self.assertNotIn("sign=xyz", joined)
        self.assertIn("?...", joined)

    def test_task007_camera_stop_terminates_all_active_procs(self):
        """TASK-007 H(P1-3)：CameraBackupManager.stop 统一 terminate/kill 全部 _active_procs。"""
        class _Proc:
            def __init__(self):
                self.terminated = False
                self.killed = False
                self.rc = None

            def poll(self):
                return self.rc

            def terminate(self):
                self.terminated = True
                self.rc = 0

            def kill(self):
                self.killed = True
                self.rc = -9

        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_stop_procs"),
            yk=_FakeYdkjClient(),
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "ffmpeg",
            log_cb=lambda _m: None,
        )
        p1, p2 = _Proc(), _Proc()
        mgr._register_proc(p1)
        mgr._register_proc(p2)
        mgr.stop()
        self.assertTrue(p1.terminated)
        self.assertTrue(p2.terminated)
        self.assertFalse(mgr._active_procs)

    def test_task007_state_save_failure_preserves_pending_cache(self):
        """TASK-007 H(P1-4/P1-6)：状态落盘失败保留脏标记；回写账本失败保留本地缓存与续传账本。"""
        data_dir = self.base / "bk_state_fail"
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(data_dir),
            yk=_FakeYdkjClient(),
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "ffmpeg",
            log_cb=lambda _m: None,
        )
        mgr.state_file = os.path.join(str(data_dir), "missing_dir", "archive_state.json")
        mgr._state_dirty = True
        with self.assertRaises(OSError):
            mgr._save_state(force=True)
        self.assertTrue(mgr._state_dirty)

        staged = Path(self.engine.staging_dir) / "cam__客厅__2026-12-15__1000-1030__M1_1000_2800.mp4"
        staged.parent.mkdir(parents=True, exist_ok=True)
        staged.write_bytes(b"Z" * 1024)
        meta = {
            "mac": "M1", "name": "客厅", "dur": 1800, "partial": False,
            "job_key": "M1|1000|2800", "start": 1000, "end": 2800,
        }
        with self.assertRaises(OSError):
            self.engine.upload_file_sync(
                str(staged), "/摄像头回放/客厅/2026-12-15", cloud_name="callback_fail.mp4",
                scope="backup", overwrite_mode="skip_if_larger",
                delete_local_on_success=True, backup_meta=meta,
            )
        self.assertTrue(staged.exists())
        pending = self.engine.journal.pending_tasks(scope="backup")
        self.assertTrue(any(t.get("cloud_name") == "callback_fail.mp4" for t in pending))

    def test_task007_resume_token_expired_and_complete_verify(self):
        """TASK-007 H(P1-6)：续传 TokenExpired 原样抛出；complete_upload 异常但云端完整时按成功处理。"""
        def _seed_resume(path: Path, cloud_name: str, file_id: str, upload_id: str):
            size = path.stat().st_size
            sha = hashlib.sha256(path.read_bytes()).hexdigest().upper()
            jkey = self.engine.journal.make_key(self.client.account, "/" + cloud_name, str(path))
            self.engine.journal.register_intent(
                key=jkey, account=self.client.account, local_path=str(path),
                cloud_dir="/", cloud_name=cloud_name, size=size, parent_id="/",
                scope="backup", overwrite_mode="auto_rename", delete_local_on_success=False,
            )
            self.engine.journal.mark_started(
                key=jkey, account=self.client.account, parent_id="/", sha256=sha,
                file_id=file_id, upload_id=upload_id, part_size=64 * 1024,
            )
            self.engine.journal.mark_part_done(jkey, 1)
            return jkey, size

        f1 = self.base / "resume_token.mp4"
        f1.write_bytes(b"T" * 1024)
        jkey1, _size1 = _seed_resume(f1, "resume_token.mp4", "file_token", "up_token")
        with mock.patch.object(
            self.client, "complete_upload",
            side_effect=yun139_client.TokenExpiredError("401", "登录态已失效", 401),
        ) as comp1, mock.patch.object(
            self.client, "create_upload_task", side_effect=AssertionError("TokenExpired 不应重建上传")
        ) as create1:
            with self.assertRaises(yun139_client.TokenExpiredError):
                self.engine.upload_file_sync(
                    str(f1), "/", cloud_name="resume_token.mp4", scope="backup",
                    overwrite_mode="auto_rename", delete_local_on_success=False,
                )
        self.assertTrue(comp1.called)
        self.assertFalse(create1.called)
        self.assertIn(jkey1, self.engine.journal.tasks)

        f2 = self.base / "resume_verify.mp4"
        f2.write_bytes(b"V" * 1024)
        jkey2, size2 = _seed_resume(f2, "resume_verify.mp4", "file_verify", "up_verify")
        item = {
            "fileId": "file_verify", "name": "resume_verify.mp4", "type": "file",
            "size": size2, "parentFileId": "/",
        }
        self.client.folders["/"] = [item]
        self.client.files_by_id["file_verify"] = item
        with mock.patch.object(
            self.client, "complete_upload", side_effect=RuntimeError("网络中断")
        ) as comp2, mock.patch.object(
            self.client, "create_upload_task", side_effect=AssertionError("已存在云端完整文件不应重建上传")
        ) as create2:
            res = self.engine.upload_file_sync(
                str(f2), "/", cloud_name="resume_verify.mp4", scope="backup",
                overwrite_mode="auto_rename", delete_local_on_success=False,
            )
        self.assertTrue(comp2.called)
        self.assertFalse(create2.called)
        self.assertEqual(res["file_id"], "file_verify")
        self.assertNotIn(jkey2, self.engine.journal.tasks)

    def test_task007_yun139_thread_local_sessions_and_download_range_closes(self):
        """TASK-007 H(P1-7)：Yun139Client 线程独立 Session；download_range 503 重试关闭前响应。"""
        exp = int((time.time() + 86400) * 1000)
        auth = yun139_client.build_authorization("13800138000", f"A|B|C|{exp}|D")
        cli = yun139_client.Yun139Client(auth)
        main_sess = cli._session
        results = []

        def _worker():
            s1 = cli._session
            s2 = cli._session
            results.append((s1 is s2, id(s1), s1))

        threads = [threading.Thread(target=_worker) for _ in range(2)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=2)
        self.assertEqual(len(results), 2)
        self.assertTrue(all(same for same, _sid, _s in results))
        ids = {id(main_sess), results[0][1], results[1][1]}
        self.assertEqual(len(ids), 3)

        class _Resp:
            def __init__(self, code, content=b""):
                self.status_code = code
                self.content = content
                self.closed = False

            def close(self):
                self.closed = True

        class _FakeSess:
            def __init__(self, resps):
                self.resps = list(resps)
                self.calls = []

            def get(self, url, headers=None, timeout=None, stream=True):
                self.calls.append(dict(headers or {}))
                return self.resps.pop(0)

        r1 = _Resp(503)
        r2 = _Resp(206, b"ok")
        fake_sess = _FakeSess([r1, r2])
        cli._session = fake_sess
        with mock.patch("yun139_client.time.sleep", return_value=None):
            out = cli.download_range("https://cdn.test/file", 0, 2)
        self.assertEqual(out, b"ok")
        self.assertTrue(r1.closed)
        self.assertTrue(r2.closed)
        self.assertEqual(len(fake_sess.calls), 2)

    def test_task007_web_login_browser_early_exit_fails_fast(self):
        """TASK-007 H(P1-8)：浏览器窗口提前关闭时网页导入立即返回，不空等整个超时。"""
        import web_login

        class _FakeProc:
            def __init__(self):
                self._polls = iter([None, 1])
                self.terminated = False
                self.killed = False

            def poll(self):
                return next(self._polls, 1)

            def terminate(self):
                self.terminated = True

            def wait(self, timeout=None):
                return 0

            def kill(self):
                self.killed = True

        class _FakeWS:
            def __init__(self, url, timeout=20):
                self.url = url
                self.closed = False

            def call(self, method, params=None, timeout=20):
                return {"result": {"result": {"value": "{}"}}}

            def close(self):
                self.closed = True

        proc = _FakeProc()
        ws_holder = []

        def _make_ws(url, timeout=20):
            ws = _FakeWS(url, timeout)
            ws_holder.append(ws)
            return ws

        with mock.patch.object(web_login, "find_browser", return_value=r"C:\fake\chrome.exe"), \
             mock.patch.object(web_login.subprocess, "Popen", return_value=proc), \
             mock.patch.object(
                 web_login, "_http_json",
                 return_value=[{
                     "type": "page",
                     "url": "https://video.komect.com/ydkj/",
                     "webSocketDebuggerUrl": "ws://127.0.0.1:1234/devtools/page/1",
                 }],
             ), \
             mock.patch.object(web_login, "MiniWS", side_effect=_make_ws):
            t0 = time.time()
            res = web_login.import_tokens(timeout=30, on_log=lambda _m: None)
            elapsed = time.time() - t0
        self.assertLess(elapsed, 2.0)
        self.assertIn("已关闭", res.get("error", ""))
        self.assertTrue(proc.terminated)
        self.assertTrue(ws_holder and ws_holder[0].closed)
        tmp_root = Path(token_store.APP_DIR) / "weblogin_tmp"
        if tmp_root.exists():
            self.assertEqual(os.listdir(tmp_root), [])


    def test_task008_dingtalk_signature_send_redaction_limits_quiet_and_merge(self):
        """TASK-008 E1：钉钉加签/关键词/限流/免打扰/失败合并/冷却/历史脱敏与重发/日报。"""
        import base64 as _b64
        import hashlib as _hashlib
        import hmac as _hmac
        from collections import namedtuple
        from urllib.parse import parse_qs, urlparse
        import dingtalk_notifier as dn

        secret = "SECtest_secret_value"
        token = "ACCESS_TOKEN_SENSITIVE_123"
        hook = f"https://oapi.dingtalk.com/robot/send?access_token={token}"
        ts = 1700000000000
        signed = dn.sign_webhook_url(hook, secret, ts)
        qs = parse_qs(urlparse(signed).query)
        self.assertEqual(qs["access_token"][0], token)
        self.assertEqual(qs["timestamp"][0], str(ts))
        expected_sign = _b64.b64encode(
            _hmac.new(secret.encode("utf-8"), f"{ts}\n{secret}".encode("utf-8"), _hashlib.sha256).digest()
        ).decode("utf-8")
        self.assertEqual(qs["sign"][0], expected_sign)
        self.assertEqual(dn.DingTalkNotifier.sign_webhook_url(hook, secret, ts), signed)

        def make_env(name, clock_box, on_fail=None):
            calls = []
            sessions = []
            logs = []

            def factory():
                sess = SimpleNamespace(closed=False, last_resp=None)

                def post(url, json=None, timeout=None):
                    calls.append((url, dict(json or {}), timeout))
                    resp = SimpleNamespace(status_code=200, content=b"{}", closed=False)
                    resp.json = lambda: {"errcode": 0, "errmsg": "ok"}
                    resp.close = lambda: setattr(resp, "closed", True)
                    sess.last_resp = resp
                    return resp

                sess.post = post

                def close():
                    sess.closed = True

                sess.close = close
                sessions.append(sess)
                return sess

            n = dn.DingTalkNotifier(
                data_dir=str(self.base / name),
                report_provider=lambda d: {
                    "date": d,
                    "kpi": {"expected": 48, "ok": 1, "recovered": 0, "pending": 0, "total_fail": 0,
                            "pull_fail": 0, "up_fail": 0, "total_bytes": 1024, "cameras_count": 1},
                    "per_camera": [{"mac": "M1", "name": "客厅", "expected": 48, "ok": 1, "rate_pct": 2.1}],
                    "records": [],
                },
                sys_status_provider=lambda: {"disk_free_gb": 100.0, "cache_used_gb": 0.2, "cache_max_gb": 10},
                log_cb=logs.append,
                on_failure_notified=on_fail,
                auto_start=False,
                session_factory=factory,
                clock=lambda: clock_box[0],
            )
            return n, calls, sessions, logs

        midday = time.mktime((2026, 12, 18, 12, 0, 0, 0, 0, -1))
        clock = [midday]
        n, calls, sessions, logs = make_env("dt_main", clock)
        cfg = n.update_config({
            "enabled": True, "webhook_url": hook, "secret": secret, "keyword": "监控备份",
            "at_mobiles": "13800138000,13900139000", "fail_threshold": 2,
            "fail_merge_minutes": 5, "quiet_enabled": True, "quiet_start_hour": 23,
            "quiet_end_hour": 7, "ok_cold_done_enabled": True,
        })
        # 配置持久化 + 非法 URL 校验
        self.assertTrue(os.path.isfile(n.config_file))
        self.assertEqual(dn.DingTalkNotifier(str(self.base / "dt_main"), auto_start=False).get_config()["webhook_url"], hook)
        with self.assertRaises(ValueError):
            n.save_config({**cfg, "webhook_url": ""})
        with self.assertRaises(ValueError):
            n.save_config({**cfg, "webhook_url": "ftp://bad.example/hook"})

        # 关键词自动补齐 + 加签 + session/resp 关闭 + 历史脱敏
        self.assertTrue(n.notify_success("cold_done", title="冷备完成", message="ok"))
        self.assertEqual(len(calls), 1)
        sent_url, payload, timeout = calls[0]
        self.assertIn("timestamp=", sent_url)
        self.assertIn("sign=", sent_url)
        self.assertIn(token, sent_url)  # 真实发送 URL 必须带 access_token
        self.assertEqual(timeout, (6, 15))
        self.assertTrue(payload["markdown"]["title"].startswith("[监控备份]"))
        self.assertTrue(sessions[-1].closed)
        self.assertTrue(sessions[-1].last_resp.closed)
        hist = n.list_history(limit=10)
        self.assertEqual(len(hist), 1)
        rec = hist[0]
        for k in ("id", "ts", "category", "title", "markdown", "ok", "errcode", "errmsg",
                  "at_mobiles_masked", "at_all"):
            self.assertIn(k, rec)
        self.assertEqual(rec["category"], "ok_ev")
        self.assertTrue(rec["ok"])
        self.assertEqual(rec["errcode"], 0)
        self.assertEqual(rec["at_mobiles_masked"], "138****8000,139****9000")
        raw_hist = Path(n.history_file).read_text(encoding="utf-8")
        self.assertNotIn(token, raw_hist)
        self.assertNotIn(secret, raw_hist)
        self.assertNotIn("13800138000", raw_hist)

        # 手机号/签名 URL 脱敏 + 紧急告警冷却
        self.assertTrue(n.notify_urgent(
            "auth", title="登录过期",
            message=f"登录失效 {hook} phone=13800138000 secret={secret}",
            details="https://cdn.test/x?sign=abc&token=ZZZ",
        ))
        self.assertEqual(len(calls), 2)
        last_hist = n.list_history(limit=1)[0]
        self.assertEqual(last_hist["category"], "urgent")
        combined_hist = json.dumps(last_hist, ensure_ascii=False)
        for forbidden in (token, secret, "13800138000", "sign=abc", "token=ZZZ"):
            self.assertNotIn(forbidden, combined_hist)
        self.assertIn("138****8000", combined_hist)
        self.assertFalse(n.notify_urgent("auth", message="duplicate within 30m"))
        self.assertEqual(len(calls), 2)

        # 历史重发
        old_id = rec["id"]
        self.assertTrue(n.resend(old_id))
        self.assertEqual(len(calls), 3)
        self.assertGreaterEqual(len(n.list_history(limit=10)), 3)

        # 日报模板与手动发送/同日防重
        self.assertTrue(n.send_daily("2026-12-18", manual=True))
        self.assertEqual(len(calls), 4)
        daily_payload = calls[-1][1]["markdown"]
        self.assertIn("监控备份日报 2026-12-18", daily_payload["text"])
        self.assertIn("客厅", daily_payload["text"])
        self.assertEqual(n.get_config()["last_daily_sent_day"], "2026-12-18")
        n.update_config({"daily_hour": 12, "daily_minute": 0})
        self.assertFalse(n.check_daily(now=midday))
        self.assertEqual(len(calls), 4)

        # 限流：18 条/分钟上限
        clock2 = [midday]
        n2, calls2, sessions2, logs2 = make_env("dt_rate", clock2)
        n2.update_config({"enabled": True, "webhook_url": hook, "secret": secret, "keyword": "监控备份"})
        oks = [n2.notify_success("cold_done", title=f"事件{i}", message="x") for i in range(25)]
        self.assertEqual(sum(1 for x in oks if x), 18)
        self.assertEqual(len(calls2), 18)
        self.assertFalse(oks[-1])
        self.assertTrue(any(r.get("errcode") == "RATE_LIMITED" for r in n2.list_history(limit=50)))
        self.assertTrue(any("限流" in m for m in logs2))

        # 夜间免打扰：普通成功事件被抑制，紧急告警穿透
        night_ts = time.mktime((2026, 12, 18, 23, 30, 0, 0, 0, -1))
        clock3 = [night_ts]
        n3, calls3, sessions3, logs3 = make_env("dt_quiet", clock3)
        n3.update_config({
            "enabled": True, "webhook_url": hook, "secret": secret,
            "quiet_enabled": True, "quiet_start_hour": 23, "quiet_end_hour": 7,
            "at_mobiles": "13800138000",
        })
        self.assertFalse(n3.notify_success("cold_done", title="夜间冷备", message="done"))
        self.assertEqual(len(calls3), 0)
        self.assertTrue(n3.notify_urgent("auth", message="紧急登录过期"))
        self.assertEqual(len(calls3), 1)
        self.assertTrue(any(r.get("errcode") == "QUIET_SKIPPED" for r in n3.list_history(limit=10)))

        # 失败合并阈值 + 合并窗口
        clock4 = [midday]
        evs = []
        n4, calls4, sessions4, logs4 = make_env("dt_fail", clock4, on_fail=lambda es: evs.extend(es))
        n4.update_config({
            "enabled": True, "webhook_url": hook, "secret": secret,
            "keyword": "监控备份", "fail_threshold": 2, "fail_merge_minutes": 5,
        })
        self.assertTrue(n4.notify_failure("pull_fail", "客厅", "12:00 → 12:30", "timeout", mac="M1", start=100, end=200, day="2026-12-18"))
        self.assertEqual(len(calls4), 0)
        self.assertTrue(n4.notify_failure("up_fail", "大门", "12:30 → 13:00", "network", "/x/a.mp4", mac="M2", start=300, end=600, day="2026-12-18"))
        self.assertEqual(len(calls4), 1)
        self.assertEqual(len(evs), 2)
        fail_md = calls4[0][1]["markdown"]["text"]
        self.assertIn("监控备份失败汇总", fail_md)
        self.assertIn("timeout", fail_md)
        self.assertIn("network", fail_md)
        self.assertEqual(n4.list_history(limit=1)[0]["category"], "fail_alert")
        self.assertNotIn(token, Path(n4.history_file).read_text(encoding="utf-8"))
        self.assertNotIn(secret, Path(n4.history_file).read_text(encoding="utf-8"))

        clock5 = [midday]
        n5, calls5, _s5, _l5 = make_env("dt_fail_window", clock5)
        n5.update_config({
            "enabled": True, "webhook_url": hook, "secret": secret,
            "keyword": "监控备份", "fail_threshold": 20, "fail_merge_minutes": 1,
        })
        self.assertTrue(n5.notify_failure("pull_fail", "客厅", "12:00 → 12:30", "timeout"))
        self.assertEqual(len(calls5), 0)
        clock5[0] = midday + 61
        self.assertTrue(n5.flush_failures(force=False))
        self.assertEqual(len(calls5), 1)

        # 后台调度线程可优雅停止
        n6 = dn.DingTalkNotifier(str(self.base / "dt_thread"), auto_start=True, session_factory=lambda: sessions2[-1] if sessions2 else None)
        t0 = time.time()
        n6.stop()
        self.assertLess(time.time() - t0, 2.0)

    def test_task008_failed_uploads_move_preserve_and_crash_recovery(self):
        """TASK-008 E2：失败切片移入 failed_uploads、账本断点保留、重启认领落云清理、双目录缓存统计。"""
        logs = []
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t8_failed"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            log_cb=logs.append,
        )
        a = int(time.mktime(time.strptime("2026-12-18 12:30:00", "%Y-%m-%d %H:%M:%S")))
        b = a + 1800
        mac = "AABBCCDDEEFF"
        staged = Path(self.engine.staging_dir) / f"cam__大门高柱__2026-12-18__1230-1300__{mac}_{a}_{b}.mp4"
        staged.write_bytes(os.urandom(128 * 1024))  # 2 片（64KB/片）
        self.assertTrue(Path(self.engine.failed_dir).is_dir())

        # 模拟第 1 片成功、第 2 片持续失败 -> 自动退避并移入 failed_uploads
        self.transport.fail_on_url_substr = "/2"
        self.engine.RETRY_BASE_SEC = 60.0
        meta = {
            "job_key": f"{mac}|{a}|{b}", "mac": mac, "start": a, "end": b,
            "name": "大门高柱", "dur": 1800, "partial": False,
        }
        with mock.patch("direct_transfer.time.sleep", return_value=None):
            self.engine.enqueue_staged_backup(
                staged_path=str(staged),
                cloud_dir_path="/摄像头回放/大门高柱/2026-12-18",
                cloud_name="1230-1300.mp4",
                account=self.client.account,
                backup_meta=meta,
            )
            deadline = time.time() + 5.0
            failed_file = None
            while time.time() < deadline:
                files = [f for f in os.listdir(self.engine.failed_dir) if f.endswith(".mp4")]
                log_ok = any(r.get("status") == "up_fail" and r.get("local_path") for r in mgr.log_tail(limit=20))
                if files and not staged.exists() and log_ok:
                    failed_file = Path(self.engine.failed_dir) / files[0]
                    break
                time.sleep(0.05)
        self.assertIsNotNone(failed_file, "失败 MP4 必须自动移入 failed_uploads")
        self.assertFalse(staged.exists())
        fname = failed_file.name
        self.assertTrue(fname.endswith(".mp4"))
        self.assertIn("2026-12-18", fname)
        self.assertIn("大门高柱", fname)
        self.assertIn("1230-1300", fname)
        self.assertIn(mac, fname)
        self.assertIn(f"_{a}_{b}", fname)

        # 账本 local_path 更新但断点 file_id/upload_id/parts_done/sha256 保留
        pending = self.engine.journal.pending_tasks(scope="backup")
        self.assertEqual(len(pending), 1)
        jt = pending[0]
        self.assertEqual(os.path.abspath(jt["local_path"]), os.path.abspath(str(failed_file)))
        self.assertEqual(jt["parts_done"], [1])
        self.assertTrue(jt["file_id"])
        self.assertTrue(jt["upload_id"])
        self.assertTrue(jt["sha256"])
        # board 任务 local_path 同步更新
        rows = [r for r in self.board.snapshot(scope="backup") if r.get("direction") == "上传"]
        self.assertTrue(any(os.path.abspath(r.get("local_path") or "") == os.path.abspath(str(failed_file)) for r in rows))
        # 失败回调写入 up_fail 分类日志
        self.assertTrue(any(r.get("status") == "up_fail" and r.get("local_path") for r in mgr.log_tail(limit=20)))

        # pending_cache_bytes 同时统计 pending_uploads 与 failed_uploads
        pending_extra = Path(self.engine.staging_dir) / "extra_pending.bin"
        pending_extra.write_bytes(b"P" * 1024)
        self.assertEqual(
            mgr.pending_cache_bytes(),
            failed_file.stat().st_size + 1024,
        )
        cinfo = self.engine.cache_summary()
        self.assertEqual(cinfo["staged_bytes"], failed_file.stat().st_size + 1024)
        pending_extra.unlink(missing_ok=True)

        # 模拟软件崩溃重启：停掉旧引擎，网络恢复，engine2 自动认领 failed_uploads 并续传
        self.engine.stop()
        self.transport.fail_on_url_substr = ""
        self.transport.put_calls.clear()
        board2 = direct_transfer.TransferBoard(self.stats)
        engine2 = direct_transfer.DirectTransferEngine(
            data_dir=str(self.base),
            board=board2,
            client_getter=lambda _acc=None: self.client,
            max_workers=1,
        )
        mgr2 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t8_failed"),
            yk=yk,
            transfer_engine=engine2,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            log_cb=logs.append,
        )
        try:
            rec = engine2.recover_pending_tasks()
            self.assertEqual(rec["uploads"], 1)
            deadline = time.time() + 5.0
            while time.time() < deadline and (failed_file.exists() or f"{mac}|{a}|{b}" not in mgr2.state["done"]):
                time.sleep(0.05)
            self.assertFalse(failed_file.exists(), "续传落云后必须自动清理 failed_uploads 文件")
            self.assertEqual([f for f in os.listdir(engine2.failed_dir) if f.endswith(".mp4")], [])
            self.assertIn(f"{mac}|{a}|{b}", mgr2.state["done"])
            self.assertEqual(mgr2.state["done"][f"{mac}|{a}|{b}"]["cloud"], "ok")
            # 只补传失败的第 2 片，未重传第 1 片
            self.assertEqual(len(self.transport.put_calls), 1)
            self.assertTrue(self.transport.put_calls[0].endswith("/2"))
        finally:
            engine2.stop()

    def test_task008_daily_report_timeline48_csv_and_retry_apis(self):
        """TASK-008 E3：日报聚合 5 项 KPI、异常摄像头置顶、timeline_48、CSV BOM 与重传 API。"""
        yk = _FakeYdkjClient()
        names = {"M_OK": "客厅", "M_FAIL": "大门"}
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t8_report"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            names_getter=lambda: dict(names),
            log_cb=lambda _m: None,
        )
        date = time.strftime("%Y-%m-%d", time.localtime(time.time() - 86400))
        day0, _day1 = mgr._day_range(date)
        # 客厅：ok + recovered + 先失败后成功（最终 recovered）
        mgr._append_log({"ts": day0 + 10, "mac": "M_OK", "name": "客厅", "start": day0, "end": day0 + 1800,
                         "slice": "00:00 → 00:30", "bytes": 1000, "elapsed": 1.2, "status": "ok",
                         "source": "continuous", "remote": "/摄像头回放/客厅/x1.mp4"})
        mgr._append_log({"ts": day0 + 2000, "mac": "M_OK", "name": "客厅", "start": day0 + 1800, "end": day0 + 3600,
                         "slice": "00:30 → 01:00", "bytes": 2000, "elapsed": 2.0, "status": "recovered",
                         "source": "recovered", "remote": "/摄像头回放/客厅/x2.mp4"})
        mgr._append_log({"ts": day0 + 3600, "mac": "M_OK", "name": "客厅", "start": day0 + 3600, "end": day0 + 5400,
                         "slice": "01:00 → 01:30", "bytes": 0, "status": "pull_fail", "err": "timeout"})
        mgr._append_log({"ts": day0 + 3700, "mac": "M_OK", "name": "客厅", "start": day0 + 3600, "end": day0 + 5400,
                         "slice": "01:00 → 01:30", "bytes": 3000, "status": "ok", "source": "continuous",
                         "remote": "/摄像头回放/客厅/x3.mp4"})
        # 大门：pull_fail + up_fail（未解决）
        mgr._append_log({"ts": day0 + 5000, "mac": "M_FAIL", "name": "大门", "start": day0, "end": day0 + 1800,
                         "slice": "00:00 → 00:30", "bytes": 0, "status": "pull_fail", "err": "stream timeout"})
        mgr._append_log({"ts": day0 + 6000, "mac": "M_FAIL", "name": "大门", "start": day0 + 1800, "end": day0 + 3600,
                         "slice": "00:30 → 01:00", "bytes": 0, "status": "up_fail", "err": "network down",
                         "local_path": "/x/failed.mp4"})

        dates = mgr.list_available_record_dates()
        self.assertIn(date, dates)
        self.assertIn(time.strftime("%Y-%m-%d"), dates)
        report = mgr.get_daily_upload_report(date)
        self.assertEqual(report["date"], date)
        self.assertIn(date, report["available_dates"])
        kpi = report["kpi"]
        self.assertEqual(kpi["ok"], 1)       # 客厅第一片 ok；第二片 recovered；第三片失败被成功覆盖为 recovered
        self.assertEqual(kpi["recovered"], 2)
        self.assertEqual(kpi["pending"], 0)
        self.assertEqual(kpi["pull_fail"], 1)
        self.assertEqual(kpi["up_fail"], 1)
        self.assertEqual(kpi["total_fail"], 2)
        self.assertEqual(kpi["total_bytes"], 6000)
        self.assertEqual(kpi["cameras_count"], 2)
        self.assertEqual(kpi["expected"], 96)  # 历史整天 48 槽 × 2 台

        cams = report["per_camera"]
        self.assertEqual(cams[0]["name"], "大门", "有失败/缺片的摄像头必须置顶")
        self.assertEqual(cams[0]["fail"], 2)
        self.assertEqual(cams[1]["name"], "客厅")
        for c in cams:
            self.assertEqual(len(c["timeline_48"]), 48)
            self.assertEqual(c["expected"], 48)
            for k in ("mac", "name", "expected", "ok", "recovered", "pending", "fail", "bytes", "rate_pct", "timeline_48"):
                self.assertIn(k, c)
        tl_ok = cams[1]["timeline_48"]
        self.assertEqual(tl_ok[0], "ok")
        self.assertEqual(tl_ok[1], "recovered")
        self.assertEqual(tl_ok[2], "recovered")
        self.assertEqual(tl_ok[3], "empty")
        tl_fail = cams[0]["timeline_48"]
        self.assertEqual(tl_fail[0], "fail")
        self.assertEqual(tl_fail[1], "fail")
        self.assertEqual(tl_fail[2], "empty")

        recs = report["records"]
        self.assertEqual(len(recs), 5)
        for r in recs:
            for k in ("ts", "time_str", "mac", "name", "start", "end", "slice", "source", "bytes",
                      "elapsed", "status", "cloud_path", "local_path", "err", "retry_hint", "dingtalk_notified"):
                self.assertIn(k, r)
        self.assertEqual([r["end"] for r in recs], sorted([r["end"] for r in recs], reverse=True))
        recovered_from_fail = [r for r in recs if r["mac"] == "M_OK" and r["start"] == day0 + 3600][0]
        self.assertEqual(recovered_from_fail["status"], "recovered")
        self.assertIn("failed_folder", report)
        self.assertEqual(set(report["failed_folder"].keys()), {"path", "file_count", "total_bytes"})

        # CSV UTF-8-BOM 导出
        csv_path = self.base / "report.csv"
        n = mgr.export_daily_csv(recs, str(csv_path))
        self.assertEqual(n, len(recs))
        raw = csv_path.read_bytes()
        self.assertTrue(raw.startswith(b"\xef\xbb\xbf"))
        import csv as _csv
        with open(csv_path, "r", encoding="utf-8-sig", newline="") as f:
            rows = list(_csv.reader(f))
        self.assertEqual(
            rows[0],
            ["记录时间", "摄像头", "录像时段", "归档来源", "状态", "大小", "耗时", "云盘路径", "本地路径", "失败原因"],
        )
        self.assertEqual(len(rows), 1 + len(recs))

        # 重传 API：清除拉流失败冷却并重新入队
        key = f"M_FAIL|{day0}|{day0 + 1800}"
        with mgr.lock:
            mgr.state["fail"][key] = {
                "count": 2, "last": time.time(), "fail_until": time.time() + 999, "name": "大门",
            }
            mgr._state_dirty = True
        mgr._save_state(force=True)
        with mock.patch.object(mgr, "_ensure_workers"):
            triggered = mgr.retry_failed_for_day(date, mac="M_FAIL")
        self.assertGreaterEqual(triggered, 1)
        self.assertNotIn(key, mgr.state["fail"])
        self.assertIn(key, mgr.queued)
        # retry_single_slice 对普通失败切片清冷却并入队
        key2 = f"M_FAIL|{day0 + 1800}|{day0 + 3600}"
        with mgr.lock:
            mgr.state["fail"][key2] = {"count": 1, "last": time.time(), "fail_until": time.time() + 99, "name": "大门"}
            mgr._state_dirty = True
        with mock.patch.object(mgr, "_ensure_workers"):
            self.assertTrue(mgr.retry_single_slice("M_FAIL", day0 + 1800, day0 + 3600))
        self.assertNotIn(key2, mgr.state["fail"])

    def test_task008_dingtalk_dialog_and_mainwindow_nav_offscreen(self):
        """TASK-008 E4：钉钉设置 3 Tab 离屏无裁切/保存加载一致；主窗口 6 导航页切换与上传记录页几何。"""
        os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
        import logging
        import app
        from PySide6.QtCore import Qt
        from PySide6.QtWidgets import QApplication

        qapp = QApplication.instance() or QApplication([])
        try:
            # ---- DingTalkSettingsDialog ----
            notifier = app.DingTalkNotifier(str(self.base / "dt_dlg"), auto_start=False)
            notifier.update_config({"webhook_url": "https://oapi.dingtalk.com/robot/send?access_token=tok"})
            saved = []
            dlg = app.DingTalkSettingsDialog(None, notifier, lambda: saved.append(True))
            dlg.show()
            qapp.processEvents()
            try:
                self.assertTrue(bool(dlg.windowFlags() & Qt.MSWindowsFixedSizeDialogHint))
                self.assertEqual((dlg.width(), dlg.height()), (680, 595))
                self.assertLessEqual(dlg.minimumSizeHint().width(), dlg.width())
                self.assertLessEqual(dlg.minimumSizeHint().height(), dlg.height())
                self.assertLessEqual(dlg.layout().minimumSize().width(), dlg.width())
                self.assertLessEqual(dlg.layout().minimumSize().height(), dlg.height())
                self.assertEqual(dlg.tabs.count(), 3)
                self.assertEqual(
                    [dlg.tabs.tabText(i) for i in range(3)],
                    ["1. 机器人连接与安全", "2. 分类推送策略与免打扰", "3. 钉钉卡片消息预览"],
                )
                for i in range(3):
                    dlg.tabs.setCurrentIndex(i)
                    qapp.processEvents()
                    page = dlg.tabs.widget(i)
                    self.assertLessEqual(page.minimumSizeHint().width(), page.width(), f"Tab{i} 宽度裁切")
                    self.assertLessEqual(page.minimumSizeHint().height(), page.height(), f"Tab{i} 高度裁切")
                    self.assertLessEqual(page.layout().minimumSize().width(), page.width(), f"Tab{i} 布局宽度裁切")
                    self.assertLessEqual(page.layout().minimumSize().height(), page.height(), f"Tab{i} 布局高度裁切")
                self.assertIn("监控备份日报", dlg.txt_preview.toPlainText())

                # 修改并保存，再新建弹窗验证加载一致
                dlg.chk_enabled.setChecked(True)
                dlg.ed_webhook.setText("https://oapi.dingtalk.com/robot/send?access_token=abc")
                dlg.ed_secret.setText("SECdialog_secret")
                dlg._toggle_secret()
                self.assertEqual(dlg.ed_secret.echoMode(), app.QLineEdit.Normal)
                dlg._toggle_secret()
                self.assertEqual(dlg.ed_secret.echoMode(), app.QLineEdit.Password)
                dlg.ed_keyword.setText("监控备份自定义")
                dlg.sp_daily_hour.setValue(7)
                dlg.sp_daily_minute.setValue(45)
                dlg.cmb_daily_scope.setCurrentIndex(1)
                dlg.chk_fail_pull.setChecked(False)
                dlg.sp_fail_merge.setValue(9)
                dlg.sp_fail_threshold.setValue(4)
                dlg.ed_at_mobiles.setText("13800138000")
                dlg.chk_at_all.setChecked(True)
                dlg.chk_ok_slice.setChecked(True)
                dlg.sp_quiet_start.setValue(22)
                dlg.sp_quiet_end.setValue(6)
                with mock.patch.object(app.QMessageBox, "critical") as crit:
                    dlg._save()
                    self.assertFalse(crit.called)
                self.assertTrue(saved)
                cfg = notifier.get_config()
                self.assertTrue(cfg["enabled"])
                self.assertEqual(cfg["secret"], "SECdialog_secret")
                self.assertEqual(cfg["keyword"], "监控备份自定义")
                self.assertEqual((cfg["daily_hour"], cfg["daily_minute"]), (7, 45))
                self.assertEqual(cfg["daily_scope"], "today")
                self.assertFalse(cfg["fail_pull_enabled"])
                self.assertEqual((cfg["fail_merge_minutes"], cfg["fail_threshold"]), (9, 4))
                self.assertEqual(cfg["at_mobiles"], "13800138000")
                self.assertTrue(cfg["at_all"])
                self.assertTrue(cfg["ok_each_slice_enabled"])
                self.assertEqual((cfg["quiet_start_hour"], cfg["quiet_end_hour"]), (22, 6))

                dlg2 = app.DingTalkSettingsDialog(None, notifier, lambda: None)
                dlg2.show()
                qapp.processEvents()
                self.assertTrue(dlg2.chk_enabled.isChecked())
                self.assertEqual(dlg2.ed_webhook.text(), cfg["webhook_url"])
                self.assertEqual(dlg2.ed_secret.text(), "SECdialog_secret")
                self.assertEqual(dlg2.ed_keyword.text(), "监控备份自定义")
                self.assertEqual(dlg2.cmb_daily_scope.currentData(), "today")
                self.assertFalse(dlg2.chk_fail_pull.isChecked())
                self.assertEqual(dlg2.sp_fail_merge.value(), 9)
                self.assertEqual(dlg2.sp_fail_threshold.value(), 4)
                self.assertTrue(dlg2.chk_at_all.isChecked())
                self.assertTrue(dlg2.chk_ok_slice.isChecked())
                dlg2.close()
            finally:
                try:
                    dlg.close()
                except Exception:
                    pass
                qapp.processEvents()

            # ---- MainWindow 6 个导航页 + 上传记录页几何 ----
            ui_data = self.base / "ui_data"
            with mock.patch.object(app, "DATA_DIR", ui_data):
                win = app.MainWindow()
                win.show()
                qapp.processEvents()
                try:
                    self.assertEqual(len(win._nav_btns), 6)
                    self.assertEqual(
                        [b.text().strip() for b in win._nav_btns],
                        ["云盘文件", "监控备份", "上传记录", "传输队列", "本地挂载", "账号与日志"],
                    )
                    self.assertEqual(win.stack.count(), 6)
                    for i in range(6):
                        win._switch_page(i)
                        qapp.processEvents()
                        self.assertEqual(win.stack.currentIndex(), i)
                    win._switch_page(2)
                    qapp.processEvents()
                    self.assertEqual(win.ur_tabs.count(), 4)
                    self.assertEqual(win.ur_tabs.tabText(0), "1. 按摄像头汇总（24h覆盖轴）")
                    self.assertEqual(win.ur_tabs.tabText(1), "2. 逐片上传流水（多维筛选）")
                    self.assertEqual(win.ur_tabs.tabText(2), "3. 失败与异常中心")
                    self.assertEqual(win.ur_tabs.tabText(3), "4. 钉钉推送历史")
                    self.assertEqual(len(win.ur_kpi_labels), 5)
                    self.assertIn("failed_uploads", win.lbl_ur_failed_banner.text())
                    self.assertTrue(Path(win.data_dir, "failed_uploads").is_dir())
                    page = win.stack.widget(2)
                    self.assertLessEqual(page.minimumSizeHint().width(), page.width(), "上传记录页宽度裁切")
                    self.assertLessEqual(page.minimumSizeHint().height(), page.height(), "上传记录页高度裁切")
                    self.assertLessEqual(page.layout().minimumSize().width(), page.width())
                    self.assertLessEqual(page.layout().minimumSize().height(), page.height())
                    for i in range(win.ur_tabs.count()):
                        win.ur_tabs.setCurrentIndex(i)
                        qapp.processEvents()
                        p = win.ur_tabs.widget(i)
                        self.assertLessEqual(p.minimumSizeHint().width(), p.width(), f"上传记录子视图{i}宽度裁切")
                        self.assertLessEqual(p.minimumSizeHint().height(), p.height(), f"上传记录子视图{i}高度裁切")
                    bar = app.Timeline24hBar()
                    bar.set_cells(["ok", "recovered", "pending", "fail"] + ["empty"] * 44)
                    self.assertEqual(len(bar.cells), 48)
                    tip = app.Timeline24hBar._cell_tooltip(1, bar.cells[1])
                    self.assertIn("00:30–01:00", tip)
                    self.assertIn("补传成功", tip)
                finally:
                    win._force_quit = True
                    try:
                        win.close()
                    except Exception:
                        pass
                    qapp.processEvents()
                    try:
                        win._shutdown_engines()
                    except Exception:
                        pass
        finally:
            for h in list(logging.getLogger().handlers):
                fn = getattr(h, "baseFilename", "")
                if fn.startswith(str(self.base)):
                    try:
                        h.close()
                    except Exception:
                        pass
                    logging.getLogger().removeHandler(h)


    def test_task008_dingtalk_daily_scheduler_template_and_preview(self):
        """TASK-008 E1 补充：定时日报到点触发/同日防重、模板渲染与每日附加开关。"""
        import dingtalk_notifier as dn

        calls = []
        sessions = []

        def factory():
            sess = SimpleNamespace(closed=False, last_resp=None)

            def post(url, json=None, timeout=None):
                calls.append((url, dict(json or {}), timeout))
                resp = SimpleNamespace(status_code=200, content=b"{}", closed=False)
                resp.json = lambda: {"errcode": 0, "errmsg": "ok"}
                resp.close = lambda: setattr(resp, "closed", True)
                sess.last_resp = resp
                return resp

            sess.post = post
            sess.close = lambda: setattr(sess, "closed", True)
            sessions.append(sess)
            return sess

        clock = [time.mktime((2026, 12, 18, 8, 30, 0, 0, 0, -1))]
        report = {
            "date": "2026-12-18",
            "available_dates": ["2026-12-18"],
            "kpi": {"expected": 48, "ok": 46, "recovered": 1, "pending": 0,
                    "pull_fail": 1, "up_fail": 0, "total_fail": 1,
                    "total_bytes": 12345678, "cameras_count": 1},
            "per_camera": [{"mac": "M1", "name": "客厅", "expected": 48, "ok": 46,
                            "recovered": 1, "pending": 0, "fail": 1, "bytes": 12345678,
                            "rate_pct": 97.9, "timeline_48": ["ok"] * 48}],
            "records": [{"name": "客厅", "slice": "10:00 → 10:30", "status": "pull_fail",
                         "err": "https://cdn.test/a?session=secret 13800138000 超时"}],
            "failed_folder": {"path": "/x", "file_count": 0, "total_bytes": 0},
        }
        n = dn.DingTalkNotifier(
            data_dir=str(self.base / "dt_daily"),
            report_provider=lambda d: report,
            sys_status_provider=lambda: {"disk_free_gb": 88.5, "cache_used_gb": 0.5,
                                         "cache_max_gb": 10, "pending_tasks": 0, "auth_ok": True},
            auto_start=False,
            session_factory=factory,
            clock=lambda: clock[0],
            log_cb=lambda _m: None,
        )
        n.update_config({
            "enabled": True, "webhook_url": "https://oapi.dingtalk.com/robot/send?access_token=dtok",
            "secret": "SECdaily", "keyword": "监控备份",
            "daily_enabled": True, "daily_hour": 8, "daily_minute": 30, "daily_scope": "today",
            "daily_include_cameras": True, "daily_include_failures": True, "daily_include_system": True,
            "quiet_enabled": True, "quiet_start_hour": 23, "quiet_end_hour": 7,
        })
        title, md = dn.render_daily_markdown(report, n.sys_status_provider())
        self.assertIn("监控备份日报 2026-12-18", title)
        self.assertIn("应传切片：48", md)
        self.assertIn("客厅", md)
        self.assertIn("https://cdn.test/a?...", md)
        self.assertNotIn("session=secret", md)
        self.assertNotIn("13800138000", md)
        self.assertIn("138****8000", md)
        self.assertIn("磁盘剩余：88.5 GB", md)

        # 到点触发一次，第二次同日不再重复
        self.assertTrue(n.check_daily(now=clock[0]))
        self.assertEqual(len(calls), 1)
        self.assertEqual(n.get_config()["last_daily_sent_day"], "2026-12-18")
        self.assertFalse(n.check_daily(now=clock[0] + 30))
        self.assertEqual(len(calls), 1)
        sent = calls[0][1]["markdown"]
        self.assertIn("监控备份日报 2026-12-18", sent["title"])
        self.assertIn("监控备份", sent["title"])  # 关键词补齐
        self.assertEqual(n.list_history(limit=5)[0]["category"], "daily")

        # 日报附加开关：关闭摄像头/失败/系统状态后不渲染对应块
        n.update_config({"daily_include_cameras": False, "daily_include_failures": False,
                         "daily_include_system": False, "last_daily_sent_day": ""})
        # 清掉此前的 daily 历史以便观察新发送
        clock[0] += 86400
        self.assertTrue(n.send_daily("2026-12-18", manual=True))
        text2 = calls[-1][1]["markdown"]["text"]
        self.assertNotIn("摄像头概览", text2)
        self.assertNotIn("失败与异常", text2)
        self.assertNotIn("系统状态", text2)

    def test_task008_retry_all_failed_and_ledger_local_path_preserve(self):
        """TASK-008 B 补充：journal.update_local_path 保留断点；retry_all_failed_backups 从 failed_uploads 续传并清理。"""
        mac = "112233445566"
        a = int(time.mktime(time.strptime("2026-12-18 13:00:00", "%Y-%m-%d %H:%M:%S")))
        b = a + 1800
        # 1) update_local_path 保留 file_id/upload_id/parts_done/sha256
        f = self.base / "ledger_old.mp4"
        f.write_bytes(b"L" * 1024)
        jkey = self.engine.journal.make_key(self.client.account, "/摄像头回放/客厅/2026-12-18/1300-1330.mp4", str(f))
        self.engine.journal.register_intent(
            key=jkey, account=self.client.account, local_path=str(f), cloud_dir="/摄像头回放/客厅/2026-12-18",
            cloud_name="1300-1330.mp4", size=1024, scope="backup", overwrite_mode="skip_if_larger",
            delete_local_on_success=True, backup_meta={"mac": mac, "start": a, "end": b, "name": "客厅"},
        )
        self.engine.journal.mark_started(
            key=jkey, account=self.client.account, parent_id="/", sha256="ABC123",
            file_id="fid_keep", upload_id="up_keep", part_size=1024,
        )
        self.engine.journal.mark_part_done(jkey, 1)
        fnew = self.base / "ledger_new.mp4"
        self.assertTrue(self.engine.journal.update_local_path(jkey, str(fnew)))
        row = self.engine.journal.tasks[jkey]
        self.assertEqual(row["file_id"], "fid_keep")
        self.assertEqual(row["upload_id"], "up_keep")
        self.assertEqual(row["parts_done"], [1])
        self.assertEqual(row["sha256"], "ABC123")
        self.assertEqual(os.path.abspath(row["local_path"]), os.path.abspath(str(fnew)))
        self.engine.journal.finish(jkey)

        # 2) _build_failed_filename 可读命名
        fn = self.engine._build_failed_filename(
            {"mac": mac, "start": a, "end": b, "name": "大门高柱"}, str(f)
        )
        self.assertTrue(fn.endswith(".mp4"))
        self.assertIn("2026-12-18", fn)
        self.assertIn("大门高柱", fn)
        self.assertIn("1300-1330", fn)
        self.assertIn(mac, fn)
        self.assertNotIn("/", fn)
        self.assertNotIn(":", fn)
        # 兼容两种孤儿文件名格式匹配
        self.assertIsNotNone(self.engine._ORPHAN_RE.match(fn))
        self.assertIsNotNone(self.engine._ORPHAN_RE.match(f"bk_{mac}_{a}_{b}.mp4"))

        # 3) 模拟退避失败后 retry_all_failed_backups 立即重传并清理 failed_uploads
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_retry_all"),
            yk=_FakeYdkjClient(),
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            log_cb=lambda _m: None,
        )
        staged = Path(self.engine.staging_dir) / f"cam__客厅__2026-12-18__1300-1330__{mac}_{a}_{b}.mp4"
        staged.write_bytes(os.urandom(64 * 1024))
        self.transport.fail_on_url_substr = "/1"
        self.engine.RETRY_BASE_SEC = 300.0
        meta = {"job_key": f"{mac}|{a}|{b}", "mac": mac, "start": a, "end": b,
                "name": "客厅", "dur": 1800, "partial": False}
        with mock.patch("direct_transfer.time.sleep", return_value=None):
            tid = self.engine.enqueue_staged_backup(
                staged_path=str(staged), cloud_dir_path="/摄像头回放/客厅/2026-12-18",
                cloud_name="1300-1330.mp4", account=self.client.account, backup_meta=meta,
            )
            deadline = time.time() + 5.0
            failed_file = None
            while time.time() < deadline:
                files = [x for x in os.listdir(self.engine.failed_dir) if x.endswith(".mp4")]
                st_task = (self.board.get_task(tid) or {}).get("state")
                with self.engine._jobs_lock:
                    in_failed_q = tid in self.engine._failed_jobs
                if files and not staged.exists() and st_task == "failed" and in_failed_q:
                    failed_file = Path(self.engine.failed_dir) / files[0]
                    break
                time.sleep(0.02)
        self.assertIsNotNone(failed_file)
        self.assertEqual((self.board.get_task(tid) or {}).get("state"), "failed")
        self.transport.fail_on_url_substr = ""
        self.transport.put_calls.clear()
        n = self.engine.retry_all_failed_backups(mac=mac)
        self.assertEqual(n, 1)
        deadline = time.time() + 5.0
        while time.time() < deadline and failed_file.exists():
            time.sleep(0.05)
        self.assertFalse(failed_file.exists())
        self.assertEqual(self.engine.get_failed_folder_stats()["file_count"], 0)
        self.assertEqual([x for x in self.engine.journal.pending_tasks() if x.get("key") == jkey], [])
        self.assertTrue(self.transport.put_calls, "应触发真实分片 PUT 重传")
        self.assertIn(f"{mac}|{a}|{b}", mgr.state["done"])


    def test_task009_dual_window_sampling_and_out_time_fallback(self):
        """TASK-009 C1：上午+下午双时段各 20 秒采样、加权算码率、安全参数、out_time_us 兜底、.ts 清理。"""
        now = time.time()
        lt = time.localtime(now)
        day_mid = int(time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1)))
        m_s, m_e = day_mid + 10 * 3600, day_mid + 11 * 3600  # 10:00–11:00
        a_s, a_e = day_mid + 15 * 3600, day_mid + 16 * 3600  # 15:00–16:00
        yk = _FakeYdkjClient()
        channel_calls = []
        yk.get_playback_channels = lambda mac, start, end: (
            channel_calls.append((mac, start, end)) or [
                {"start_time": m_s, "end_time": m_e},
                {"start_time": a_s, "end_time": a_e},
            ]
        )
        pb_calls = []
        yk.create_playback = lambda mac, s, e: (
            pb_calls.append((mac, s // 1000, e // 1000)) or {"url": "https://mock.komect.test/pb.m3u8"}
        )
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t9_dual"), yk=yk, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=lambda _m: None,
        )
        local_hls = Path(mgr.tmp_dir) / "mock_local.m3u8"
        local_hls.write_text("#EXTM3U\n#EXT-X-ENDLIST\n", encoding="utf-8")
        fetch_calls = []

        def fake_fetch(url, work_dir, **kw):
            fetch_calls.append((url, work_dir, dict(kw)))
            return str(local_hls), 20.0, 1000

        run_cmds = []

        def fake_run(cmd, **kw):
            run_cmds.append(list(cmd))
            clip = int(cmd[cmd.index("-t") + 1])
            bps = (100 * 1024.0) if len(run_cmds) == 1 else (300 * 1024.0)
            Path(cmd[-1]).write_bytes(b"S" * int(clip * bps))
            return 0, b"out_time_us=20000000\nprogress=end\n", b""

        with mock.patch.object(mgr, "_fetch_hls_to_local", side_effect=fake_fetch), \
             mock.patch.object(mgr, "_run_subprocess", side_effect=fake_run), \
             mock.patch.object(mgr, "_probe_video_codec", return_value=("h264", "aac", 20.0)):
            bps, src, reason = mgr._sample_one_camera_bps("M1", name="客厅", target_secs=20)
        self.assertEqual(reason, "")
        self.assertAlmostEqual(bps, 204800.0, delta=1024)
        self.assertIn("双时段白天实测", src)
        self.assertIn("40秒", src)
        self.assertEqual(len(channel_calls), 1)
        self.assertAlmostEqual(channel_calls[0][1], now - 86400, delta=5)
        self.assertAlmostEqual(channel_calls[0][2], now - 600, delta=5)
        self.assertEqual(len(pb_calls), 2)
        self.assertEqual(len(run_cmds), 2)
        self.assertEqual(len(fetch_calls), 2, "双时段应调用两次 Python HLS 拉流")
        for _u, _wd, kw in fetch_calls:
            self.assertEqual(kw.get("max_seconds"), 20.0)
            self.assertEqual(kw.get("timeout"), 20.0)
        for (mac, s, e), cmd in zip(pb_calls, run_cmds):
            self.assertEqual(mac, "M1")
            self.assertEqual(e - s, 45, "每次应申请 clip_secs(20)+25=45 秒安全播放列表")
            self.assertEqual(cmd[cmd.index("-t") + 1], "20")
            for flag in ("-allowed_extensions", "-extension_picky", "-avoid_negative_ts",
                         "-progress", "-nostats"):
                self.assertIn(flag, cmd)
            self.assertEqual(cmd[cmd.index("-allowed_extensions") + 1], "ALL")
            self.assertEqual(cmd[cmd.index("-extension_picky") + 1], "0")
            self.assertEqual(cmd[cmd.index("-progress") + 1], "pipe:1")
            self.assertIn(str(local_hls), cmd)
        self.assertGreaterEqual(pb_calls[0][1], m_s)
        self.assertLessEqual(pb_calls[0][2], m_e)
        self.assertGreaterEqual(pb_calls[1][1], a_s)
        self.assertLessEqual(pb_calls[1][2], a_e)
        self.assertEqual([f for f in os.listdir(mgr.tmp_dir) if f.endswith(".ts")], [])

        # out_time_us 兜底：_probe_video_codec 返回 0 时使用 FFmpeg -progress 的 out_time_us
        yk2 = _FakeYdkjClient()
        yk2.get_playback_channels = lambda mac, start, end: [{"start_time": m_s, "end_time": m_e}]
        yk2.create_playback = lambda mac, s, e: {"url": "https://mock.komect.test/pb.m3u8"}
        mgr2 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t9_outtime"), yk=yk2, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=lambda _m: None,
        )

        def fake_run_out(cmd, **kw):
            Path(cmd[-1]).write_bytes(b"O" * (20 * 100 * 1024))
            return 0, b"frame=1\nout_time_us=20000000\nprogress=end\n", b""

        local_hls2 = Path(mgr2.tmp_dir) / "mock_local.m3u8"
        local_hls2.write_text("#EXTM3U\n#EXT-X-ENDLIST\n", encoding="utf-8")
        with mock.patch.object(mgr2, "_fetch_hls_to_local", return_value=(str(local_hls2), 20.0, 0)), \
             mock.patch.object(mgr2, "_run_subprocess", side_effect=fake_run_out), \
             mock.patch.object(mgr2, "_probe_video_codec", return_value=("hevc", "aac", 0.0)):
            bps2, src2, reason2 = mgr2._sample_one_camera_bps("M2", name="门口")
        self.assertEqual(reason2, "")
        self.assertAlmostEqual(bps2, 100 * 1024.0, delta=256)
        self.assertIn("白天实测", src2)
        self.assertIn("20秒", src2)
        self.assertEqual([f for f in os.listdir(mgr2.tmp_dir) if f.endswith(".ts")], [])

    def test_task009_sampling_retry_failure_reasons_and_sanitized_logs(self):
        """TASK-009 C1 补充：失败同段更早中点重试 1 次、失败原因透出到 source 与脱敏日志、临时文件零残留。"""
        now = time.time()
        lt = time.localtime(now)
        day_mid = int(time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1)))
        m_s, m_e = day_mid + 10 * 3600, day_mid + 11 * 3600

        # 1) 首次文件过小 -> 更早中点重试 1 次成功
        yk = _FakeYdkjClient()
        yk.get_playback_channels = lambda mac, start, end: [{"start_time": m_s, "end_time": m_e}]
        pb = []
        yk.create_playback = lambda mac, s, e: (
            pb.append((mac, s // 1000, e // 1000)) or {"url": "https://mock.komect.test/pb.m3u8"}
        )
        logs = []
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t9_retry"), yk=yk, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=logs.append,
        )
        local_hls = Path(mgr.tmp_dir) / "mock_local.m3u8"
        local_hls.write_text("#EXTM3U\n#EXT-X-ENDLIST\n", encoding="utf-8")
        calls = []

        def fake_run(cmd, **kw):
            calls.append(list(cmd))
            if len(calls) == 1:
                Path(cmd[-1]).write_bytes(b"x" * 1024)  # 样本过小
                return 0, b"", b""
            Path(cmd[-1]).write_bytes(b"S" * (30 * 100 * 1024))
            return 0, b"", b""

        with mock.patch.object(mgr, "_fetch_hls_to_local", return_value=(str(local_hls), 30.0, 0)), \
             mock.patch.object(mgr, "_run_subprocess", side_effect=fake_run), \
             mock.patch.object(mgr, "_probe_video_codec", return_value=("h264", "aac", 30.0)):
            bps, src, reason = mgr._sample_one_camera_bps("M1", name="客厅")
        self.assertEqual(reason, "")
        self.assertAlmostEqual(bps, 100 * 1024.0, delta=256)
        self.assertEqual(len(calls), 2)
        self.assertEqual(len(pb), 2)
        self.assertLess(pb[1][1], pb[0][1], "重试必须落在同一段更早的中点位置")
        self.assertEqual([f for f in os.listdir(mgr.tmp_dir) if f.endswith(".ts")], [])

        # 2) 无回放段 -> 明确原因 + 脱敏告警日志（原始异常里的签名 URL/手机号不得入日志）
        yk2 = _FakeYdkjClient()
        yk2.get_playback_channels = lambda mac, start, end: []
        logs2 = []
        mgr2 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t9_noseg"), yk=yk2, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=logs2.append,
        )
        bps2, src2, reason2 = mgr2._sample_one_camera_bps("M2", name="门口")
        self.assertEqual((bps2, src2, reason2), (0.0, "", "无回放段"))
        self.assertTrue(any("[backup] 码率采样失败 门口: 无回放段" in m for m in logs2))

        # 3) 回放接口异常 -> 原因"回放接口失败"，重试 1 次，日志不含签名 URL/手机号
        yk3 = _FakeYdkjClient()
        yk3.get_playback_channels = lambda mac, start, end: [{"start_time": m_s, "end_time": m_e}]
        pb3 = []
        def bad_pb(mac, s, e):
            pb3.append(1)
            raise RuntimeError("https://cdn.test/x?session=abc&token=SECRET 13800138000 timeout")
        yk3.create_playback = bad_pb
        logs3 = []
        mgr3 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t9_failapi"), yk=yk3, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=logs3.append,
        )
        bps3, src3, reason3 = mgr3._sample_one_camera_bps("M3", name="后院")
        self.assertEqual((bps3, src3, reason3), (0.0, "", "回放接口失败"))
        self.assertEqual(len(pb3), 2, "接口异常也必须在更早中点重试 1 次")
        joined = "\n".join(logs3)
        self.assertIn("码率采样失败 后院: 回放接口失败", joined)
        self.assertNotIn("session=abc", joined)
        self.assertNotIn("SECRET", joined)
        self.assertNotIn("13800138000", joined)
        self.assertNotIn("138****8000", joined)

        # 4) 超时 -> 原因"拉流超时"
        import subprocess as _sp
        yk4 = _FakeYdkjClient()
        yk4.get_playback_channels = lambda mac, start, end: [{"start_time": m_s, "end_time": m_e}]
        yk4.create_playback = lambda mac, s, e: {"url": "https://mock.komect.test/pb.m3u8"}
        logs4 = []
        mgr4 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t9_timeout"), yk=yk4, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=logs4.append,
        )
        local_hls4 = Path(mgr4.tmp_dir) / "mock_local.m3u8"
        local_hls4.write_text("#EXTM3U\n#EXT-X-ENDLIST\n", encoding="utf-8")
        with mock.patch.object(mgr4, "_fetch_hls_to_local", return_value=(str(local_hls4), 30.0, 0)), \
             mock.patch.object(mgr4, "_run_subprocess", side_effect=_sp.TimeoutExpired(["ffmpeg"], 45)):
            bps4, src4, reason4 = mgr4._sample_one_camera_bps("M4", name="车库")
        self.assertEqual((bps4, src4, reason4), (0.0, "", "拉流超时"))
        self.assertTrue(any("码率采样失败 车库: 拉流超时" in m for m in logs4))
        self.assertEqual([f for f in os.listdir(mgr4.tmp_dir) if f.endswith(".ts")], [])

        # 5) probe 聚合失败回退 source 带具体原因
        yk5 = _FakeYdkjClient()
        yk5.get_devices = lambda force=False: [{"mac_id": "M5", "mac_name": "客厅", "cloud_status": 1}]
        yk5.get_playback_channels = lambda mac, start, end: []
        logs5 = []
        mgr5 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t9_probe_fail"), yk=yk5, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=logs5.append,
        )
        res5 = mgr5.probe_cameras_and_bitrate(sample_live=True)
        self.assertTrue(res5["ok"])
        pc5 = res5["per_camera"][0]
        self.assertIn("回退均值", pc5["source"])
        self.assertIn("无回放段", pc5["source"])
        self.assertEqual(res5["probed_count"], 0)
        self.assertTrue(any("码率采样失败 客厅: 无回放段" in m for m in logs5))

    def test_task009_history_day_night_weighting_calibration(self):
        """TASK-009 C2：完整含白天历史直接采用；仅夜间历史自动补测白天并昼夜加权；失败退回仅夜间历史。"""
        now = time.time()
        lt = time.localtime(now)
        day_mid = int(time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1)))
        GB = float(1 << 30)
        yk = _FakeYdkjClient()
        yk.get_devices = lambda force=False: [
            {"mac_id": "MA", "mac_name": "客厅", "cloud_status": 1},
            {"mac_id": "MB", "mac_name": "大门", "cloud_status": 1},
            {"mac_id": "MC", "mac_name": "后院", "cloud_status": 1},
        ]
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t9_hist"), yk=yk, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=lambda _m: None,
        )
        day_bps_a = 0.30 * GB / 3600.0
        a_s, a_e = day_mid + 9 * 3600, day_mid + 11 * 3600  # 7200s 全白天
        mgr.state["done"][f"MA|{a_s}|{a_e}"] = {"bytes": int(day_bps_a * 7200), "cloud": "ok"}
        night_bps_b = 0.09 * GB / 3600.0
        b_s, b_e = day_mid + 1 * 3600, day_mid + 3 * 3600  # 7200s 全夜间
        mgr.state["done"][f"MB|{b_s}|{b_e}"] = {"bytes": int(night_bps_b * 7200), "cloud": "ok"}
        night_bps_c = 0.08 * GB / 3600.0
        c_s, c_e = day_mid + 4 * 3600, day_mid + 5 * 3600  # 3600s 夜间 >=600s
        mgr.state["done"][f"MC|{c_s}|{c_e}"] = {"bytes": int(night_bps_c * 3600), "cloud": "ok"}

        stats = mgr._history_per_camera_stats()
        self.assertTrue(stats["MA"]["has_full_day"])
        self.assertEqual(stats["MA"]["day_secs"], 7200)
        self.assertTrue(stats["MB"]["night_only"])
        self.assertEqual(stats["MB"]["day_secs"], 0)
        self.assertEqual(stats["MB"]["night_secs"], 7200)

        day_bps_b = 0.31 * GB / 3600.0
        sampled = []

        def fake_sample(mac, name="", target_secs=20):
            sampled.append(mac)
            if mac == "MB":
                return day_bps_b, "白天实测(30秒)", ""
            if mac == "MC":
                return 0.0, "", "拉流超时"
            raise AssertionError("已有完整白天历史的摄像头不应重复采样")

        with mock.patch.object(mgr, "_sample_one_camera_bps", side_effect=fake_sample):
            res = mgr.probe_cameras_and_bitrate(sample_live=True, force_live=True)
        self.assertTrue(res["ok"])
        self.assertEqual(set(sampled), {"MB", "MC"}, "MA 已有完整白天历史应直接采用；MB/MC 需补测")
        by = {x["mac"]: x for x in res["per_camera"]}
        self.assertEqual(by["MA"]["source"], "历史归档实测(含白天)")
        self.assertAlmostEqual(by["MA"]["bps"], day_bps_a, delta=2.0)
        self.assertEqual(by["MB"]["source"], "昼夜加权实测(白天+夜间历史)")
        self.assertAlmostEqual(by["MB"]["bps"], 0.5 * (day_bps_b + night_bps_b), delta=2.0)
        self.assertAlmostEqual(by["MB"]["gb_per_hour"], 0.20, delta=0.01)
        self.assertEqual(by["MC"]["source"], "历史归档(仅夜间)")
        self.assertAlmostEqual(by["MC"]["gb_per_hour"], 0.08, delta=0.01)
        self.assertEqual(res["probed_count"], 3)

    def test_task009_adaptive_probe_concurrency_workers(self):
        """TASK-009 C3：后台有活跃拉流时探测线程池降为 max_workers=1，空闲时为 2。"""
        yk = _FakeYdkjClient()
        yk.get_devices = lambda force=False: [
            {"mac_id": "MX", "mac_name": "客厅", "cloud_status": 1},
            {"mac_id": "MY", "mac_name": "门口", "cloud_status": 1},
        ]
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t9_conc"), yk=yk, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=lambda _m: None,
        )
        real_pool = camera_backup.ThreadPoolExecutor
        workers_seen = []

        class _RecPool:
            def __init__(self, max_workers=None, *a, **kw):
                workers_seen.append(max_workers)
                self._p = real_pool(max_workers=max_workers, *a, **kw)

            def __enter__(self):
                return self._p.__enter__()

            def __exit__(self, *exc):
                return self._p.__exit__(*exc)

            def submit(self, *a, **kw):
                return self._p.submit(*a, **kw)

        def fake_sample(mac, name="", target_secs=20):
            return 200 * 1024.0, "白天实测(30秒) · 爱家云回放实测", ""

        with mock.patch.object(camera_backup, "ThreadPoolExecutor", _RecPool), \
             mock.patch.object(mgr, "_sample_one_camera_bps", side_effect=fake_sample):
            mgr.active = {0: {"mac": "MX", "start": 100, "end": 200}}
            r1 = mgr.probe_cameras_and_bitrate(sample_live=True)
            self.assertEqual(workers_seen[-1], 1)
            self.assertEqual(r1["probe_workers"], 1)
            mgr.active = {}
            r2 = mgr.probe_cameras_and_bitrate(sample_live=True)
            self.assertEqual(workers_seen[-1], 2)
            self.assertEqual(r2["probe_workers"], 2)
        self.assertEqual([w for w in workers_seen], [1, 2])

    def test_task009_smart_recommend_button_linkage_and_geometry(self):
        """TASK-009 C4：测速/单日预测按钮自动补齐未测摄像头；顶部重测按钮 force_live；940×600 离屏无裁切。"""
        os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
        import logging
        import app
        from PySide6.QtWidgets import QApplication

        qapp = QApplication.instance() or QApplication([])

        class _Yk:
            def logged_in(self):
                return True

        class _Board:
            def has_active_tasks(self):
                return False

        class _Transfer:
            def __init__(self):
                self.board = _Board()

            def release_scheduled_backups(self):
                return 0

        class _Mgr:
            def __init__(self, base_dir):
                self.devices_seen = {"cloud": 10, "total": 10}
                self.tmp_dir = str(base_dir)
                self.speed = {}
                self.yk = _Yk()
                self.active = {}
                self.transfer = _Transfer()
                self.cfg = {
                    "retain_days": 3, "upload_schedule_enabled": False,
                    "upload_start_hour": 0, "upload_end_hour": 8,
                    "upload_workers": 2, "workers": 2, "tmp_max_gb": 5,
                    "cache_max_gb": 10, "min_free_gb": 5,
                    "speedtest_url": camera_backup.DEFAULT_CONFIG["speedtest_url"],
                }
                self.order = []
                self.probe_calls = []
                self.estimate_calls = []

            def get_config(self):
                return dict(self.cfg)

            def set_config(self, patch):
                self.cfg.update(patch)
                return dict(self.cfg)

            def _bitrate_estimate(self):
                return 0.30 * (1 << 30) / 3600.0, {}, "默认估算"

            def probe_cameras_and_bitrate(self, sample_live=True, progress_cb=None, force_live=False):
                self.order.append("probe")
                self.probe_calls.append({"sample_live": sample_live, "force_live": force_live})
                if progress_cb:
                    progress_cb(1, 10, "客厅")
                    progress_cb(10, 10, "门口")
                per = [
                    {"mac": f"M{i}", "name": f"摄像头{i}", "bps": 223696, "kbps": 218.5,
                     "gb_per_hour": 0.30, "gb_per_day": 7.2, "source": "双时段白天实测(40秒)"}
                    for i in range(10)
                ]
                return {
                    "ok": True, "total_cameras": 10, "cloud_cameras": 10,
                    "gb_per_hour": 0.30, "kbps": 218.5,
                    "bitrate_source": "逐台实测（爱家云回放实测）",
                    "per_camera": per, "probed_count": 10,
                    "total_gb_per_hour": 3.0, "total_gb_per_day": 72.0, "probe_workers": 2,
                }

            def estimate_day(self, ds):
                self.order.append("estimate")
                self.estimate_calls.append(ds)
                rows = [
                    {"name": f"摄像头{i}", "segments": 2, "duration": 3600, "gb_per_hour": 0.30,
                     "gb": 0.30, "missing_gb": 0.0, "missing_slices": 0}
                    for i in range(10)
                ]
                return {
                    "ok": True, "date": ds, "devices": rows,
                    "total": {"devices": 10, "duration": 36000, "gb": 3.0,
                              "missing_gb": 0.0, "avg_gb_per_hour_per_cam": 0.30},
                    "bitrate_source": "逐台实测（爱家云回放实测）",
                }

            def speedtest(self, do_upload=True):
                return {"ok": True, "speed": {"down": 10.7, "up": 4.5}}

        mgr = _Mgr(self.base)
        with mock.patch.object(app.QTimer, "singleShot"):
            dlg = app.SmartRecommendDialog(None, mgr, lambda: None)
        dlg.show()
        qapp.processEvents()
        try:
            # 顶部按钮文案与固定尺寸/离屏几何无裁切
            self.assertEqual(dlg.btn_auto_read.text(), "重测各台码率")
            self.assertEqual((dlg.width(), dlg.height()), (940, 600))
            self.assertTrue(bool(dlg.windowFlags() & app.Qt.MSWindowsFixedSizeDialogHint))
            self.assertLessEqual(dlg.minimumSizeHint().width(), dlg.width())
            self.assertLessEqual(dlg.minimumSizeHint().height(), dlg.height())
            self.assertLessEqual(dlg.layout().minimumSize().width(), dlg.width())
            self.assertLessEqual(dlg.layout().minimumSize().height(), dlg.height())
            for i in range(dlg.tabs.count()):
                dlg.tabs.setCurrentIndex(i)
                qapp.processEvents()
                p = dlg.tabs.widget(i)
                self.assertLessEqual(p.minimumSizeHint().width(), p.width(), f"Tab{i} 宽度裁切")
                self.assertLessEqual(p.minimumSizeHint().height(), p.height(), f"Tab{i} 高度裁切")
            dlg.tabs.setCurrentIndex(0)
            qapp.processEvents()
            self.assertIn("切到「单日容量预测」可看各台明细与未测原因", dlg.lbl_cam_probe.text())
            self.assertIn("点「重测各台码率」可重试", dlg.lbl_cam_probe.text())

            # 联动 1：测速完成后自动补测 2/10 -> 10/10
            dlg._probed_count = 2
            dlg._detected_cams = 10
            dlg._per_camera = [{"mac": "M0", "name": "摄像头0", "gb_per_hour": 0.30, "gb_per_day": 7.2,
                                "source": "旧样本"}] * 2
            mgr.probe_calls.clear()
            mgr.order.clear()
            dlg._run_speedtest_inline()
            deadline = time.time() + 4.0
            while time.time() < deadline and "已实测 10/10" not in dlg.lbl_cam_probe.text():
                qapp.processEvents()
                time.sleep(0.02)
            qapp.processEvents()
            self.assertTrue(any(c["force_live"] is True and c["sample_live"] is True for c in mgr.probe_calls))
            self.assertIn("已实测 10/10 台云存摄像头", dlg.lbl_cam_probe.text())
            self.assertIn("网速已测，正在补测未实测摄像头码率...", dlg.lbl_speed_note.text())

            # 联动 2：单日容量预测先补测缺失摄像头再查询，并回写 Tab1 横幅
            dlg._probed_count = 2
            dlg._detected_cams = 10
            dlg._per_camera = [{"mac": "M0", "name": "摄像头0", "gb_per_hour": 0.30, "gb_per_day": 7.2,
                                "source": "旧样本"}] * 2
            mgr.probe_calls.clear()
            mgr.order.clear()
            mgr.estimate_calls.clear()
            dlg.ed_est_date.setText("2026-12-17")
            dlg._run_day_estimate()
            deadline = time.time() + 4.0
            while time.time() < deadline and (not mgr.estimate_calls or dlg.tbl_est.rowCount() != 10):
                qapp.processEvents()
                time.sleep(0.02)
            qapp.processEvents()
            self.assertEqual(mgr.order[:2], ["probe", "estimate"], "必须先补测码率再执行单日预测")
            self.assertEqual(mgr.estimate_calls[-1], "2026-12-17")
            self.assertTrue(any(c["sample_live"] is True for c in mgr.probe_calls))
            self.assertIn("已实测 10/10 台云存摄像头", dlg.lbl_cam_probe.text())
            self.assertEqual(dlg.tbl_est.rowCount(), 10)
            self.assertIn("合计", dlg.lbl_est_total.text())

            # 顶部「重测各台码率」必须带 force_live=True
            mgr.probe_calls.clear()
            dlg.btn_auto_read.click()
            deadline = time.time() + 3.0
            while time.time() < deadline and not mgr.probe_calls:
                qapp.processEvents()
                time.sleep(0.02)
            qapp.processEvents()
            self.assertTrue(any(c["force_live"] is True for c in mgr.probe_calls))
        finally:
            try:
                dlg.close()
            except Exception:
                pass
            qapp.processEvents()
            for h in list(logging.getLogger().handlers):
                fn = getattr(h, "baseFilename", "")
                if fn.startswith(str(self.base)):
                    try:
                        h.close()
                    except Exception:
                        pass
                    logging.getLogger().removeHandler(h)


    def test_task010_python_hls_fetch_and_ssl_fallback(self):
        """TASK-010 E1：Python HLS 直连、certifi 优先 + SSLError 降级 verify=False、max_seconds/KEY/DISCONTINUITY 改写、破片 3 次重试后抛错。"""
        class _Resp:
            def __init__(self, status, body=b""):
                self.status_code = status
                self.content = body
                self.closed = False

            def iter_content(self, chunk_size=65536):
                for i in range(0, len(self.content), chunk_size):
                    yield self.content[i:i + chunk_size]

            def close(self):
                self.closed = True

        master = (
            "#EXTM3U\n"
            "#EXT-X-STREAM-INF:BANDWIDTH=1000000,RESOLUTION=1920x1080\n"
            "media.m3u8?session=abc&sign=xyz\n"
        )
        media = (
            "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:5\n"
            '#EXT-X-KEY:METHOD=AES-128,URI="https://key.test/key.bin?token=KKK",IV=0x00000000000000000000000000000001\n'
            "#EXTINF:4.0,\nseg0.ts?session=abc&sign=xyz\n"
            "#EXT-X-DISCONTINUITY\n#EXTINF:5.0,\nseg1.ts\n"
            "#EXTINF:5.0,\nseg2.ts\n#EXT-X-ENDLIST\n"
        )
        seg_data = {
            "seg0.ts": b"a" * 70000,
            "seg1.ts": b"b" * 80000,
            "seg2.ts": b"c" * 90000,
            "key.bin": b"0123456789abcdef",
        }
        state = {"ssl_done": False, "ses": None}

        class _FakeSess:
            def __init__(self, handler):
                self.trust_env = None
                self.calls = []
                self.closed = False
                self._handler = handler
                state["ses"] = self

            def get(self, url, headers=None, timeout=None, verify=None, stream=False):
                self.calls.append({
                    "url": url, "headers": dict(headers or {}),
                    "timeout": timeout, "verify": verify, "stream": stream,
                })
                return self._handler(url, verify)

            def close(self):
                self.closed = True

        def handler_ok(url, verify):
            if "master.m3u8" in url:
                if not state["ssl_done"] and verify is not False:
                    state["ssl_done"] = True
                    raise camera_backup.requests.exceptions.SSLError(
                        "certificate verify failed https://media.hyregion.zjcloud.com:9443/x.m3u8?session=abc&sign=xyz"
                    )
                return _Resp(200, master.encode("utf-8"))
            if "media.m3u8" in url:
                return _Resp(200, media.encode("utf-8"))
            for k, v in seg_data.items():
                if k in url:
                    return _Resp(200, v)
            return _Resp(404, b"not found")

        logs = []
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t10_hls"), yk=_FakeYdkjClient(), transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=logs.append,
        )
        work = os.path.join(mgr.tmp_dir, "_hls_unit_ok")
        with mock.patch.object(camera_backup.requests, "Session", side_effect=lambda: _FakeSess(handler_ok)):
            local_m3u8, secs, nbytes = mgr._fetch_hls_to_local(
                "https://media.hyregion.zjcloud.com:9443/path/master.m3u8?session=secretval&sign=secret_sign",
                work, max_seconds=7.0, timeout=20.0,
            )
        try:
            self.assertEqual(os.path.abspath(local_m3u8), os.path.abspath(os.path.join(work, "local.m3u8")))
            self.assertAlmostEqual(secs, 9.0, delta=0.01)  # seg0 4s + seg1 5s 覆盖 7+2s，seg2 不下载
            self.assertEqual(nbytes, len(seg_data["seg0.ts"]) + len(seg_data["seg1.ts"]))
            self.assertTrue(os.path.isfile(os.path.join(work, "key_0.key")))
            self.assertEqual(Path(work, "key_0.key").read_bytes(), seg_data["key.bin"])
            self.assertTrue(os.path.isfile(os.path.join(work, "seg_0000.ts")))
            self.assertTrue(os.path.isfile(os.path.join(work, "seg_0001.ts")))
            self.assertFalse(os.path.exists(os.path.join(work, "seg_0002.ts")))
            local_txt = Path(local_m3u8).read_text(encoding="utf-8")
            self.assertIn("#EXT-X-DISCONTINUITY", local_txt)
            self.assertIn('URI="key_0.key"', local_txt)
            self.assertNotIn("key.bin", local_txt)
            self.assertIn("#EXT-X-ENDLIST", local_txt)
            self.assertIn("seg_0000.ts", local_txt)
            self.assertIn("seg_0001.ts", local_txt)
            self.assertNotIn("seg_0002.ts", local_txt)

            sess = state["ses"]
            self.assertIsNotNone(sess)
            self.assertFalse(sess.trust_env)
            self.assertTrue(sess.closed)
            self.assertTrue(sess.calls)
            # 首次请求使用 certifi 优先校验；SSL 失败后全部切 verify=False
            self.assertEqual(sess.calls[0]["verify"], camera_backup.CameraBackupManager._hls_default_verify())
            self.assertEqual(sess.calls[1]["verify"], False)
            self.assertTrue(all(c["verify"] is False for c in sess.calls[1:]))
            self.assertTrue(all(c["stream"] is True for c in sess.calls))
            self.assertTrue(all(c["timeout"] == 20.0 for c in sess.calls))
            self.assertTrue(all("Mozilla/5.0" in c["headers"].get("User-Agent", "") for c in sess.calls))
            self.assertTrue(all(c["headers"].get("Referer") == "https://video.komect.com/" for c in sess.calls))
            self.assertTrue(any("master.m3u8" in c["url"] for c in sess.calls))
            self.assertTrue(any("seg0.ts" in c["url"] for c in sess.calls))
            self.assertTrue(any("seg1.ts" in c["url"] for c in sess.calls))
            self.assertFalse(any("seg2.ts" in c["url"] for c in sess.calls))
            self.assertTrue(any("HLS TLS证书校验失败" in m and "media.hyregion.zjcloud.com" in m for m in logs))
            joined_logs = "\n".join(logs)
            self.assertNotIn("session=secretval", joined_logs)
            self.assertNotIn("sign=secret_sign", joined_logs)
            self.assertNotIn("session=abc", joined_logs)
            self.assertNotIn("token=KKK", joined_logs)
        finally:
            mgr._hls_cleanup_dir(work)

        # 单片持续失败：最多重试 3 次（退避 0.5/1.5/3.0）后必须抛错，绝不静默丢片
        fail_calls = {"seg": 0}

        def handler_fail(url, verify):
            if "p.m3u8" in url:
                return _Resp(200, (
                    "#EXTM3U\n#EXT-X-TARGETDURATION:4\n"
                    "#EXTINF:4.0,\nbad.ts\n#EXT-X-ENDLIST\n"
                ).encode("utf-8"))
            if "bad.ts" in url:
                fail_calls["seg"] += 1
                return _Resp(500, b"err")
            return _Resp(404)

        work2 = os.path.join(mgr.tmp_dir, "_hls_unit_fail")
        sleeps = []
        with mock.patch.object(camera_backup.requests, "Session", side_effect=lambda: _FakeSess(handler_fail)), \
             mock.patch("camera_backup.time.sleep", side_effect=lambda s: sleeps.append(s)):
            with self.assertRaises(RuntimeError) as cm:
                mgr._fetch_hls_to_local("https://h.test/p.m3u8", work2, timeout=5.0)
        self.assertIn("HTTP 500", str(cm.exception))
        self.assertEqual(fail_calls["seg"], 4, "首次 + 3 次重试后才失败")
        self.assertEqual(sleeps, [0.5, 1.5, 3.0])
        self.assertFalse(os.path.exists(work2), "失败必须清理 _hls_* 工作目录")
        self.assertNotIn(os.path.abspath(work2), {os.path.abspath(x) for x in mgr._active_hls_dirs})

        # 空列表明确报错
        def handler_empty(url, verify):
            return _Resp(200, b"#EXTM3U\n#EXT-X-ENDLIST\n")

        work3 = os.path.join(mgr.tmp_dir, "_hls_unit_empty")
        with mock.patch.object(camera_backup.requests, "Session", side_effect=lambda: _FakeSess(handler_empty)):
            with self.assertRaises(RuntimeError) as cm2:
                mgr._fetch_hls_to_local("https://h.test/e.m3u8", work3, timeout=5.0)
        self.assertIn("HLS空列表", str(cm2.exception))
        self.assertFalse(os.path.exists(work3))

    def test_task010_sample_clip_no_false_small_sample(self):
        """TASK-010 E2：rc!=0 且 0 字节时绝不误报样本过小，须上报 HTTP/TLS/连接/封装具体原因并写脱敏日志。"""
        now = time.time()
        lt = time.localtime(now)
        day_mid = int(time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, 0, 0, 0, 0, 0, -1)))
        m_s, m_e = day_mid + 10 * 3600, day_mid + 11 * 3600
        yk = _FakeYdkjClient()
        yk.get_playback_channels = lambda mac, start, end: [{"start_time": m_s, "end_time": m_e}]
        yk.create_playback = lambda mac, s, e: {"url": "https://media.hyregion.zjcloud.com:9443/x/p.m3u8?session=abc&sign=xyz"}
        logs = []
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t10_clip"), yk=yk, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=logs.append,
        )
        local_hls = Path(mgr.tmp_dir) / "mock_local.m3u8"
        local_hls.write_text("#EXTM3U\n#EXT-X-ENDLIST\n", encoding="utf-8")

        # rc != 0 + 输出 0 字节：HTTP 403 不得归类为"样本过小"
        calls = []
        def fake_rc_fail(cmd, **kw):
            calls.append(list(cmd))
            return 1, b"", b"Error opening input file https://media.hyregion.zjcloud.com:9443/x/p.m3u8?session=abc&sign=xyz: Server returned 403 Forbidden\n"

        with mock.patch.object(mgr, "_fetch_hls_to_local", return_value=(str(local_hls), 0.0, 0)), \
             mock.patch.object(mgr, "_run_subprocess", side_effect=fake_rc_fail):
            sz, dur, reason = mgr._pull_sample_clip("M1", m_s, m_e, 20)
        self.assertEqual((sz, dur), (0.0, 0.0))
        self.assertEqual(reason, "HTTP 403")
        self.assertNotEqual(reason, "样本过小")
        self.assertEqual(len(calls), 2, "首次失败后应在外层更早中点再试 1 次")
        joined = "\n".join(logs)
        self.assertIn("ffmpeg采样失败", joined)
        self.assertIn("HTTP 403", joined)
        self.assertNotIn("session=abc", joined)
        self.assertNotIn("sign=xyz", joined)

        # 分类函数覆盖 TLS / 超时 / 连接 / 封装
        self.assertEqual(camera_backup.CameraBackupManager._classify_ffmpeg_rc_error(
            "gnutls_handshake() failed: The TLS connection was non-properly terminated"), "TLS证书错误")
        self.assertEqual(camera_backup.CameraBackupManager._classify_ffmpeg_rc_error(
            "Connection timed out after 30s"), "拉流超时")
        self.assertEqual(camera_backup.CameraBackupManager._classify_ffmpeg_rc_error(
            "Connection refused"), "连接失败")
        self.assertEqual(camera_backup.CameraBackupManager._classify_ffmpeg_rc_error(
            "Invalid data found when processing input"), "FFmpeg封装失败")
        self.assertEqual(camera_backup.CameraBackupManager._classify_ffmpeg_rc_error(
            "HTTP error 403 Forbidden"), "HTTP 403")

        # rc == 0 且输出 < 32KB：才允许报"样本过小"
        def fake_small(cmd, **kw):
            Path(cmd[-1]).write_bytes(b"x" * 1024)
            return 0, b"", b""

        logs2 = []
        mgr.log = logs2.append
        with mock.patch.object(mgr, "_fetch_hls_to_local", return_value=(str(local_hls), 0.0, 0)), \
             mock.patch.object(mgr, "_run_subprocess", side_effect=fake_small):
            sz2, dur2, reason2 = mgr._pull_sample_clip("M1", m_s, m_e, 20)
        self.assertEqual((sz2, dur2, reason2), (0.0, 0.0, "样本过小"))
        self.assertFalse(any("ffmpeg采样失败" in m for m in logs2))

    def test_task010_download_uses_python_hls_and_cleans_dir(self):
        """TASK-010 E3：_download 走 Python HLS 拉流、board.record_ydkj_down 记账、本地封装 .ts、finally 清理目录；tmp_usage/cleanup_tmp 递归处理孤儿目录。"""
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t10_dl"), yk=yk, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=lambda _m: None,
        )
        now = int(time.time())
        a, b = now - 3600, now - 1800
        job = {"key": f"AABBCCDDEEFF|{a}|{b}", "mac": "AABBCCDDEEFF", "start": a, "end": b, "name": "测试"}
        mgr.active[0] = {"key": job["key"], "mac": "AABBCCDDEEFF", "start": a, "end": b,
                         "name": "测试", "pct": 0, "bytes": 0}
        fetch_calls = []

        def fake_fetch(url, work_dir, max_seconds=0, timeout=20.0,
                       on_bytes=None, on_progress=None, check_abort=None):
            fetch_calls.append({
                "url": url, "work_dir": work_dir, "max_seconds": max_seconds,
                "timeout": timeout, "on_bytes": on_bytes, "on_progress": on_progress,
                "check_abort": check_abort,
            })
            os.makedirs(work_dir, exist_ok=True)
            local = os.path.join(work_dir, "local.m3u8")
            Path(local).write_text("#EXTM3U\n#EXTINF:4.0,\nseg_0000.ts\n#EXT-X-ENDLIST\n", encoding="utf-8")
            Path(work_dir, "seg_0000.ts").write_bytes(b"S" * 10240)
            if check_abort:
                check_abort()
            if on_progress:
                on_progress(10, 30)
            if on_bytes:
                on_bytes(4096)
                on_bytes(6144)
            if on_progress:
                on_progress(30, 30)
            return local, 30.0, 10240

        class _Stream:
            def __init__(self, lines):
                self.lines = list(lines)

            def readline(self):
                return self.lines.pop(0) if self.lines else b""

        popen_cmds = []

        class _FakeProc:
            def __init__(self, cmd, **kw):
                popen_cmds.append(list(cmd))
                self.ts = cmd[-1]
                Path(self.ts).write_bytes(b"T" * (64 * 1024))
                self.stdout = _Stream([b"out_time_us=5000000\n", b"progress=end\n"])
                self.stderr = _Stream([])
                self.returncode = 0

            def kill(self):
                self.returncode = -9

            def wait(self, timeout=None):
                return self.returncode

        with mock.patch.object(mgr, "_fetch_hls_to_local", side_effect=fake_fetch), \
             mock.patch.object(camera_backup.subprocess, "Popen", side_effect=lambda cmd, **kw: _FakeProc(cmd, **kw)), \
             mock.patch.object(mgr.transfer.board, "record_ydkj_down", wraps=mgr.transfer.board.record_ydkj_down) as spy_down:
            ts_path, _err = mgr._download(job, idx=0)
        self.assertTrue(os.path.isfile(ts_path))
        self.assertGreaterEqual(os.path.getsize(ts_path), 32 * 1024)
        self.assertEqual(len(fetch_calls), 1)
        fc = fetch_calls[0]
        self.assertIn(".m3u8", fc["url"])
        self.assertEqual(fc["max_seconds"], 0)
        self.assertTrue(callable(fc["on_bytes"]) and callable(fc["on_progress"]) and callable(fc["check_abort"]))
        self.assertEqual(spy_down.call_count, 2)
        self.assertEqual(sum(c.args[0] for c in spy_down.call_args_list), 10240)
        self.assertEqual(mgr.active[0]["bytes"], 10240)
        self.assertGreaterEqual(float(mgr.active[0]["pct"]), 95.0)
        hls_dirs = [f for f in os.listdir(mgr.tmp_dir) if f.startswith("_hls_dl_")]
        self.assertEqual(hls_dirs, [], "成功封装后必须清理 _hls_dl_* 目录")
        self.assertFalse(fc["work_dir"] in mgr._active_hls_dirs)
        cmd = popen_cmds[-1]
        self.assertEqual(cmd[cmd.index("-allowed_extensions") + 1], "ALL")
        self.assertEqual(cmd[cmd.index("-extension_picky") + 1], "0")
        self.assertIn(os.path.join(fc["work_dir"], "local.m3u8"), cmd)
        self.assertEqual(cmd[cmd.index("-t") + 1], str((b - a) + 2 * 2 + 4))

        # tmp_usage 递归统计 + cleanup_tmp 清理超龄孤儿 _hls_* 目录、保护活动目录
        old_dir = Path(mgr.tmp_dir) / "_hls_old_crash"
        old_dir.mkdir()
        old_seg = old_dir / "seg_0000.ts"
        old_seg.write_bytes(b"O" * 1000)
        old_ts = time.time() - 4000
        os.utime(old_seg, (old_ts, old_ts))
        os.utime(old_dir, (old_ts, old_ts))
        active_dir = Path(mgr.tmp_dir) / "_hls_active_test"
        active_dir.mkdir()
        (active_dir / "seg_0000.ts").write_bytes(b"A" * 500)
        mgr._active_hls_dirs.add(os.path.abspath(str(active_dir)))
        n_files, total_bytes = mgr.tmp_usage()
        self.assertGreaterEqual(n_files, 2)
        self.assertGreaterEqual(total_bytes, 1500)
        res = mgr.cleanup_tmp(force=False)
        self.assertFalse(old_dir.exists(), "超龄 _hls_* 孤儿目录必须被清理")
        self.assertTrue(active_dir.exists(), "活动中的 _hls_* 目录不得被清理")
        self.assertGreaterEqual(res["removed"], 1)
        self.assertGreaterEqual(res["freed"], 1000)
        res2 = mgr.cleanup_tmp(force=True)
        self.assertTrue(active_dir.exists(), "force=True 也不得清理 _active_hls_dirs 中活动目录")
        mgr._active_hls_dirs.discard(os.path.abspath(str(active_dir)))
        mgr.cleanup_tmp(force=True)
        self.assertFalse(active_dir.exists(), "移除登记后 force 清理应回收孤儿目录")

    def test_task010_bitrate_estimate_tab2_consistency(self):
        """TASK-010 E4：校准后 _bitrate_estimate/estimate_day 不被夜间历史反杀；Tab2 备注保留来源、表头有录像段数 tooltip。"""
        os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
        import logging
        from PySide6.QtWidgets import QApplication

        GB = float(1 << 30)
        yk = _FakeYdkjClient()
        yk.get_devices = lambda force=False: [{"mac_id": "M1", "mac_name": "场地", "cloud_status": 1}]
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t10_cons"), yk=yk, transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg", log_cb=lambda _m: None,
        )
        day0, _day1 = mgr._day_range("2026-12-15")
        night_bps = 0.09 * GB / 3600.0
        mgr.state["done"][f"M1|{day0 + 3600}|{day0 + 3600 + 7200}"] = {
            "bytes": int(night_bps * 7200), "cloud": "ok",
        }
        day_bps = 0.31 * GB / 3600.0
        weighted_bps = 0.5 * (day_bps + night_bps)

        with mock.patch.object(mgr, "_sample_one_camera_bps", return_value=(day_bps, "白天实测(30秒)", "")):
            pr = mgr.probe_cameras_and_bitrate(sample_live=True, force_live=True)
        self.assertTrue(pr["ok"])
        pc = pr["per_camera"][0]
        self.assertEqual(pc["source"], "昼夜加权实测(白天+夜间历史)")
        self.assertAlmostEqual(pc["gb_per_hour"], 0.20, delta=0.01)
        self.assertEqual(mgr._probed_per_src["M1"], "昼夜加权实测(白天+夜间历史)")
        self.assertAlmostEqual(mgr._probed_avg_bps, weighted_bps, delta=2.0)
        self.assertIn("昼夜加权实测", mgr._probed_bitrate_source)

        bps_est, per_est, src_est = mgr._bitrate_estimate()
        self.assertAlmostEqual(per_est["M1"], weighted_bps, delta=2.0)
        self.assertAlmostEqual(bps_est, weighted_bps, delta=2.0)
        self.assertNotAlmostEqual(per_est["M1"], night_bps, delta=10 * 1024)
        self.assertEqual(src_est, mgr._probed_bitrate_source)
        self.assertIn("昼夜加权", src_est)

        yk.get_playback_channels = lambda mac, start, end: [
            {"start_time": day0 + 10 * 3600, "end_time": day0 + 11 * 3600}
        ]
        est = mgr.estimate_day("2026-12-15")
        self.assertTrue(est["ok"])
        row = est["devices"][0]
        self.assertEqual(row["bitrate_source"], "昼夜加权实测(白天+夜间历史)")
        self.assertAlmostEqual(row["gb_per_hour"], 0.20, delta=0.01)
        self.assertAlmostEqual(row["gb"], round(weighted_bps * 3600 / GB, 2), delta=0.02)
        self.assertEqual(est["bitrate_source"], mgr._probed_bitrate_source)

        # UI Tab2：录像段数 tooltip + 备注列保留码率来源
        import app
        qapp = QApplication.instance() or QApplication([])

        class _YkOff:
            def logged_in(self):
                return False

        class _Board:
            def has_active_tasks(self):
                return False

        class _Tr:
            def __init__(self):
                self.board = _Board()

            def release_scheduled_backups(self):
                return 0

        class _FakeMgr:
            def __init__(self, base_dir):
                self.devices_seen = {"cloud": 2, "total": 2}
                self.tmp_dir = str(base_dir)
                self.speed = {}
                self.yk = _YkOff()
                self.active = {}
                self.transfer = _Tr()
                self.cfg = {
                    "retain_days": 3, "upload_schedule_enabled": False,
                    "upload_start_hour": 0, "upload_end_hour": 8,
                    "upload_workers": 2, "workers": 2, "tmp_max_gb": 5,
                    "cache_max_gb": 10, "min_free_gb": 5,
                    "speedtest_url": camera_backup.DEFAULT_CONFIG["speedtest_url"],
                }

            def get_config(self):
                return dict(self.cfg)

            def set_config(self, p):
                self.cfg.update(p)
                return dict(self.cfg)

            def _bitrate_estimate(self):
                return weighted_bps, {"M1": weighted_bps}, "逐台实测"

            def estimate_day(self, ds):
                return {
                    "ok": True, "date": ds, "bitrate_source": "逐台实测（昼夜加权实测）",
                    "devices": [
                        {"name": "场地", "segments": 2, "duration": 3600, "gb_per_hour": 0.20,
                         "gb": 0.20, "missing_gb": 0.0, "missing_slices": 0,
                         "bitrate_source": "双时段白天实测(40秒)"},
                        {"name": "后院", "segments": 1, "duration": 1800, "gb_per_hour": 0.20,
                         "gb": 0.10, "missing_gb": 0.10, "missing_slices": 2,
                         "bitrate_source": "昼夜加权实测(白天+夜间历史)"},
                    ],
                    "total": {"devices": 2, "duration": 5400, "gb": 0.30, "missing_gb": 0.10,
                              "avg_gb_per_hour_per_cam": 0.20},
                }

        fm = _FakeMgr(self.base)
        with mock.patch.object(app.QTimer, "singleShot"):
            dlg = app.SmartRecommendDialog(None, fm, lambda: None)
        dlg.show()
        qapp.processEvents()
        try:
            tip = dlg.tbl_est.horizontalHeaderItem(1).toolTip()
            self.assertIn("云端原始连续录制分段数", tip)
            self.assertIn("摄像头重连、跨天切段", tip)
            self.assertIn("30 分钟 MP4", tip)
            dlg._start_day_estimate_query("2026-12-17")
            deadline = time.time() + 3.0
            while time.time() < deadline and dlg.tbl_est.rowCount() != 2:
                qapp.processEvents()
                time.sleep(0.02)
            qapp.processEvents()
            self.assertEqual(dlg.tbl_est.rowCount(), 2)
            self.assertEqual(dlg.tbl_est.item(0, 6).text(), "已全部备份 · 双时段白天实测(40秒)")
            self.assertEqual(dlg.tbl_est.item(1, 6).text(), "待备份 · 昼夜加权实测(白天+夜间历史)")
        finally:
            try:
                dlg.close()
            except Exception:
                pass
            qapp.processEvents()
            for h in list(logging.getLogger().handlers):
                fn = getattr(h, "baseFilename", "")
                if fn.startswith(str(self.base)):
                    try:
                        h.close()
                    except Exception:
                        pass
                    logging.getLogger().removeHandler(h)


    def test_task011_interval_coverage_auto_clears_offset_fails(self):
        """TASK-011 A/C：旧版非整点失败被整点 done 合并区间覆盖后，落云即消错且日报 failed==0。"""
        yk = _FakeYdkjClient()
        logs = []
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t11_cover"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            log_cb=logs.append,
        )
        date = time.strftime("%Y-%m-%d", time.localtime(time.time() - 86400))
        day0, _day1 = mgr._day_range(date)
        old_a = day0 + 3 * 3600 + 14 * 60
        old_b = day0 + 3 * 3600 + 44 * 60
        old_key = f"M1|{old_a}|{old_b}"
        with mgr.lock:
            mgr.state["fail"][old_key] = {
                "count": 2, "last": int(time.time()), "err": "旧版非整点失败", "name": "客厅",
            }
            mgr._state_dirty = True
        mgr._save_state(force=True)

        # 第一片 03:00→03:30：尚未完全覆盖 03:14→03:44，失败仍保留
        mgr.mark_recovered_upload_done(
            {"job_key": f"M1|{day0 + 3 * 3600}|{day0 + 3 * 3600 + 1800}", "mac": "M1",
             "start": day0 + 3 * 3600, "end": day0 + 3 * 3600 + 1800,
             "name": "客厅", "day": date, "recovered": False},
            {"size": 40000, "cloud_path": f"/摄像头回放/客厅/{date}/0300-0330.mp4", "file_id": "F11A"},
        )
        self.assertIn(old_key, mgr.state["fail"])

        # 第二片 03:30→04:00：两片合并区间完整覆盖旧失败 -> 自动清除
        mgr.mark_recovered_upload_done(
            {"job_key": f"M1|{day0 + 3 * 3600 + 1800}|{day0 + 4 * 3600}", "mac": "M1",
             "start": day0 + 3 * 3600 + 1800, "end": day0 + 4 * 3600,
             "name": "客厅", "day": date, "recovered": False},
            {"size": 40000, "cloud_path": f"/摄像头回放/客厅/{date}/0330-0400.mp4", "file_id": "F11B"},
        )
        self.assertNotIn(old_key, mgr.state["fail"], "落云即消：覆盖旧失败必须清除")

        # 直接验证区间覆盖辅助（短片段按中点、相邻 2 秒合并、容差 2 秒）
        merged = [(day0 + 3 * 3600, day0 + 3 * 3600 + 1800),
                  (day0 + 3 * 3600 + 1800, day0 + 4 * 3600)]
        self.assertTrue(mgr._is_covered_by_intervals(old_a, old_b, merged, tol_sec=2))
        self.assertFalse(mgr._is_covered_by_intervals(old_a, old_b, merged[:1], tol_sec=2))
        self.assertTrue(mgr._is_covered_by_intervals(old_a, old_a + 4, merged, tol_sec=2))
        self.assertFalse(mgr._is_covered_by_intervals(old_a, day0 + 4 * 3600 + 600, merged, tol_sec=2))

        # 日报同样自动消错：即使归档日志仍残留旧失败，也绝不计入失败
        mgr._append_log({
            "ts": int(time.time()), "day": date, "mac": "M1", "name": "客厅",
            "start": old_a, "end": old_b, "slice": "03:14 → 03:44", "bytes": 0,
            "status": "pull_fail", "err": "旧版非整点失败", "local_path": "",
        })
        report = mgr.get_daily_upload_report(date)
        self.assertEqual(report["kpi"]["failed"], 0)
        self.assertEqual(report["kpi"]["pull_fail"], 0)
        self.assertFalse(any(r["status"] in ("pull_fail", "up_fail", "expired") for r in report["records"]))
        self.assertEqual(report["kpi"]["ok"], 2)
        mgr.stop()

    def test_task011_verify_cloud_bidirectional_reconcile_and_clear_fails(self):
        """TASK-011 B：verify_cloud 反向认领 >=32KB 完整 mp4、解析 HHMM/HHMMSS/跨午夜、并自动消除失败。"""
        logs = []
        yk = _FakeYdkjClient()
        yk.get_devices = lambda force=False: [{"mac_id": "M1", "mac_name": "客厅", "cloud_status": 1}]
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t11_verify"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            names_getter=lambda: {"M1": "客厅"},
            log_cb=logs.append,
        )
        date = time.strftime("%Y-%m-%d")
        day0, _day1 = mgr._day_range(date)
        root_id = self.client.create_folder("/", "摄像头回放")
        dev_id = self.client.create_folder(root_id, "客厅")
        day_id = self.client.create_folder(dev_id, date)

        def _add_cloud_file(name, size, fid):
            item = {"fileId": fid, "name": name, "type": "file", "size": size, "parentFileId": day_id}
            self.client.folders.setdefault(day_id, []).append(item)
            self.client.files_by_id[fid] = item

        _add_cloud_file("0300-0330.mp4", 40 * 1024, "CF1")
        _add_cloud_file("050542-050618.mp4", 50 * 1024, "CF2")
        _add_cloud_file("2330-0000.mp4", 60 * 1024, "CF3")
        _add_cloud_file("0400-0430.mp4", 31 * 1024, "CF_SMALL")

        fail_specs = [
            (day0 + 3 * 3600, day0 + 3 * 3600 + 1800),
            (day0 + 5 * 3600 + 5 * 60 + 42, day0 + 5 * 3600 + 6 * 60 + 18),
            (day0 + 23 * 3600 + 30 * 60, day0 + 24 * 3600),
            (day0 + 4 * 3600, day0 + 4 * 3600 + 1800),  # 对应 <32KB 损坏文件，不得被认领
        ]
        with mgr.lock:
            for i, (fa, fb) in enumerate(fail_specs):
                mgr.state["fail"][f"M1|{fa}|{fb}"] = {"count": 1, "last": int(time.time()), "name": "客厅", "err": f"fail{i}"}
            mgr._state_dirty = True
        mgr._save_state(force=True)

        # 解析器单独校验
        self.assertEqual(
            mgr._parse_cloud_mp4_span(date, "2330-0000.mp4"),
            (day0 + 23 * 3600 + 30 * 60, day0 + 86400),
        )
        self.assertIsNone(mgr._parse_cloud_mp4_span(date, "bad-name.mp4"))

        res = mgr.verify_cloud(force=True, reconcile_recent_days=4)
        self.assertEqual(res["reconciled"], 3)
        self.assertEqual(res["cleared_fails"], 3)
        self.assertEqual(res["ok"], 0)
        self.assertEqual(res["missing"], 0)
        k1 = f"M1|{day0 + 3 * 3600}|{day0 + 3 * 3600 + 1800}"
        k2 = f"M1|{day0 + 5 * 3600 + 5 * 60 + 42}|{day0 + 5 * 3600 + 6 * 60 + 18}"
        k3 = f"M1|{day0 + 23 * 3600 + 30 * 60}|{day0 + 24 * 3600}"
        k4 = f"M1|{day0 + 4 * 3600}|{day0 + 4 * 3600 + 1800}"
        for key, fid, size in ((k1, "CF1", 40 * 1024), (k2, "CF2", 50 * 1024), (k3, "CF3", 60 * 1024)):
            rec = mgr.state["done"][key]
            self.assertEqual(rec["source"], "cloud_sync")
            self.assertEqual(rec["bytes"], size)
            self.assertEqual(rec["file_id"], fid)
            self.assertEqual(rec["cloud"], "ok")
            self.assertIn(date, rec["remote"])
            self.assertNotIn(key, mgr.state["fail"])
        self.assertNotIn(k4, mgr.state["done"], "<32KB 损坏文件绝不误认领")
        self.assertIn(k4, mgr.state["fail"])
        self.assertTrue(any("云盘补录 3 片, 自动消除失败 3 条" in m for m in logs))

        # 再次对账：已被 done 覆盖的不重复补录、不重复消错
        res2 = mgr.verify_cloud(force=True, reconcile_recent_days=4)
        self.assertEqual(res2["reconciled"], 0)
        self.assertEqual(res2["cleared_fails"], 0)
        self.assertEqual(len(mgr.state["done"]), 3)
        self.assertIn(k4, mgr.state["fail"])
        # 云盘文件存在性复查：3 条 cloud_sync done 应被核实为 ok
        self.assertEqual(res2["ok"], 3)
        mgr.stop()

    def test_task011_expired_pull_fail_and_pending_dedup(self):
        """TASK-011 C：超期无本地 pull_fail 归 expired、up_fail 永不过期、clear API 精确清理、pending 去重。"""
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t11_exp"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            names_getter=lambda: {"M1": "正大门"},
            log_cb=lambda _m: None,
        )
        mgr.set_config({"retain_days": 3})
        old_date = time.strftime("%Y-%m-%d", time.localtime(time.time() - 5 * 86400))
        old0, _old1 = mgr._day_range(old_date)
        local_ok = self.base / "cached_old.mp4"
        local_ok.write_bytes(b"C" * 1024)

        # 旧日期日志：1) 无本地 pull_fail -> expired；2) up_fail 永不 expired；3) 有本地旧 pull_fail 保持可重传；4) ok/recovered 保留
        mgr._append_log({
            "ts": old0 + 100, "day": old_date, "mac": "M1", "name": "正大门",
            "start": old0 + 600, "end": old0 + 2400, "slice": "00:10 → 00:40",
            "bytes": 0, "status": "pull_fail", "err": "超期拉流失败", "local_path": "",
        })
        mgr._append_log({
            "ts": old0 + 200, "day": old_date, "mac": "M1", "name": "正大门",
            "start": old0 + 3600, "end": old0 + 5400, "slice": "01:00 → 01:30",
            "bytes": 0, "status": "up_fail", "err": "上传失败待补", "local_path": str(local_ok),
        })
        mgr._append_log({
            "ts": old0 + 300, "day": old_date, "mac": "M1", "name": "正大门",
            "start": old0 + 7200, "end": old0 + 9000, "slice": "02:00 → 02:30",
            "bytes": 0, "status": "pull_fail", "err": "有本地缓存", "local_path": str(local_ok),
        })
        mgr._append_log({
            "ts": old0 + 400, "day": old_date, "mac": "M1", "name": "正大门",
            "start": old0 + 10800, "end": old0 + 12600, "slice": "03:00 → 03:30",
            "bytes": 1000, "status": "ok", "remote": f"/摄像头回放/正大门/{old_date}/0300-0330.mp4",
        })
        mgr._append_log({
            "ts": old0 + 500, "day": old_date, "mac": "M1", "name": "正大门",
            "start": old0 + 14400, "end": old0 + 16200, "slice": "04:00 → 04:30",
            "bytes": 1200, "status": "recovered", "remote": f"/摄像头回放/正大门/{old_date}/0400-0430.mp4",
        })
        report_old = mgr.get_daily_upload_report(old_date)
        rec_by_start = {int(r["start"]): r for r in report_old["records"]}
        self.assertEqual(rec_by_start[old0 + 600]["status"], "expired")
        self.assertEqual(rec_by_start[old0 + 600]["retry_hint"], "已超过爱家云存保留期，云端录像已过期删除")
        self.assertEqual(rec_by_start[old0 + 3600]["status"], "up_fail", "up_fail 本地有 MP4，永不过期")
        self.assertEqual(rec_by_start[old0 + 7200]["status"], "pull_fail", "有有效本地文件不标过期")
        self.assertEqual(report_old["kpi"]["expired"], 1)
        self.assertEqual(report_old["kpi"]["failed"], 2)
        self.assertEqual(report_old["kpi"]["pull_fail"], 1)
        self.assertEqual(report_old["kpi"]["up_fail"], 1)
        cam_old = report_old["per_camera"][0]
        self.assertEqual(cam_old["expired"], 1)
        self.assertEqual(cam_old["fail"], 2)
        self.assertEqual(cam_old["timeline_48"][0], "expired")

        # state["fail"] 同时放置超期无本地 / 超期有本地 / 超期 up_fail / 有效期内失败
        recent_a = int(time.time()) - 3600
        recent_b = recent_a + 1800
        old_a, old_b = old0 + 20000, old0 + 21800
        old_c, old_d = old0 + 24000, old0 + 25800
        old_e, old_f = old0 + 28000, old0 + 29800
        recent_key = f"M1|{recent_a}|{recent_b}"
        with mgr.lock:
            mgr.state["fail"].update({
                f"M1|{old_a}|{old_b}": {"count": 1, "last": old_a, "err": "expired"},
                f"M1|{old_c}|{old_d}": {"count": 1, "last": old_c, "local_path": str(local_ok)},
                f"M1|{old_e}|{old_f}": {"count": 1, "last": old_e, "status": "up_fail", "local_path": str(local_ok)},
                recent_key: {"count": 1, "last": recent_a, "err": "still valid"},
            })
            mgr._state_dirty = True
        mgr._save_state(force=True)
        res = mgr.clear_expired_fail_records()
        self.assertEqual(res["state_removed"], 1)
        self.assertGreaterEqual(res["log_removed"], 1)
        self.assertNotIn(f"M1|{old_a}|{old_b}", mgr.state["fail"])
        self.assertIn(f"M1|{old_c}|{old_d}", mgr.state["fail"])
        self.assertIn(f"M1|{old_e}|{old_f}", mgr.state["fail"])
        self.assertIn(recent_key, mgr.state["fail"])
        saved_state = json.loads(Path(mgr.state_file).read_text(encoding="utf-8"))
        self.assertNotIn(f"M1|{old_a}|{old_b}", saved_state["fail"])
        # 磁盘归档日志：仅移除超期无本地 pull_fail，成功/up_fail/有本地/有效期内失败全部保留
        remaining = [json.loads(line) for line in Path(mgr.log_file).read_text(encoding="utf-8").splitlines() if line.strip()]
        statuses_starts = [(r.get("status"), int(r.get("start") or 0)) for r in remaining]
        self.assertNotIn(("pull_fail", old0 + 600), statuses_starts)
        self.assertIn(("up_fail", old0 + 3600), statuses_starts)
        self.assertIn(("pull_fail", old0 + 7200), statuses_starts)
        self.assertIn(("ok", old0 + 10800), statuses_starts)
        self.assertIn(("recovered", old0 + 14400), statuses_starts)
        self.assertFalse(Path(mgr.log_file + ".tmp").exists())
        mgr.stop()

        # ---- pending 去重：done 覆盖跳过 + 80% 重叠保留较新 + 不超 48 格 ----
        mgr2 = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t11_pending"),
            yk=_FakeYdkjClient(),
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            names_getter=lambda: {"M1": "正大门"},
            log_cb=lambda _m: None,
        )
        date = time.strftime("%Y-%m-%d", time.localtime(time.time() - 86400))
        d0, _d1 = mgr2._day_range(date)
        with mgr2.lock:
            mgr2.state["done"][f"M1|{d0}|{d0 + 1800}"] = {
                "ts": int(time.time()), "bytes": 1000, "cloud": "ok", "name": "正大门",
                "remote": f"/摄像头回放/正大门/{date}/0000-0030.mp4",
            }
            mgr2.state["done"][f"M1|{d0 + 1800}|{d0 + 3600}"] = {
                "ts": int(time.time()), "bytes": 1000, "cloud": "ok", "name": "正大门",
                "remote": f"/摄像头回放/正大门/{date}/0030-0100.mp4",
            }
        seq = {"n": 0}

        def _pending_row(a, b, ts_val):
            seq["n"] += 1
            span = time.strftime("%H%M", time.localtime(int(a))) + "-" + time.strftime("%H%M", time.localtime(int(b)))
            fn = f"cam__正大门__{date}__{span}__M1_{int(a)}_{int(b)}.mp4"
            fp = Path(self.engine.staging_dir) / fn
            fp.write_bytes(b"P" * 1024)
            cpath = f"/摄像头回放/正大门/{date}/{fn}"
            jkey = mgr2.transfer.journal.make_key("acc", cpath, str(fp))
            mgr2.transfer.journal.register_intent(
                key=jkey, account="acc", local_path=str(fp),
                cloud_dir=f"/摄像头回放/正大门/{date}", cloud_name=fn,
                size=1024, scope="backup", overwrite_mode="skip_if_larger",
                delete_local_on_success=True,
                backup_meta={"job_key": f"M1|{a}|{b}", "mac": "M1", "start": int(a), "end": int(b), "name": "正大门"},
            )
            tid = mgr2.transfer.board.begin(
                direction="上传", name=fn, total=1024, cloud_path=cpath, local_path=str(fp),
                scope="backup", state="queued", account="acc", journal_key=jkey,
            )
            with mgr2.transfer.board._lock:
                mgr2.transfer.board._tasks[tid]["created"] = ts_val
                mgr2.transfer.board._tasks[tid]["updated"] = ts_val
            return tid

        # 覆盖在 done 区间内的 pending -> 跳过
        _pending_row(d0 + 60, d0 + 1200, 1000)
        # 重叠 >=80% 的两条 pending -> 保留较新的 3720→5520，丢弃旧的 3600→5400
        _pending_row(d0 + 3600, d0 + 5400, 1000)
        _pending_row(d0 + 3720, d0 + 5520, 2000)
        # 独立待传
        _pending_row(d0 + 7200, d0 + 9000, 1500)
        report = mgr2.get_daily_upload_report(date)
        pending_recs = [r for r in report["records"] if r["status"] == "pending"]
        self.assertEqual(report["kpi"]["pending"], 2)
        self.assertEqual(len(pending_recs), 2)
        self.assertTrue(any(int(r["start"]) == d0 + 3720 for r in pending_recs), "重叠 pending 必须保留较新的一条")
        self.assertFalse(any(int(r["start"]) == d0 + 3600 for r in pending_recs), "旧重叠 pending 必须去重")
        self.assertFalse(any(int(r["start"]) == d0 + 60 for r in pending_recs), "done 已覆盖的 pending 必须跳过")
        self.assertEqual(report["kpi"]["ok"], 2)
        self.assertLessEqual(report["kpi"]["ok"] + report["kpi"]["recovered"] + report["kpi"]["pending"], report["kpi"]["expected"])
        mgr2.stop()

    def test_task011_log_state_stats_journal_overflow_guards(self):
        """TASK-011 D：fail 5000 上限、180 天 daily、登录字段 50 条原子写、board/journal 上限、钉钉回写原子无损。"""
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t11_guard"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            log_cb=lambda _m: None,
        )
        now = time.time()
        base_ts = int(now) - 10000
        with mgr.lock:
            for i in range(camera_backup.STATE_MAX_FAIL + 5):
                a = base_ts + i
                b = a + 600
                mgr.state["fail"][f"M1|{a}|{b}"] = {"count": 1, "last": i + 1, "err": f"f{i}", "name": "客厅"}
            mgr._state_dirty = True
        mgr._prune_state(now)
        self.assertEqual(len(mgr.state["fail"]), camera_backup.STATE_MAX_FAIL)
        self.assertNotIn(f"M1|{base_ts}|{base_ts + 600}", mgr.state["fail"])
        self.assertIn(f"M1|{base_ts + camera_backup.STATE_MAX_FAIL + 4}|{base_ts + camera_backup.STATE_MAX_FAIL + 604}", mgr.state["fail"])
        # archive log 有界读取 + 钉钉回写原子不损文件
        mgr._append_log({
            "ts": int(now), "day": time.strftime("%Y-%m-%d"), "mac": "M2", "name": "大门",
            "start": base_ts, "end": base_ts + 1800, "status": "up_fail", "err": "mock",
        })
        before = [json.loads(x) for x in Path(mgr.log_file).read_text(encoding="utf-8").splitlines() if x.strip()]
        mgr._on_dingtalk_failure_notified([{"mac": "M2", "start": base_ts, "end": base_ts + 1800}])
        after = [json.loads(x) for x in Path(mgr.log_file).read_text(encoding="utf-8").splitlines() if x.strip()]
        self.assertEqual(len(before), len(after))
        self.assertTrue(after[-1]["dingtalk_notified"])
        self.assertFalse(Path(mgr.log_file + ".tmp").exists())
        # 大文件有界读取不崩溃（尾部保留最新记录）
        big_path = Path(mgr.log_file + ".1")
        with open(big_path, "wb") as f:
            f.write(b"x" * (camera_backup.LOG_MAX_BYTES + 4096))
            f.write(b"\n")
            f.write((json.dumps({"status": "ok", "ts": int(now), "day": time.strftime("%Y-%m-%d")}) + "\n").encode("utf-8"))
        recs = mgr._read_archive_log_records()
        self.assertTrue(any(r.get("status") == "ok" for r in recs if int(r.get("ts") or 0) == int(now)))
        mgr.stop()

        # TransferStats daily 仅保留最近 180 天并持久化
        stats_path = self.base / "stats_overflow.json"
        st = direct_transfer.TransferStats(str(stats_path))
        daily = {}
        for i in range(200):
            ds = time.strftime("%Y-%m-%d", time.localtime(now - (200 - i) * 86400))
            daily[ds] = {"up": i, "down": i * 2, "ydkj_down": i * 3}
        st._data["daily"] = daily
        st.add("上传", 123, force_save=True)
        snap = st.snapshot()
        self.assertLessEqual(len(snap["daily"]), 180)
        self.assertEqual(len(snap["daily"]), 180)
        oldest_kept = sorted(daily.keys())[-179]
        self.assertIn(oldest_kept, snap["daily"])
        self.assertNotIn(sorted(daily.keys())[0], snap["daily"])
        today_str = time.strftime("%Y-%m-%d")
        self.assertEqual(snap["daily"][today_str]["up"], 123)
        reloaded = direct_transfer.TransferStats(str(stats_path)).snapshot()
        self.assertEqual(len(reloaded["daily"]), 180)
        self.assertEqual(reloaded["daily"][today_str]["up"], 123)

        # ydkj_login_fields 最多 50 条 + 原子写无 tmp 残留
        ydkj_core._record_login_fields(
            str(self.base / "ydkj_state.json"), "tag0", {"phone": "13900001111", "token": "secret_token_xyz"}
        )
        for i in range(1, 56):
            ydkj_core._record_login_fields(
                str(self.base / "ydkj_state.json"), f"tag{i}", {"phone": "13900001111", "token": "secret_token_xyz", "i": i}
            )
        fields_path = self.base / "ydkj_login_fields.json"
        rows = json.loads(fields_path.read_text(encoding="utf-8"))
        self.assertEqual(len(rows), 50)
        self.assertEqual(rows[-1]["tag"], "tag55")
        self.assertEqual(rows[0]["tag"], "tag6")
        self.assertFalse(Path(str(fields_path) + ".tmp").exists())
        self.assertNotIn("secret_token_xyz", fields_path.read_text(encoding="utf-8"))

        # TransferBoard.set_state 进入终态也触发 MAX_BOARD_ROWS 裁剪
        with mock.patch.object(direct_transfer, "MAX_BOARD_ROWS", 3):
            b2 = direct_transfer.TransferBoard(self.stats)
            tids = [b2.begin("上传", f"f{i}.mp4", 100, state="active") for i in range(6)]
            self.assertEqual(len(b2._tasks), 6)
            for tid in tids[:3]:
                b2.set_state(tid, "done")
            self.assertLessEqual(len(b2._tasks), 3)

        # DirectUploadJournal 自动清孤儿并保留仍有本地缓存的未完成断点
        with mock.patch.object(direct_transfer, "JOURNAL_MAX_ENTRIES", 3):
            jpath = self.base / "journal_guard.json"
            j2 = direct_transfer.DirectUploadJournal(str(jpath))
            valid_files = []
            for i in range(2):
                fp = self.base / f"j_valid_{i}.mp4"
                fp.write_bytes(b"J" * 512)
                valid_files.append(str(fp))
                j2.register_intent(
                    key=f"k_valid_{i}", account="acc", local_path=str(fp),
                    cloud_dir="/摄像头回放", cloud_name=f"v{i}.mp4", size=512, scope="backup",
                )
            for i in range(4):
                j2.register_intent(
                    key=f"k_orphan_{i}", account="acc", local_path=str(self.base / f"missing_{i}.mp4"),
                    cloud_dir="/摄像头回放", cloud_name=f"o{i}.mp4", size=512, scope="backup",
                )
            keys = set(j2.tasks.keys())
            self.assertTrue({"k_valid_0", "k_valid_1"}.issubset(keys), "仍有本地待传缓存的断点绝不能删")
            self.assertLessEqual(len(keys), 3)
            for t in j2.tasks.values():
                self.assertTrue(os.path.isfile(t.get("local_path") or ""))
            self.assertFalse(any(k.startswith("k_orphan_") for k in keys))

    def test_task011_upload_records_ui_expired_handling_offscreen(self):
        """TASK-011 C/E：离屏验证 expired 灰标/不进失败中心/清理按钮刷新/Timeline 灰格与 _style_table 对齐。"""
        os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
        import logging
        import app
        from PySide6.QtCore import Qt
        from PySide6.QtWidgets import QApplication, QPushButton, QTableWidget

        qapp = QApplication.instance() or QApplication([])
        try:
            # _style_table 默认表头左对齐 + center_cols 居中
            tbl = QTableWidget()
            app._style_table(tbl, ["左对齐", "居中列", "普通列"], stretch_cols=(0,), center_cols=(1,))
            self.assertTrue(bool(tbl.horizontalHeader().defaultAlignment() & Qt.AlignLeft))
            self.assertTrue(bool(tbl.horizontalHeader().defaultAlignment() & Qt.AlignVCenter))
            self.assertTrue(bool(tbl.horizontalHeaderItem(1).textAlignment() & Qt.AlignHCenter))
            self.assertFalse(bool(tbl.horizontalHeaderItem(0).textAlignment() & Qt.AlignHCenter))

            # Timeline24hBar 识别 expired 为浅灰并提示保留期
            bar = app.Timeline24hBar()
            bar.set_cells(["expired"] + ["empty"] * 47)
            self.assertEqual(bar.cells[0], "expired")
            tip = app.Timeline24hBar._cell_tooltip(0, "expired")
            self.assertIn("已过期（超爱家云存保留期）", tip)
            self.assertNotEqual(app.TIMELINE_COLORS["expired"], app.TIMELINE_COLORS["fail"])
            bar.resize(360, 22)
            bar.show()
            qapp.processEvents()
            self.assertFalse(bar.grab().isNull())

            ui_data = self.base / "ui_t11"
            with mock.patch.object(app, "DATA_DIR", ui_data):
                win = app.MainWindow()
                win.show()
                qapp.processEvents()
                try:
                    date = time.strftime("%Y-%m-%d")
                    day0, _day1 = win.backup._day_range(date)
                    records = [
                        {"ts": int(time.time()), "time_str": "2026-12-18 00:05:00", "mac": "M1", "name": "正大门",
                         "start": day0, "end": day0 + 1800, "slice": "00:00 → 00:30", "source": "continuous",
                         "bytes": 1000, "elapsed": 0.0, "status": "ok", "cloud_path": "/x/a.mp4", "local_path": "",
                         "err": "", "retry_hint": "", "dingtalk_notified": True},
                        {"ts": int(time.time()), "time_str": "2026-12-18 00:30:00", "mac": "M1", "name": "正大门",
                         "start": day0 + 1800, "end": day0 + 3600, "slice": "00:30 → 01:00", "source": "continuous",
                         "bytes": 0, "elapsed": 0.0, "status": "expired", "cloud_path": "", "local_path": "",
                         "err": "超期拉流失败", "retry_hint": "已超过爱家云存保留期，云端录像已过期删除", "dingtalk_notified": False},
                        {"ts": int(time.time()), "time_str": "2026-12-18 01:00:00", "mac": "M1", "name": "正大门",
                         "start": day0 + 3600, "end": day0 + 5400, "slice": "01:00 → 01:30", "source": "continuous",
                         "bytes": 0, "elapsed": 0.0, "status": "pull_fail", "cloud_path": "", "local_path": "",
                         "err": "真实拉流失败", "retry_hint": "点击「重传」可重新入队拉流/续传", "dingtalk_notified": False},
                    ]
                    timeline = ["ok", "expired", "fail"] + ["empty"] * 45
                    report = {
                        "date": date, "available_dates": [date],
                        "kpi": {"expected": 48, "ok": 1, "recovered": 0, "pending": 0, "pull_fail": 1,
                                "up_fail": 0, "total_fail": 1, "failed": 1, "expired": 1,
                                "total_bytes": 1000, "cameras_count": 1},
                        "per_camera": [{
                            "mac": "M1", "name": "正大门", "expected": 48, "ok": 1, "recovered": 0,
                            "pending": 0, "fail": 1, "expired": 1, "bytes": 1000, "rate_pct": 2.1,
                            "timeline_48": timeline,
                        }],
                        "records": records,
                        "failed_folder": {"path": str(ui_data / "failed_uploads"), "file_count": 0, "total_bytes": 0},
                    }
                    calls = {"clear": 0}
                    with mock.patch.object(win.backup, "get_daily_upload_report", return_value=report):
                        with mock.patch.object(
                            win.backup, "clear_expired_fail_records",
                            side_effect=lambda: (calls.__setitem__("clear", calls["clear"] + 1) or
                                                 {"ok": True, "removed": 2, "state_removed": 1, "log_removed": 1}),
                        ):
                            messages = []
                            with mock.patch.object(app.QMessageBox, "information", side_effect=lambda *a, **kw: messages.append(a[2] if len(a) > 2 else "")):
                                win._refresh_upload_records_ui(force=True)
                                qapp.processEvents()
                                self.assertEqual(win.lbl_ur_kpi_fail.text(), "1")
                                self.assertIn("已过期 1 条", win.lbl_ur_kpi_fail.toolTip())

                                # 逐片流水：expired 灰标、无重传按钮；真实失败仍红色
                                status_rows = {}
                                for r in range(win.tbl_ur_records.rowCount()):
                                    it = win.tbl_ur_records.item(r, 4)
                                    status_rows[it.text()] = r
                                self.assertIn("已过期", status_rows)
                                exp_r = status_rows["已过期"]
                                self.assertEqual(win.tbl_ur_records.item(exp_r, 4).foreground().color().name().upper(), "#86868B")
                                exp_btns = [b.text() for b in win.tbl_ur_records.cellWidget(exp_r, 7).findChildren(QPushButton)]
                                self.assertNotIn("重传", exp_btns, "expired 行不得渲染无效重传按钮")
                                fail_r = status_rows["拉流失败"]
                                self.assertEqual(win.tbl_ur_records.item(fail_r, 4).foreground().color().name().upper(), "#FF3B30")
                                fail_btns = [b.text() for b in win.tbl_ur_records.cellWidget(fail_r, 7).findChildren(QPushButton)]
                                self.assertIn("重传", fail_btns)

                                # 失败中心只展示真实 pull_fail/up_fail，不含 expired
                                win._ur_update_failed_center()
                                qapp.processEvents()
                                self.assertEqual(win.tbl_ur_failed.rowCount(), 1)
                                self.assertEqual(win.tbl_ur_failed.item(0, 3).text(), "拉流失败")
                                self.assertEqual(win._ur_failed_records[0]["status"], "pull_fail")

                                # 摄像头汇总中的 24h 覆盖轴可安全渲染 expired 灰格
                                win._ur_render_camera_table()
                                qapp.processEvents()
                                cam_bar = win.tbl_ur_cameras.cellWidget(0, 7)
                                self.assertIsInstance(cam_bar, app.Timeline24hBar)
                                self.assertEqual(cam_bar.cells[1], "expired")
                                self.assertFalse(cam_bar.grab().isNull())

                                # 清理按钮可调用并刷新
                                self.assertIn("清理已过期记录", win.btn_ur_clear_expired.text())
                                win._ur_last_refresh = 0.0
                                win.btn_ur_clear_expired.click()
                                qapp.processEvents()
                                self.assertEqual(calls["clear"], 1)
                                self.assertGreater(win._ur_last_refresh, 0.0)
                                self.assertTrue(any("已清理 2 条超期拉流失败记录" in m for m in messages))

                            # 几何无裁切
                            win._switch_page(2)
                            qapp.processEvents()
                            page = win.stack.widget(2)
                            self.assertLessEqual(page.minimumSizeHint().width(), page.width())
                            self.assertLessEqual(page.minimumSizeHint().height(), page.height())
                            for i in range(win.ur_tabs.count()):
                                win.ur_tabs.setCurrentIndex(i)
                                qapp.processEvents()
                                sub = win.ur_tabs.widget(i)
                                self.assertLessEqual(sub.minimumSizeHint().width(), sub.width(), f"上传记录子视图{i}宽度裁切")
                                self.assertLessEqual(sub.minimumSizeHint().height(), sub.height(), f"上传记录子视图{i}高度裁切")
                finally:
                    win._force_quit = True
                    try:
                        win.close()
                    except Exception:
                        pass
                    qapp.processEvents()
                    try:
                        win._shutdown_engines()
                    except Exception:
                        pass
        finally:
            for h in list(logging.getLogger().handlers):
                fn = getattr(h, "baseFilename", "")
                if fn.startswith(str(self.base)):
                    try:
                        h.close()
                    except Exception:
                        pass
                    logging.getLogger().removeHandler(h)

    def test_task011_no_3min_micro_slices_chunked_playback_and_live_tail(self):
        """TASK-011 F：72h 回放自动分片合并连续段；实时录制尾片不按 3 分钟切碎；停录短尾仍立刻补齐。"""
        # 1) YdkjClient 72h 查询自动分 3 次 <=24h 查询并合并连续段
        calls = []
        c = ydkj_core.YdkjClient()

        def fake_vss_post(path, payload, device_id, token):
            st, ed = int(payload["startTime"]), int(payload["endTime"])
            calls.append((st, ed))
            self.assertLessEqual(ed - st, 86400, "单次 /playback/getLiveChannel 查询跨度不得超过 24 小时")
            # 模拟服务端单次最多返回 24h
            srv_end = min(ed, st + 86400)
            return {"code": 0, "data": [{"start_time": st, "end_time": srv_end}]}

        ws = 1800000000
        we = ws + 72 * 3600
        with mock.patch.object(ydkj_core, "vss_post", side_effect=fake_vss_post):
            segs = c.get_playback_channels("MAC1", ws, we)
        self.assertEqual(len(calls), 3)
        self.assertEqual([b - a for a, b in calls], [86400, 86400, 86400])
        self.assertEqual(len(segs), 1, "分片边界连续/重叠 <=2s 必须合并为 1 条完整段，绝不出现 24h 断崖")
        self.assertEqual((segs[0]["start_time"], segs[0]["end_time"]), (ws, we))

        # 跨分片重叠/间隔 <=2s 合并，大间隔保留多段
        def fake_vss_post2(path, payload, device_id, token):
            st, ed = int(payload["startTime"]), int(payload["endTime"])
            if st == ws:
                return {"code": 0, "data": [{"startTime": st, "endTime": st + 86400}]}
            if st == ws + 86400:
                return {"code": 0, "data": [{"startTime": st + 2, "endTime": st + 1000},
                                            {"startTime": st + 5000, "endTime": st + 6000}]}
            return {"code": 0, "data": []}

        with mock.patch.object(ydkj_core, "vss_post", side_effect=fake_vss_post2):
            segs2 = c.get_playback_channels("MAC1", ws, ws + 2 * 86400)
        self.assertEqual(len(segs2), 2)
        self.assertEqual(segs2[0]["end_time"], ws + 86400 + 1000)
        self.assertEqual(segs2[1]["start_time"], ws + 86400 + 5000)
        self.assertEqual(segs2[1]["end_time"], ws + 86400 + 6000)

        # 2) 连续 3 次扫描（每 3 分钟前进）：持续录制下只切完整 30 分钟整点片，绝不出 3 分钟小片
        yk = _FakeYdkjClient()
        mac = "AABBCCDDEEFF"
        yk.get_devices = lambda force=True: [{"mac_id": mac, "mac_name": "正大门", "cloud_status": 1}]
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t11_3min"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            names_getter=lambda: {mac: "正大门"},
            log_cb=lambda _m: None,
        )
        mgr.set_config({
            "slice_min": 30, "safe_minutes": 10, "retain_days": 3, "scan_min": 3,
            "retry_delay_min": 3, "min_free_gb": 1, "tmp_max_gb": 2,
        })
        date = time.strftime("%Y-%m-%d")
        day0 = int(time.mktime(time.strptime(date + " 00:00:00", "%Y-%m-%d %H:%M:%S")))
        seg_start = day0 + 19 * 3600 + 30 * 60  # 19:30 整点网格
        ctl = {"we": seg_start + 27 * 60, "e0_mode": "eq"}  # 19:57

        def fake_channels(m, start, end):
            we_cur = ctl["we"]
            e0 = we_cur if ctl["e0_mode"] == "eq" else we_cur + 180
            return [{"start_time": seg_start, "end_time": e0}]

        yk.get_playback_channels = fake_channels
        mgr._scan_window = lambda now_, cfg, deep=False: (seg_start, ctl["we"])

        def queued_slices():
            out = []
            for k in list(mgr.queued):
                parts = str(k).split("|")
                if len(parts) == 3 and parts[0] == mac:
                    out.append((int(parts[1]), int(parts[2])))
            return sorted(out)

        with mock.patch.object(mgr, "_ensure_workers"):
            # Scan1 19:57（e0 == we）：正在录制尾片不足 30 分钟 -> 不入队任何 3 分钟小片
            r1 = mgr.scan_once()
            self.assertTrue(r1["ok"], r1)
            self.assertEqual(queued_slices(), [], "持续录制中的 19:30→19:57 尾片不得切成 3 分钟小片")
            # Scan2 20:00（e0 > we）：跨过 30 分钟整点网格 -> 仅切出完整 19:30→20:00
            ctl["we"] = seg_start + 30 * 60
            ctl["e0_mode"] = "gt"
            r2 = mgr.scan_once()
            self.assertTrue(r2["ok"], r2)
            self.assertEqual(queued_slices(), [(seg_start, seg_start + 1800)], "只允许整点网格完整 30 分钟切片")
            # Scan3 20:03（e0 == we）：新尾片 20:00→20:03 仍在录制 -> 等待录满，绝不产生 3 分钟小片
            ctl["we"] = seg_start + 33 * 60
            ctl["e0_mode"] = "eq"
            r3 = mgr.scan_once()
            self.assertTrue(r3["ok"], r3)
            self.assertEqual(queued_slices(), [(seg_start, seg_start + 1800)])
            # Scan4 20:30 -> 再切下一完整整点片
            ctl["we"] = seg_start + 60 * 60
            ctl["e0_mode"] = "gt"
            r4 = mgr.scan_once()
            self.assertTrue(r4["ok"], r4)
            self.assertEqual(
                queued_slices(),
                [(seg_start, seg_start + 1800), (seg_start + 1800, seg_start + 3600)],
            )

            # 3) 真正停录超过 60 秒的短尾片（e0 < we - 60）必须一秒不漏立刻入队
            mgr.queued.clear()
            stop_start = day0 + 21 * 3600
            stop_end = stop_start + 180  # 21:00→21:03 真停录短尾
            ctl["we"] = stop_start + 7 * 60  # 21:07，e0=21:03 < we-60
            yk.get_playback_channels = lambda m, start, end: [{"start_time": stop_start, "end_time": stop_end}]
            mgr._scan_window = lambda now_, cfg, deep=False: (day0 + 18 * 3600, ctl["we"])
            r5 = mgr.scan_once()
            self.assertTrue(r5["ok"], r5)
            self.assertEqual(queued_slices(), [(stop_start, stop_end)], "真正停录的短尾片必须立刻补齐")
        mgr.stop()

    def test_task011_board_active_first_and_exact_retain_guard(self):
        """TASK-011 补充验收：1) TransferBoard.snapshot 正在直传绝对置顶；2) 按 retain_days 精确到秒全入口拦截超期拉流。"""
        # 1) 正在直传（active）在 600 个排队任务下必须置顶，queued 按最老优先升序
        stats = direct_transfer.MonthlyStats(str(self.base / "st_order.json"))
        board = direct_transfer.TransferBoard(stats)
        tid_active = board.begin("上传", "first_active.mp4", 1024, cloud_path="/cam/1.mp4", account="acc1", scope="backup")
        board.set_state(tid_active, "active")
        tid_q1 = board.begin("上传", "next_queued.mp4", 1024, cloud_path="/cam/2.mp4", account="acc1", scope="backup")
        for i in range(3, 603):
            board.begin("上传", f"q_{i}.mp4", 1024, cloud_path=f"/cam/{i}.mp4", account="acc1", scope="backup")
        snap = board.snapshot(scope="backup")
        self.assertEqual(len(snap), 602, "活跃与排队中的全部 602 个任务不得被裁剪")
        self.assertEqual(snap[0]["id"], tid_active, "正在直传的任务必须排在最顶端")
        self.assertEqual(snap[1]["id"], tid_q1, "排队任务应按最早先传顺序紧随其后")

        # 2) 按云存储保留天数精确到秒拦截：backup_day / redownload / retry_single_slice / retry_failed_for_day 绝不拉超期录像
        yk = _FakeYdkjClient()
        mac = "MAC_RET"
        yk.get_devices = lambda force=True: [{"mac_id": mac, "mac_name": "门右", "cloud_status": 1}]
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t11_ret"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            names_getter=lambda: {mac: "门右"},
            log_cb=lambda _m: None,
        )
        mgr.set_config({"retain_days": 3, "min_free_gb": 1})
        now = int(time.time())
        expired_start = now - 3 * 86400 - 10  # 刚好超 3 天 10 秒
        expired_end = expired_start + 1800
        self.assertTrue(mgr._is_beyond_retain(expired_start, margin_sec=0))
        self.assertFalse(mgr._is_beyond_retain(now - 2 * 86400, margin_sec=180))

        # backup_day 查 5 天前整日直接拦截，不调拉流
        old_day = time.strftime("%Y-%m-%d", time.localtime(now - 5 * 86400))
        r_bd = mgr.backup_day(old_day)
        self.assertTrue(r_bd["ok"])
        self.assertEqual(r_bd["queued"], 0)
        self.assertIn("已超过云存保留期", r_bd.get("msg", ""))

        # redownload 精确拒绝超期片段
        r_rd = mgr.redownload(f"{mac}|{expired_start}|{expired_end}")
        self.assertFalse(r_rd["ok"])
        self.assertIn("已超过云存保留期", r_rd.get("msg", ""))

        # retry_single_slice 对无本地文件的超期拉流失败拒绝入队
        self.assertFalse(mgr.retry_single_slice(mac, expired_start, expired_end))
        self.assertEqual(len(mgr.queued), 0)

        # retry_failed_for_day 跳过超期 pull_fail
        exp_day = time.strftime("%Y-%m-%d", time.localtime(expired_start))
        mgr.state["fail"][f"{mac}|{expired_start}|{expired_end}"] = {"count": 1, "last": now - 100, "name": "门右"}
        self.assertEqual(mgr.retry_failed_for_day(exp_day, mac=mac), 0)
        self.assertEqual(len(mgr.queued), 0)
        mgr.stop()

    def test_task011_purge_scope_and_cleanup_short_fragments(self):
        """验证：1) purge_scope 显式清空待传队列并安全删监控缓存、不碰手动原文件；2) 清理云盘 <10 分钟碎片仅动有效期内且走回收站。"""
        # 1) purge_scope 测试
        staging_f = Path(self.engine.staging_dir) / "cam__门右__2026-12-16__1957-2000__MAC1_100_280.mp4"
        staging_f.write_bytes(b"X" * 4096)
        user_f = self.base / "user_important.mp4"
        user_f.write_bytes(b"U" * 2048)

        jk_bk = "bk_purge_key_1"
        self.engine.journal.register_intent(
            jk_bk,
            account="acc1",
            local_path=str(staging_f),
            cloud_dir="/摄像头回放/门右/2026-12-16",
            cloud_name="1957-2000.mp4",
            size=4096,
            scope="backup",
            delete_local_on_success=True,
        )
        tid_bk = self.engine.board.begin(
            "上传", "1957-2000.mp4", 4096,
            cloud_path="/摄像头回放/门右/2026-12-16/1957-2000.mp4",
            local_path=str(staging_f), scope="backup", state="queued",
            account="acc1", journal_key=jk_bk,
        )
        tid_norm = self.engine.board.begin(
            "上传", "user_important.mp4", 2048,
            cloud_path="/user_important.mp4",
            local_path=str(user_f), scope="normal", state="queued",
            account="acc1",
        )
        # 清空监控待传队列：删 staging 缓存与账本，不影响手动任务与用户原文件
        r_bk = self.engine.purge_scope("backup", delete_backup_cache=True)
        self.assertGreaterEqual(r_bk["cancelled"], 1)
        self.assertEqual(r_bk["deleted_files"], 1)
        self.assertFalse(staging_f.exists(), "监控 staging 缓存应被安全删除")
        self.assertEqual(self.engine.journal.pending_tasks(scope="backup"), [])
        self.assertTrue(user_f.exists(), "用户原文件绝不可被删除")
        self.assertIsNotNone(self.engine.board.get_task(tid_norm))

        # 清空手动队列：取消任务但绝不删用户原文件
        r_nm = self.engine.purge_scope("normal", delete_backup_cache=False)
        self.assertGreaterEqual(r_nm["cancelled"], 1)
        self.assertEqual(r_nm["deleted_files"], 0)
        self.assertTrue(user_f.exists(), "清空手动队列绝不可删除用户本地原文件")
        self.assertIsNone(self.engine.board.get_task(tid_bk))

        # 2) cleanup_short_fragments_and_repull 测试
        yk = _FakeYdkjClient()
        mac = "MAC_FRAG"
        yk.get_devices = lambda force=True: [{"mac_id": mac, "mac_name": "门右", "cloud_status": 1}]
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_t11_frag"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            names_getter=lambda: {mac: "门右"},
            log_cb=lambda _m: None,
        )
        mgr.set_config({"retain_days": 3, "min_free_gb": 1})
        now = int(time.time())
        # a) 1 天前的 3 分钟碎片 -> 应被识别并移入回收站
        k_frag_ok = f"{mac}|{now - 86400}|{now - 86400 + 180}"
        # b) 1 天前的 30 分钟正常片 -> 绝不动
        k_full = f"{mac}|{now - 86400 + 1800}|{now - 86400 + 3600}"
        # c) 距过期只剩 30 分钟的临期 3 分钟碎片 -> 安全底线(<2h)绝不动！
        k_near_exp = f"{mac}|{now - 3 * 86400 + 1800}|{now - 3 * 86400 + 1980}"
        mgr.state["done"][k_frag_ok] = {"bytes": 20 * 1024 * 1024, "file_id": "fid_frag_1", "remote": "/摄像头回放/门右/d/1957-2000.mp4"}
        mgr.state["done"][k_full] = {"bytes": 150 * 1024 * 1024, "file_id": "fid_full_1", "remote": "/摄像头回放/门右/d/2000-2030.mp4"}
        mgr.state["done"][k_near_exp] = {"bytes": 15 * 1024 * 1024, "file_id": "fid_near_1", "remote": "/摄像头回放/门右/d/0000-0003.mp4"}

        prev = mgr.cleanup_short_fragments_and_repull(max_minutes=10, dry_run=True)
        self.assertTrue(prev["ok"])
        self.assertEqual(prev["count"], 1, "只应选中安全有效期内 <10 分钟的碎片")

        trashed_batches = []
        fake_client = mock.MagicMock()
        fake_client.trash.side_effect = lambda ids: trashed_batches.append(list(ids))
        with mock.patch.object(mgr, "resolve_target", return_value={"account": "acc1", "client": fake_client, "cloud_root": "/摄像头回放"}), \
             mock.patch.object(mgr, "scan_once", return_value={"ok": True, "queued": 1}) as m_scan:
            res = mgr.cleanup_short_fragments_and_repull(max_minutes=10, dry_run=False)
        self.assertTrue(res["ok"])
        self.assertEqual(res["trashed"], 1)
        self.assertEqual(res["removed"], 1)
        self.assertEqual(res["requeued"], 1)
        self.assertEqual(trashed_batches, [["fid_frag_1"]])
        self.assertNotIn(k_frag_ok, mgr.state["done"])
        self.assertIn(k_full, mgr.state["done"], "正常 30 分钟片绝不可动")
        self.assertIn(k_near_exp, mgr.state["done"], "距过期不足 2 小时的临期碎片绝不可动")
        m_scan.assert_called_once_with(force=True)
        mgr.stop()

    def test_v108_stale_missing_local_up_fail_cleanup_and_silent_worker_drop(self):
        """v1.0.8：手动删缓存遗留的 [UPLOAD] 本地文件不存在 up_fail 不混入失败待补、不被一键重传误拉碎片、可一键清理，且直传线程静默清断点不刷红错。"""
        yk = _FakeYdkjClient()
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_v108_stale"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            names_getter=lambda: {"M1": "门右"},
            log_cb=lambda _m: None,
        )
        mgr.set_config({"retain_days": 3})
        today = time.strftime("%Y-%m-%d")
        d0, _ = mgr._day_range(today)
        real_mp4 = self.base / "real_failed.mp4"
        real_mp4.write_bytes(b"M" * 4096)
        missing_mp4 = str(self.base / "deleted_pending_2055-2058.mp4")

        # 1) 写入 1 条本地文件已被删除的 3 分钟僵尸 up_fail + 1 条磁盘上真实存在的有效 up_fail
        mgr._append_log({
            "ts": int(time.time()), "day": today, "mac": "M1", "name": "门右",
            "start": d0 + 600, "end": d0 + 780, "slice": "00:10 → 00:13",
            "bytes": 0, "status": "up_fail", "err": "[UPLOAD] 本地文件不存在: " + missing_mp4,
            "local_path": missing_mp4,
        })
        mgr._append_log({
            "ts": int(time.time()), "day": today, "mac": "M1", "name": "门右",
            "start": d0 + 3600, "end": d0 + 5400, "slice": "01:00 → 01:30",
            "bytes": 0, "status": "up_fail", "err": "网络超时",
            "local_path": str(real_mp4),
        })
        with mgr.lock:
            mgr.state["fail"][f"M1|{d0 + 600}|{d0 + 780}"] = {
                "count": 1, "last": int(time.time()), "status": "up_fail",
                "err": "[UPLOAD] 本地文件不存在", "local_path": missing_mp4, "name": "门右",
            }
            mgr.state["fail"][f"M1|{d0 + 3600}|{d0 + 5400}"] = {
                "count": 1, "last": int(time.time()), "status": "up_fail",
                "err": "网络超时", "local_path": str(real_mp4), "name": "门右",
            }

        rep = mgr.get_daily_upload_report(today)
        by_s = {int(r["start"]): r for r in rep["records"]}
        self.assertEqual(by_s[d0 + 600]["status"], "expired", "本地缓存已删除的僵尸 up_fail 应归灰为 expired，不混入红色失败待补")
        self.assertIn("本地缓存已删除", by_s[d0 + 600]["retry_hint"])
        self.assertEqual(by_s[d0 + 3600]["status"], "up_fail", "磁盘上真实存在的 failed_uploads MP4 必须保留 up_fail")
        self.assertEqual(rep["kpi"]["failed"], 1)
        self.assertEqual(rep["kpi"]["expired"], 1)

        # 一键重传必须跳过并清理僵尸 up_fail，绝不重新拉流 3 分钟碎片
        with mock.patch.object(mgr, "enqueue", return_value=True) as m_enq:
            mgr.retry_failed_for_day(today)
            enqueued_spans = [(c.args[1], c.args[2]) for c in m_enq.call_args_list]
        self.assertNotIn((d0 + 600, d0 + 780), enqueued_spans, "僵尸 3 分钟 up_fail 绝不能被一键重传重新拉流")

        # 重新放入 state["fail"] 测试 clear_expired_fail_records 精确清除僵尸、保护真 MP4
        with mgr.lock:
            mgr.state["fail"][f"M1|{d0 + 600}|{d0 + 780}"] = {
                "count": 1, "last": int(time.time()), "status": "up_fail",
                "err": "[UPLOAD] 本地文件不存在", "local_path": missing_mp4, "name": "门右",
            }
            mgr.state["fail"][f"M1|{d0 + 3600}|{d0 + 5400}"] = {
                "count": 1, "last": int(time.time()), "status": "up_fail",
                "err": "网络超时", "local_path": str(real_mp4), "name": "门右",
            }
        cr = mgr.clear_expired_fail_records()
        self.assertEqual(cr["state_removed"], 1)
        self.assertGreaterEqual(cr["log_removed"], 1)
        self.assertNotIn(f"M1|{d0 + 600}|{d0 + 780}", mgr.state["fail"])
        self.assertIn(f"M1|{d0 + 3600}|{d0 + 5400}", mgr.state["fail"])

        # 2) DirectTransferEngine 遇到已被手动删除的 backup 本地缓存：静默清理断点，不触发 on_backup_upload_failed，不入无限重试
        fail_cb_hits = []
        self.engine.on_backup_upload_failed = lambda bm, err, lp="": fail_cb_hits.append((bm, err, lp))
        ghost = Path(self.engine.staging_dir) / "ghost_backup_2055-2058.mp4"
        ghost.write_bytes(b"G" * 2048)
        # 模拟用户手动删掉本地缓存后入队/恢复
        ghost.unlink()
        tid = self.engine.enqueue_staged_backup(
            staged_path=str(ghost),
            cloud_dir_path="/摄像头回放/门右/2026-12-16",
            cloud_name="2055-2058.mp4",
            account="acc1",
            backup_meta={"mac": "M1", "name": "门右", "start": d0 + 600, "end": d0 + 780, "day": today},
        )
        deadline = time.time() + 5.0
        row_state = ""
        while time.time() < deadline:
            rows = [r for r in self.engine.board.snapshot(scope="backup") if r["id"] == tid]
            if rows and rows[0]["state"] == "cancelled":
                row_state = "cancelled"
                break
            time.sleep(0.05)
        self.assertEqual(row_state, "cancelled", "本地缓存已删除的监控上传任务应静默取消")
        self.assertEqual(len(fail_cb_hits), 0, "本地缓存已删绝不能刷屏回调 on_backup_upload_failed")
        with self.engine._jobs_lock:
            retry_tids = [rj.get("tid") for _, rj in self.engine._retry_backup_jobs]
        self.assertNotIn(tid, retry_tids, "本地缓存已删绝不能进入无限退避重试队列")
        mgr.stop()

    def test_v108_scan_and_verify_progress_callback_and_dialog_offscreen(self):
        """v1.0.8：scan_once/verify_cloud 逐台/逐目录上报实时进度；ScanProgressDialog 离屏正常渲染与安全关闭。"""
        yk = _FakeYdkjClient()
        mac1, mac2 = "MAC_P1", "MAC_P2"
        now = int(time.time())
        yk.get_devices = lambda force=True: [
            {"mac_id": mac1, "mac_name": "正大门", "cloud_status": 1},
            {"mac_id": mac2, "mac_name": "门右", "cloud_status": 1},
        ]
        yk.get_playback_channels = lambda mac, s, e: [
            {"start_time": now - 7200, "end_time": now - 5400}
        ]
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_v108_prog"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
            names_getter=lambda: {mac1: "正大门", mac2: "门右"},
            log_cb=lambda _m: None,
        )
        mgr.set_config({"retain_days": 3, "min_free_gb": 1, "slice_min": 30})
        events = []
        with mock.patch.object(mgr, "resolve_target", return_value={"account": "acc1", "client": self.client, "cloud_root": "/摄像头回放"}), \
             mock.patch.object(mgr, "_ensure_workers"):
            res = mgr.scan_once(force=True, on_progress=events.append)
        self.assertTrue(res["ok"])
        self.assertEqual(res["devices_cloud"], 2)
        stages = [e.get("stage") for e in events]
        self.assertIn("init", stages)
        self.assertIn("camera", stages)
        self.assertIn("camera_done", stages)
        self.assertEqual(stages[-1], "done")
        cam_done_details = [e.get("detail", "") for e in events if e.get("stage") == "camera_done"]
        self.assertEqual(len(cam_done_details), 2)
        self.assertTrue(any("正大门" in d for d in cam_done_details))
        self.assertTrue(any("门右" in d for d in cam_done_details))

        # 离屏验证 ScanProgressDialog
        os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
        from PySide6.QtWidgets import QApplication
        import app as app_mod

        qapp = QApplication.instance() or QApplication([])
        dlg = app_mod.ScanProgressDialog(None, title="扫描补漏 / 查漏补缺")
        dlg.show()
        for ev in events:
            dlg._apply_progress(ev)
        dlg._apply_finished(True, "扫描完成：共 2 台", (2, 0, 2))
        qapp.processEvents()
        self.assertEqual(dlg.pbar.value(), 100)
        self.assertEqual(dlg.btn_close.text(), "完成")
        self.assertIn("正大门", dlg.txt_detail.toPlainText())
        self.assertIn("门右", dlg.txt_detail.toPlainText())
        dlg.close()
        # 关闭后再次 post_progress / post_finished 必须静默安全无异常
        dlg.post_progress({"label": "after_close"})
        dlg.post_finished(True, "after_close")
        qapp.processEvents()
        mgr.stop()
        # 若单跑此用例触发了 app 首次 import 创建 app.log 句柄，及时释放以便 tmp.cleanup()
        import logging as _logging
        for _h in list(_logging.getLogger().handlers):
            if isinstance(_h, _logging.FileHandler) and str(self.base) in str(getattr(_h, "baseFilename", "")):
                _logging.getLogger().removeHandler(_h)
                try:
                    _h.close()
                except Exception:
                    pass


if __name__ == "__main__":
    unittest.main()
