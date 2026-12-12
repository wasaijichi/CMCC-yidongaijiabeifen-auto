# -*- coding: utf-8 -*-
"""核心引擎自动化单元测试（纯内存离线桩：直传、崩溃恢复续传、一秒不漏精确差集）。"""
import base64
import hashlib
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import camera_backup
import direct_transfer
import token_store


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
        """验证从移动爱家自动读取云存摄像头数量与实测码率（含新装无历史时自动10秒回放采样与清理）。"""
        yk = _FakeYdkjClient()
        yk.get_devices = lambda force=False: [
            {"mac_id": "M1", "mac_name": "客厅", "cloud_status": 1},
            {"mac_id": "M2", "mac_name": "门口", "cloud_status": 1},
            {"mac_id": "M3", "mac_name": "无云存", "cloud_status": 0},
        ]
        mgr = camera_backup.CameraBackupManager(
            data_dir=str(self.base / "bk_probe"),
            yk=yk,
            transfer_engine=self.engine,
            ffmpeg_getter=lambda: "fake_ffmpeg",
        )
        # 1) 新装无历史归档时，自动调用 _sample_live_playback_bps 实测码率
        with mock.patch.object(mgr, "_sample_live_playback_bps", return_value=(160 * 1024.0, "爱家云回放实测(10秒样本)")):
            res = mgr.probe_cameras_and_bitrate(sample_live=True)
        self.assertTrue(res["ok"])
        self.assertEqual(res["total_cameras"], 3)
        self.assertEqual(res["cloud_cameras"], 2)
        self.assertAlmostEqual(res["gb_per_hour"], round(160 * 1024.0 * 3600 / float(1 << 30), 2), places=2)
        self.assertIn("爱家云回放实测", res["bitrate_source"])

        # 2) 已有历史归档时，直接用历史真实归档码率，不再发采样请求
        mgr.state["done"]["M1|1000|2800"] = {"bytes": 216 * 1024 * 1024, "cloud": "ok"}  # 1800s = 216MB -> 122.88KB/s
        with mock.patch.object(mgr, "_sample_live_playback_bps", side_effect=AssertionError("不应触发采样")):
            res2 = mgr.probe_cameras_and_bitrate(sample_live=True)
        self.assertTrue(res2["ok"])
        self.assertEqual(res2["cloud_cameras"], 2)
        self.assertIn("历史归档实测", res2["bitrate_source"])

    def test_ffmpeg_bundled_available(self):
        ff = camera_backup.find_ffmpeg()
        self.assertTrue(bool(ff and os.path.isfile(ff)), f"ffmpeg not found: {ff}")


if __name__ == "__main__":
    unittest.main()
