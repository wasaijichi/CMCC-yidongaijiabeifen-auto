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

            def probe_cameras_and_bitrate(self, sample_live=False):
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
        yk.get_playback_channels = lambda m, start, end: [{"start_time": ws1, "end_time": we}]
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
            self.assertEqual(slices[-1][1], we)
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


if __name__ == "__main__":
    unittest.main()
