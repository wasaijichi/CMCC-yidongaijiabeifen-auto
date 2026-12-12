# -*- coding: utf-8 -*-
"""本地凭据存储（多账号）：每个账号一条登录态，轻混淆保存。

防覆盖加固机制：
1. 解析失败记为 corrupt 状态，坏文件另存为 `auth.json.corrupt-<时间戳>`；
2. corrupt 状态下不轮转 `.bak`，保住上一次的好备份；
3. 拒绝用「0 个账号」的表覆盖仍有账号的 `.bak`（除非显式 force）。
"""
import base64
import json
import logging
import os
import pathlib
import shutil
import sys
import threading
import time

log = logging.getLogger("token_store")


def _resolve_app_dir() -> pathlib.Path:
    """默认固定在软件所在当前目录的 data/ 下（绝不跑到 C 盘 AppData 做缓存）。"""
    custom = (os.environ.get("CMCC_DATA_DIR") or "").strip()
    if custom:
        return pathlib.Path(custom)
    if getattr(sys, "frozen", False):
        base = pathlib.Path(sys.executable).resolve().parent
    else:
        base = pathlib.Path(__file__).resolve().parent
    return base / "data"


APP_DIR = _resolve_app_dir()
AUTH_FILE = APP_DIR / "auth.json"
BAK_FILE = APP_DIR / "auth.json.bak"

_LOCK = threading.RLock()
_LAST_READ = {"state": "unknown", "error": ""}


class CredentialError(RuntimeError):
    """拒绝写入（会覆盖已有登录态）时抛出，调用方可提示用户。"""


def configure_data_dir(path: str | pathlib.Path):
    """重新指定数据目录（用于测试或便携模式）。"""
    global APP_DIR, AUTH_FILE, BAK_FILE, _LAST_READ
    with _LOCK:
        APP_DIR = pathlib.Path(path)
        AUTH_FILE = APP_DIR / "auth.json"
        BAK_FILE = APP_DIR / "auth.json.bak"
        _LAST_READ = {"state": "unknown", "error": ""}


def _xor(data: bytes, key: str) -> bytes:
    k = key.encode("utf-8")
    return bytes(b ^ k[i % len(k)] for i, b in enumerate(data))


def _decode(blob: str) -> dict:
    return json.loads(_xor(base64.b64decode(blob), "cloud139-mount"))


def _read_raw() -> dict:
    global _LAST_READ
    if not AUTH_FILE.exists():
        _LAST_READ = {"state": "missing", "error": ""}
        return {"accounts": {}, "letters": {}}

    try:
        payload = _decode(AUTH_FILE.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("payload 不是 dict")
    except Exception as exc:
        _LAST_READ = {"state": "corrupt", "error": str(exc)}
        log.warning("凭据文件解析失败，本次不覆盖 .bak：%s", exc)
        return {"accounts": {}, "letters": {}}

    _LAST_READ = {"state": "ok", "error": ""}
    if payload.get("authorization") and not payload.get("accounts"):
        acc = payload.get("account") or ""
        item = {"authorization": payload["authorization"], "account": acc}
        item.update(payload.get("extra") or {})
        payload = {"accounts": {acc: item}, "letters": {}}
    payload.setdefault("accounts", {})
    payload.setdefault("letters", {})
    return payload


def _bak_account_count() -> int:
    try:
        payload = _decode(BAK_FILE.read_text(encoding="utf-8"))
        return len(payload.get("accounts") or {})
    except Exception:
        return 0


def _write_raw(payload: dict, force: bool = False):
    global _LAST_READ
    APP_DIR.mkdir(parents=True, exist_ok=True)
    state = _LAST_READ.get("state")

    if not force and not (payload.get("accounts") or {}):
        bak_n = _bak_account_count()
        if bak_n:
            raise CredentialError(
                f"拒绝用空账号表覆盖凭据（备份里还有 {bak_n} 个账号）；"
                f"若确需清空请显式调用 remove_account/clear"
            )

    if state == "corrupt" and AUTH_FILE.exists():
        try:
            bad = AUTH_FILE.with_name(f"auth.json.corrupt-{time.strftime('%Y%m%d-%H%M%S')}")
            shutil.copy2(AUTH_FILE, bad)
            log.warning("已把损坏的凭据留档：%s", bad.name)
        except OSError:
            pass
    elif AUTH_FILE.exists():
        try:
            BAK_FILE.write_bytes(AUTH_FILE.read_bytes())
        except OSError:
            pass

    blob = base64.b64encode(
        _xor(json.dumps(payload, ensure_ascii=False).encode("utf-8"), "cloud139-mount")
    ).decode()
    tmp = AUTH_FILE.with_suffix(".json.tmp")
    tmp.write_text(blob, encoding="utf-8")
    os.replace(tmp, AUTH_FILE)

    try:
        check = _decode(AUTH_FILE.read_text(encoding="utf-8"))
        if check.get("accounts") != payload.get("accounts"):
            log.error(
                "凭据回读不一致（写入 %d 个账号，读回 %d 个）",
                len(payload.get("accounts") or {}),
                len(check.get("accounts") or {}),
            )
        else:
            _LAST_READ = {"state": "ok", "error": ""}
    except Exception as exc:
        log.error("凭据写入后回读失败：%s", exc)


def health() -> dict:
    with _LOCK:
        _read_raw()
        return {
            "state": _LAST_READ.get("state"),
            "error": _LAST_READ.get("error"),
            "file": str(AUTH_FILE),
        }


def save_account(
    account: str,
    authorization: str,
    extra: dict | None = None,
    provider: str = "139",
):
    with _LOCK:
        raw = _read_raw()
        item = {
            "authorization": authorization,
            "account": account,
            "provider": provider,
            "saved_at": time.time(),
        }
        item.update(extra or {})
        raw["accounts"][account] = item
        _write_raw(raw)


def update_account_token(account: str, authorization: str):
    """续期后更新指定账号的 authorization（保留其余字段）。"""
    with _LOCK:
        raw = _read_raw()
        item = raw["accounts"].get(account)
        if not item:
            return False
        item["authorization"] = authorization
        item["saved_at"] = time.time()
        _write_raw(raw)
        return True


def load_accounts(provider: str | None = None) -> dict:
    with _LOCK:
        accs = dict(_read_raw()["accounts"])
        if provider:
            return {
                k: v
                for k, v in accs.items()
                if (v.get("provider") or "139") == provider
            }
        return accs


def remove_account(account: str):
    with _LOCK:
        raw = _read_raw()
        raw["accounts"].pop(account, None)
        raw["letters"].pop(account, None)
        _write_raw(raw, force=True)


def set_drive_letter(account: str, letter: str):
    with _LOCK:
        raw = _read_raw()
        raw["letters"][account] = letter
        _write_raw(raw)


def get_drive_letter(account: str) -> str | None:
    with _LOCK:
        return _read_raw()["letters"].get(account)


def load():
    for phone, item in load_accounts().items():
        out = {
            "authorization": item.get("authorization"),
            "account": item.get("account") or phone,
            "provider": item.get("provider") or "139",
        }
        for k in ("user_domain_id", "router_info"):
            if item.get(k) is not None:
                out[k] = item[k]
        return out
    return None


def clear():
    with _LOCK:
        try:
            AUTH_FILE.unlink(missing_ok=True)
            _LAST_READ["state"] = "missing"
        except OSError:
            pass
