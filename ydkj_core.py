# -*- coding: utf-8 -*-
"""
ydkj_core.py — 移动看家(移动爱家)完整 API 客户端
==================================================
全部协议逆向自网页版(video.komect.com/ydkj), 三套签名体系均已实测验证:

  A. VSS 签名 (HMAC-SHA256, secret: gXdmxU485rTJaHw7)
     → 扫码登录 / createPlayback / getLiveChannel 等网关接口
  B. h5player MD5 签名 (secret: html5_open_api_check_secret)
     → thirdLogin (VSS token → 流媒体 sdToken)
  C. 业务 MD5 签名 (secret: r8rw4d1kjwqgqqto9dwsq3ew0ip2np1b)
     → queryList 设备列表 (含每设备 jwtoken + baseUrl)

流地址获取(无需额外签名):
  GET {baseUrl}/dcs/device/getLiveAddress?macId=X   + jwtoken 头
  POST {baseUrl}/dcs/device/keepOpenLiveAddress     (保活防过期)
"""
import base64
import hashlib
import hmac
import json
import os
import random
import string
import threading
import time
import uuid
from urllib.parse import quote, unquote
from urllib import request as urlreq
from urllib.error import HTTPError, URLError

# ============ 免疫系统代理 ============
# urlopen 默认读取 Windows 系统代理(注册表)与环境变量;
# 当其他软件(如云手机类工具)开启本地代理后关闭, 会留下死代理
# 导致所有 API 请求 connection refused。这里强制直连。
_OPENER = urlreq.build_opener(urlreq.ProxyHandler({}))


def _open(req, timeout):
    """无代理直连版 urlopen"""
    return _OPENER.open(req, timeout=timeout)


def _mask_val(v):
    """脱敏：短值原样，长值只留前 4 位 + 长度"""
    s = str(v)
    if len(s) <= 8:
        return s
    return s[:4] + "...(%d)" % len(s)


def _record_login_fields(state_file, tag, data):
    """把登录接口返回的字段名/脱敏值记到 .data/ydkj_login_fields.json
    （用于分析返回里有没有可续期的长期凭证；不记明文 token）"""
    try:
        if not state_file or not isinstance(data, dict):
            return
        d = os.path.dirname(state_file) or "."
        if d and not os.path.exists(d):
            os.makedirs(d, exist_ok=True)
        path = os.path.join(d, "ydkj_login_fields.json")
        rows = []
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    rows = json.load(f)
                if not isinstance(rows, list):
                    rows = []
            except Exception:
                rows = []
        rows.append({
            "ts": int(time.time()),
            "time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "tag": tag,
            "fields": {str(k): _mask_val(v) for k, v in data.items()},
        })
        rows = rows[-20:]
        with open(path, "w", encoding="utf-8") as f:
            json.dump(rows, f, ensure_ascii=False, indent=2)
    except Exception:
        pass

# ================= 配置 =================
VSS_BASE = 'https://video.komect.com'
VSS_TENANT = '95667344'
VSS_APPKEY = 'VBM25nuRMSJj'
VSS_SECRET = 'gXdmxU485rTJaHw7'

H5_BASE = 'https://h5player-lf.camera.komect.com'
H5_SECRET = 'html5_open_api_check_secret'   # 注意 api_check 有下划线

BIZ_SECRET = 'r8rw4d1kjwqgqqto9dwsq3ew0ip2np1b'
PRODUCT_KEY = '148cd55a-2eb'

UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/155.0.0.0 Safari/537.36')


# ============ A. VSS 签名 (HMAC-SHA256) ============
def _js_uri(s):
    return quote(str(s), safe="!'()*~").replace('*', '%2A')


def _vss_sign(method, params):
    q = '&'.join(_js_uri(k) + '=' + _js_uri(params[k])
                 for k in sorted(params.keys()))
    ss = method.upper() + '&' + _js_uri('/') + '&' + _js_uri(q)
    key = (VSS_SECRET + '&').encode('utf-8')
    return base64.b64encode(
        hmac.new(key, ss.encode('utf-8'), hashlib.sha256).digest()).decode()


def _nonce6():
    return ''.join(random.choice(string.ascii_lowercase + string.digits)
                   for _ in range(6))


def vss_post(path, body, device_id, auth_token=None, timeout=20):
    """VSS 网关 POST (JSON body 以 content 参与签名)"""
    ts = int(time.time() * 1000)
    nc = _nonce6()
    p = {
        'timestamp': str(ts), 'nonce': nc, 'tenantCode': VSS_TENANT,
        'appKey': VSS_APPKEY, 'deviceId': device_id, 'deviceType': 'WEB',
    }
    if auth_token:
        p['authorizationToken'] = auth_token
    if body is not None:
        p['content'] = json.dumps(body, separators=(',', ':'),
                                  ensure_ascii=False)
    headers = {
        'Content-Type': 'application/json', 'Accept': 'application/json',
        'AppName': 'ydkj', 'appname': 'ydkj', 'Version': '1.8.0',
        'version': '1.8.0', 'DeviceType': 'WEB', 'devicetype': 'WEB',
        'DeviceId': device_id, 'deviceid': device_id,
        'vss-app-key': VSS_APPKEY, 'vss-device-id': device_id,
        'vss-device-type': 'WEB', 'vss-tenant-code': VSS_TENANT,
        'vss-timestamp': str(ts), 'vss-nonce': nc,
        'vss-sign': _vss_sign('POST', p),
        'Origin': 'https://video.komect.com',
        'Referer': 'https://video.komect.com/ydkj/',
        'User-Agent': UA,
    }
    if auth_token:
        headers['AuthorizationToken'] = auth_token
        headers['authorizationtoken'] = auth_token
        headers['vss-authorization-token'] = auth_token
    data = json.dumps(body, separators=(',', ':'),
                      ensure_ascii=False).encode('utf-8')
    req = urlreq.Request(VSS_BASE + path, data=data, headers=headers,
                         method='POST')
    with _open(req, timeout) as r:
        return json.loads(r.read().decode('utf-8'))


# ============ B. h5player MD5 签名 + _paramStr_ 编码 ============
def _js_escape(s):
    return quote(str(s), safe='@*_+-./')


def _h5_encode(obj_str):
    t = len(obj_str) // 2
    rotated = obj_str[t:] + obj_str[:t]
    esc = _js_escape(rotated)
    b64 = base64.b64encode(esc.encode('latin-1', 'replace')).decode()
    rand = base64.b64encode(
        str(random.randint(10 ** 10, 2 * 10 ** 10 - 1)).encode()).decode()[:10]
    return rand + b64


def _h5_decode(text):
    if not text:
        return text
    e = unquote(base64.b64decode(text[10:]).decode('latin-1'))
    t = len(e)
    r = t // 2
    return e[t - r:] + e[:t - r]


def _h5_sign(params):
    buf = H5_SECRET
    for k in sorted(params.keys()):
        v = params[k]
        if k == 'signature' or v is None:
            continue
        if isinstance(v, bool):
            v = 'true' if v else 'false'
        buf += k + '=' + str(v)
    return hashlib.md5(buf.encode('utf-8')).hexdigest()


def h5_post(path, params, timeout=25):
    p = dict(params or {})
    p['_timestamp'] = int(time.time() * 1000)
    p['signature'] = _h5_sign(p)
    encoded = _h5_encode(json.dumps(p, separators=(',', ':'),
                                    ensure_ascii=True))
    body = '_paramStr_=' + encoded
    req = urlreq.Request(H5_BASE + path, data=body.encode('utf-8'),
                         headers={
                             'Content-Type':
                                 'application/x-www-form-urlencoded',
                             'User-Agent': UA,
                             'Origin': 'https://video.komect.com',
                             'Referer': 'https://video.komect.com/'},
                         method='POST')
    with _open(req, timeout) as r:
        raw = r.read().decode('utf-8').strip()
    try:
        return json.loads(_h5_decode(raw))
    except Exception:
        return json.loads(raw)


# ============ C. 业务 MD5 签名 (queryList 等) ============
def biz_signed_url(params, path, base=VSS_BASE):
    """生成带 sign 的 URL: /api?sign=..&time=..&nonce=..&原参数"""
    p = {k: str(v) for k, v in params.items()}
    p['nonce'] = str(random.randint(100000, 999999))
    p['time'] = str(int(time.time() * 1000))
    d = ''.join(k + p[k] for k in sorted(p.keys())) + path + BIZ_SECRET
    sign = hashlib.md5(d.encode('utf-8')).hexdigest()
    qs = 'sign=%s&time=%s&nonce=%s&%s' % (
        sign, p['time'], p['nonce'],
        '&'.join(quote(str(k), safe='') + '=' + quote(str(v), safe='')
                 for k, v in params.items()))
    return base + path + '?' + qs


# ============ 流地址 API (PC客户端同款: URL签名 + jwtoken) ============
# 实测对比: 网页版 keepOpenLiveAddress 多路(>4)并发会挂;
# PC客户端 keepLiveAddress(URL签名) + 周期保活可 6 路并发全流畅。
# 签名: sign = md5(sorted(kv拼接) + path + BIZ_SECRET) —— 与 queryList 同款。
def pc_signed_url(base_url, path, params):
    p = {k: str(v) for k, v in params.items()}
    p['nonce'] = str(random.randint(10000, 99999))
    p['time'] = str(int(time.time() * 1000))
    d = ''.join(k + p[k] for k in sorted(p.keys())) + path + BIZ_SECRET
    p['sign'] = hashlib.md5(d.encode('utf-8')).hexdigest()
    qs = '&'.join(quote(str(k), safe='') + '=' + quote(str(v), safe='')
                  for k, v in p.items())
    return base_url.rstrip('/') + path + '?' + qs


def get_live_address(base_url, mac_id, jwtoken, timeout=20):
    """获取直播流地址(CDN FLV, 1小时有效)。 PC通道: URL签名+jwtoken,
    已实测支持 6 路并发取流。"""
    url = pc_signed_url(base_url, '/dcs/device/getLiveAddress',
                        {'macId': mac_id})
    req = urlreq.Request(url, headers={
        'authorizationjwtoken': jwtoken,
        'Accept': 'application/json',
        'User-Agent': UA,
        'Referer': 'https://video.komect.com/',
    })
    with _open(req, timeout) as r:
        return json.loads(r.read().decode('utf-8'))


def keep_open_live(base_url, mac_id, jwtoken, timeout=20):
    """保活直播流地址(PC客户端同款 keepLiveAddress, 每路周期调用,
    多路并发无限制; 与网页版 keepOpenLiveAddress 不同)"""
    url = pc_signed_url(base_url, '/dcs/device/keepLiveAddress',
                        {'macId': mac_id})
    req = urlreq.Request(url, data=b'', headers={
        'authorizationjwtoken': jwtoken,
        'Content-Type': 'application/json',
        'Accept': 'application/json',
        'User-Agent': UA,
        'Referer': 'https://video.komect.com/',
    }, method='POST')
    with _open(req, timeout) as r:
        return json.loads(r.read().decode('utf-8'))


WEB_SECRET = 'r8rw4d1kjwqgqqto9dwsq3ew0ip2np1b'
WEB_BASE = 'https://video.komect.com'


def web_sign_q(data, path):
    """官方网页版签名: 排序拼接 k+v + path + secret, md5 放 query"""
    from urllib.parse import urlencode  # noqa: F401
    t = int(time.time() * 1000)
    n = random.randint(100000, 999999)
    d = dict(data)
    d['nonce'] = n
    d['time'] = t
    s = ''.join(str(k) + str(d[k]) for k in sorted(d)) + path + WEB_SECRET
    return 'sign=%s&time=%d&nonce=%d' % (hashlib.md5(s.encode('utf-8')).hexdigest(), t, n)


def web_post(path, data, token='', timeout=20):
    """官方网页版接口: 表单体 + 签名放 query(与网页 EventUtil.getSignStrMd5 一致)"""
    from urllib.parse import urlencode
    q = web_sign_q(data, path)
    body = urlencode(data).encode('utf-8')
    headers = {
        'Content-Type': 'application/x-www-form-urlencoded',
        'AppName': 'ydkj', 'DeviceId': str(uuid.uuid4()), 'Version': '1.0.0',
        'DeviceType': 'WEB', 'AuthorizationToken': token or '',
        'Origin': WEB_BASE, 'Referer': WEB_BASE + '/ydkj/',
    }
    req = urlreq.Request(WEB_BASE + path + '?' + q, data=body,
                         headers=headers, method='POST')
    with _open(req, timeout) as r:
        return json.loads(r.read().decode('utf-8'))


# ============ 主客户端 ============
class YdkjClient:
    """移动看家完整客户端: 登录/设备/直播/回放"""

    def __init__(self, state_file=None):
        self.device_id = None
        self.vss_token = None
        self.phone = None
        self.sd_token = None
        self.refresh_token = None
        self.token_expire = 0       # sdToken 过期时间(ms)
        self.vss_expire = 0         # VSS token 过期时间(ms, 来自 authByLgToken 的 expired)
        self._lock = threading.RLock()
        self.state_file = state_file
        self._devices = []          # 缓存的设备列表
        self._devices_ts = 0
        if state_file and os.path.exists(state_file):
            try:
                with open(state_file, 'r', encoding='utf-8') as f:
                    st = json.load(f)
                self.device_id = st.get('device_id')
                self.vss_token = st.get('vss_token')
                self.phone = st.get('phone')
                self.sd_token = st.get('sd_token')
                self.refresh_token = st.get('refresh_token')
                self.vss_expire = int(st.get('vss_expire') or 0)
                self.token_expire = st.get('token_expire', 0)
            except Exception:
                pass
        if not self.device_id:
            self.device_id = str(uuid.uuid4())

    # ---------- 持久化 ----------
    def _save_state(self):
        if not self.state_file:
            return
        st = {'device_id': self.device_id, 'vss_token': self.vss_token,
              'phone': self.phone, 'sd_token': self.sd_token,
              'refresh_token': self.refresh_token,
              'token_expire': self.token_expire,
              'vss_expire': self.vss_expire,
              'saved_at': int(time.time())}
        d = os.path.dirname(self.state_file)
        if d and not os.path.exists(d):
            os.makedirs(d, exist_ok=True)
        with open(self.state_file, 'w', encoding='utf-8') as f:
            json.dump(st, f, ensure_ascii=False, indent=2)

    # ---------- 登录 ----------
    def query_qrcode(self):
        resp = vss_post('/vss/biz/gateway/auth/login/queryLgToken', {
            'clientId': 'YDKJ-WEB', 'packageName': 'com.cmcc.ydkj.web',
            'deviceUuid': self.device_id}, self.device_id)
        if resp.get('code') != 0:
            raise RuntimeError('queryLgToken: %s' % resp.get('msg'))
        qr_url = resp['data']
        return qr_url, qr_url.split('token=')[1].split('&')[0]

    def poll_login(self, qr_token):
        """轮询一次: waiting / success / expired"""
        try:
            resp = vss_post('/vss/biz/gateway/auth/login/authByLgToken', {
                'token': qr_token, 'deviceUuid': self.device_id},
                self.device_id)
        except HTTPError as e:
            try:
                resp = json.loads(e.read().decode('utf-8', 'replace'))
            except Exception:
                raise RuntimeError('authByLgToken HTTP %s' % e.code)
        code = resp.get('code')
        if code == 0 and isinstance(resp.get('data'), dict):
            d = resp['data']
            if d.get('token') and d.get('phone'):
                return 'success', d
            return 'waiting', d
        msg = str(resp.get('msg', ''))
        if '二维码' in msg or '失效' in msg or '过期' in msg:
            return 'expired', resp
        return 'waiting', resp

    def third_login(self, phone, vss_token):
        """VSS token → sdToken (h5player 流媒体凭证)"""
        extra = json.dumps({
            'token': vss_token, 'phone': phone, 'deviceType': 'WEB',
            'deviceId': self.device_id, 'appName': 'ydkj',
            'version': '1.0.0'}, separators=(',', ':'), ensure_ascii=False)
        resp = h5_post('/h5player/api/open/cloud/thirdLogin', {
            'productKey': PRODUCT_KEY, 'account': phone,
            'loginType': 'BiFang', 'extra': extra})
        if str(resp.get('code')) == '200' and resp.get('data'):
            _record_login_fields(self.state_file, 'thirdLogin', resp['data'])
            return resp['data']
        raise RuntimeError('thirdLogin: %s' % json.dumps(
            resp, ensure_ascii=False)[:200])

    def refresh_sd_token(self, min_hours=48):
        """sdToken 快到期时, 用现有 VSS token 换一个新的(不需要重新扫码)。"""
        with self._lock:
            if not (self.vss_token and self.phone):
                return None
            left = ((self.token_expire / 1000.0 - time.time()) / 3600.0) if self.token_expire else -1
            if left > min_hours:
                return None
            tdata = self.third_login(self.phone, self.vss_token)
            new_sd = tdata.get('token')
            if new_sd:
                self.sd_token = new_sd
            if tdata.get('refreshToken'):
                self.refresh_token = tdata.get('refreshToken')
            exp = int(tdata.get('expireDate') or 0)
            if exp:
                self.token_expire = exp * 1000 if exp < 10 ** 11 else exp
            self._save_state()
            return {'token_expire': self.token_expire}

    def login_by_qrcode(self, qr_token):
        status, d = self.poll_login(qr_token)
        if status != 'success':
            return status, d
        _record_login_fields(self.state_file, 'authByLgToken', d)
        self.phone = d['phone']
        self.vss_token = d['token']
        self.vss_expire = int(d.get('expired') or 0)
        tdata = self.third_login(self.phone, self.vss_token)
        self.sd_token = tdata.get('token')
        self.refresh_token = tdata.get('refreshToken')
        self.token_expire = tdata.get('expireDate', 0)
        self._save_state()
        return 'success', {'phone': self.phone,
                           'token_expire': self.token_expire}

    def refresh_vss_token(self, min_hours=6):
        """VSS token 快到期时用 refreshToken 换新的(网页 /user/login/refreshToken)。
        返回 None 表示还没到时间、没有 refreshToken 或服务端返回 1008(旧token仍有效)。"""
        with self._lock:
            if not (self.phone and self.refresh_token):
                return None
            left = ((self.vss_expire / 1000.0 - time.time()) / 3600.0) if self.vss_expire else -1
            if left > min_hours:
                return None
            try:
                r = web_post('/user/login/refreshToken',
                             {'phone': self.phone, 'refreshToken': self.refresh_token},
                             self.vss_token)
            except Exception as e:
                print('[ydkj] refreshVssToken err: %s' % str(e)[:120], flush=True)
                return None
            if not isinstance(r, dict) or str(r.get('code')) != '0':
                if str(r.get('code')) != '1008':
                    print('[ydkj] refreshVssToken: %s' % json.dumps(r, ensure_ascii=False)[:160], flush=True)
                return None
            d = r.get('data') or {}
            tok = d.get('token')
            if not tok:
                return None
            self.vss_token = tok
            if d.get('refreshToken'):
                self.refresh_token = d['refreshToken']
            exp = int(d.get('expired') or 0)
            if exp:
                self.vss_expire = exp * 1000 if exp < 10 ** 11 else exp
            else:
                self.vss_expire = int((time.time() + 3 * 86400) * 1000)
            self._save_state()
            return {'vss_expire': self.vss_expire, 'token': str(tok)[:6] + '...'}

    def apply_web_tokens(self, vss_token, sd_token=None, phone=None):
        """从官方网页版导入的登录态(VSS token / sdToken)，始终重置过期时间并落盘。"""
        with self._lock:
            vss_token = (vss_token or '').strip()
            if not vss_token:
                raise RuntimeError('网页登录：没读到 token')
            self.vss_token = vss_token
            if phone:
                self.phone = str(phone).strip()
            tdata = None
            try:
                tdata = self.third_login(self.phone, self.vss_token)
            except Exception:
                tdata = None
            if tdata:
                self.sd_token = tdata.get('token') or sd_token or self.sd_token
                self.refresh_token = tdata.get('refreshToken') or self.refresh_token
                exp_sd = int(tdata.get('expireDate') or 0)
                if exp_sd:
                    self.token_expire = exp_sd * 1000 if exp_sd < 10 ** 11 else exp_sd
            elif sd_token:
                self.sd_token = sd_token
            # 重新网页导入必须刷新 3 天有效期，防止残留旧的已过期时间戳
            self.vss_expire = int((time.time() + 3 * 86400) * 1000)
            self._save_state()
            _record_login_fields(self.state_file, 'webLogin',
                                 {'token': self.vss_token, 'phone': self.phone})
            return {'phone': self.phone, 'token_expire': self.token_expire,
                    'vss_expire': self.vss_expire}

    # ---------- 设备列表 ----------
    def get_devices(self, force=False):
        """queryList(带 biz 签名) → 设备列表(含 jwtoken/baseUrl)"""
        with self._lock:
            if (not force and self._devices
                    and time.time() - self._devices_ts < 300):
                return self._devices
            if not self.vss_token:
                raise RuntimeError('未登录')
            qs = biz_signed_url(
                {'user_id': self.phone, 'page': 0, 'number': 200},
                '/camera/core/api/bind/queryList')
            req = urlreq.Request(qs, headers={
                'Accept': 'application/json, text/plain, */*',
                'appname': 'ydkj', 'AppName': 'ydkj',
                'version': '1.8.0', 'Version': '1.8.0',
                'appversion': '8.0.0', 'AppVersion': '8.0.0',
                'authorizationtoken': self.vss_token,
                'AuthorizationToken': self.vss_token,
                'devicetype': 'WEB', 'DeviceType': 'WEB',
                'deviceid': self.device_id,
                'cache-control': 'no-cache', 'pragma': 'no-cache',
                'expires': '-1',
                'User-Agent': UA,
                'Referer': 'https://video.komect.com/ydkj/'})
            with _open(req, 25) as r:
                resp = json.loads(r.read().decode('utf-8'))
            if resp.get('code') != 0:
                raise RuntimeError('queryList: %s(code=%s)' % (
                    resp.get('msg'), resp.get('code')))
            self._devices = resp.get('data') or []
            self._devices_ts = time.time()
            return self._devices

    def get_device(self, mac_id, force=False):
        for d in self.get_devices(force=force):
            if d.get('mac_id') == mac_id:
                return d
        return None

    # ---------- 直播 ----------
    def get_live_url(self, mac_id, timeout=20):
        """获取直播流地址 + 过期时间(取地址后立即保活, 唤醒设备推流)"""
        dev = self.get_device(mac_id)
        if not dev:
            raise RuntimeError('设备不存在: %s' % mac_id)
        jw = dev.get('jwtoken') or ''
        base = dev.get('baseUrl') or ''
        if not jw or not base:
            # 凭证未下发(后台瞬时状态): 强制刷新设备列表重试一次自愈
            dev = self.get_device(mac_id, force=True)
            jw = (dev.get('jwtoken') or '') if dev else ''
            base = (dev.get('baseUrl') or '') if dev else ''
        if not jw or not base:
            raise RuntimeError(
                '设备直播会话暂不可用(后台未下发凭证):'
                '该设备可能正被手机APP等其他端占用直播, '
                '或上一场直播会话释放中; '
                '请稍等几分钟再试, 或在APP内停止观看该设备')
        resp = get_live_address(base, mac_id, jw, timeout)
        d = resp.get('data') if isinstance(resp, dict) else resp
        # 立即保活: 唤醒设备推流(否则 CDN 可能 503)
        try:
            self.keep_alive(base, mac_id, jw)
        except Exception:
            pass
        return d, base, jw

    def keep_alive(self, base_url, mac_id, jwtoken):
        """流地址保活(keepLiveAddress, PC客户端同款, 30秒周期, 多路无限制)"""
        return keep_open_live(base_url, mac_id, jwtoken)

    # ---------- 回放 ----------
    def get_playback_channels(self, mac_id, start, end):
        """查询可用回放时段(unix 秒)"""
        resp = vss_post(
            '/vss/biz/gateway/camera_stream/appapi/playback/getLiveChannel',
            {'macId': mac_id, 'startTime': int(start), 'endTime': int(end)},
            self.device_id, self.vss_token)
        if resp.get('code') != 0:
            raise RuntimeError('getLiveChannel: %s' % resp.get('msg'))
        return resp.get('data') or []

    def create_playback(self, mac_id, start, end):
        """创建回放会话 → HLS 流地址 (注意: 此接口用毫秒时间戳!)"""
        resp = vss_post(
            '/vss/biz/gateway/camera_stream/appapi/playback/createPlayback',
            {'macId': mac_id, 'startTime': int(start), 'endTime': int(end)},
            self.device_id, self.vss_token)
        if resp.get('code') != 0:
            raise RuntimeError('createPlayback: %s' % resp.get('msg'))
        return resp.get('data')

    # ---------- 状态 ----------
    def logged_in(self):
        return bool(self.vss_token and self.sd_token and self.phone)


if __name__ == '__main__':
    import sys
    base = os.path.dirname(os.path.abspath(__file__))
    c = YdkjClient(state_file=os.path.join(base, '.data', 'ydkj_state.json'))
    if '--check' in sys.argv:
        print('logged_in:', c.logged_in(), '| phone:', c.phone)
        if c.logged_in():
            try:
                devs = c.get_devices(force=True)
                print('devices:', len(devs))
            except Exception as e:
                print('device err:', e)
