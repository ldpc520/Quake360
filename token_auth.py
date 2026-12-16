"""服务器级 Token 认证。

设计目标（用户需求）：
  - Token 保存在远端文件： https://nav.sdyun.eu.org/token/ip_token.txt
  - 首次启动：服务器处于“未激活”状态，访问任何页面都会被重定向到 /activate，
    需由部署者填入当前 Token 完成一次性激活（服务器级，与设备/账号无关）。
  - 激活后：正常密码登录即可（任意设备），无需再次进行 Token 认证。
  - 每天 0:00 定时校验远端 Token 是否变化；一旦变化则自动作废，要求重新激活，
    并令所有已登录会话全局失效（需重新激活 + 重新登录）。

状态持久化在 .token_state.json（运行时文件，不进版本库 / 不进镜像）。
"""
import json
import logging
import os
import secrets
import threading
from datetime import datetime

from config_manager import atomic_write_text, get_token_url
from netguard import safe_requests_get

logger = logging.getLogger('token_auth')

BASE = os.path.dirname(os.path.abspath(__file__))
# 状态文件落在 data/ 下：Docker 部署时 ./data 已被挂载为卷，可跨容器重建保留激活状态，
# 避免每次重启都退回“首次启动需重新激活”。data/ 同时被 .gitignore / .dockerignore 排除。
STATE_PATH = os.path.join(BASE, 'data', '.token_state.json')
_LOCK = threading.Lock()

_FETCH_TIMEOUT = 10


def _now_iso():
    return datetime.now().isoformat(timespec='seconds')


def _load_state():
    try:
        with open(STATE_PATH, 'r', encoding='utf-8') as f:
            return json.load(f)
    except (FileNotFoundError, ValueError):
        return {'token': None, 'activated': False, 'epoch': 0, 'updated_at': None}


def _save_state(state):
    atomic_write_text(STATE_PATH,
                      json.dumps(state, ensure_ascii=False, indent=2))


def _fetch_remote_token():
    """获取远端 Token。返回 (ok, token_or_errmsg)。"""
    url = get_token_url()
    resp = safe_requests_get(url, timeout=_FETCH_TIMEOUT,
                             max_bytes=64 * 1024, validate=False)
    if resp is None:
        return False, '无法连接授权服务器（网络异常或重定向过多）'
    if resp.status_code >= 400:
        return False, f'授权服务器返回 HTTP {resp.status_code}'
    if resp.truncated:
        return False, '授权令牌文件超过 64KB 上限'
    token = resp.content.decode('utf-8', 'replace').strip()
    if not token:
        return False, '授权令牌为空（远端文件无内容）'
    return True, token


def is_activated():
    """当前服务器是否已经通过 Token 激活。"""
    with _LOCK:
        return bool(_load_state().get('activated'))


def current_epoch():
    """会话失效纪元号；Token 变化时会自增，使所有旧会话失效。"""
    with _LOCK:
        return int(_load_state().get('epoch', 0))


def _apply_remote(remote, *, on_change_increment_epoch):
    """依据远端 token 更新状态。

    规则：
      - 首次（无缓存）：记录远端 token，保持未激活（必须人工在 /activate 输入）。
      - 缓存存在且与远端一致：不改变激活状态（已激活的保持激活，未激活的保持未激活）。
      - Token 变化：强制作废 + 可选自增 epoch。
    """
    with _LOCK:
        state = _load_state()
        cached = state.get('token')
        if cached is None:
            # 首次运行：仅记录远端 token，不自动激活
            state['token'] = remote
            # activated 保持默认 False
        elif cached == remote:
            # Token 未变：保留当前激活状态，不做任何改动
            pass
        else:
            # Token 变化：作旧并要求重新激活
            state['activated'] = False
            state['token'] = remote
            if on_change_increment_epoch:
                state['epoch'] = int(state.get('epoch', 0)) + 1
                logger.warning('Token 已变化，已作废并要求重新激活（所有会话已全局失效）')
        state['updated_at'] = _now_iso()
        _save_state(state)
        return state['activated']


def refresh_on_startup():
    """启动时校验：有缓存且与远端一致则自动保持激活；
    首次运行（无缓存）或 Token 已变化则作废，要求重新激活。"""
    ok, remote = _fetch_remote_token()
    if not ok:
        # 网络异常：保留既有状态（若从未激活则维持锁定，由人工在 /activate 重试）
        logger.warning('启动校验 Token 失败（网络）：%s；保留当前激活状态', remote)
        return
    activated = _apply_remote(remote, on_change_increment_epoch=True)
    logger.info('启动 Token 校验完成，激活状态=%s', activated)


def activate(submitted):
    """人工激活：提交的 Token 必须与远端一致。返回 (ok, msg)。"""
    submitted = (submitted or '').strip()
    if not submitted:
        return False, '请输入授权令牌'
    ok, remote = _fetch_remote_token()
    if not ok:
        return False, remote
    if not secrets.compare_digest(submitted, remote):
        return False, '授权令牌不正确'
    with _LOCK:
        state = _load_state()
        state['activated'] = True
        state['token'] = remote
        state['updated_at'] = _now_iso()
        _save_state(state)
    return True, '激活成功'


def daily_check():
    """每天 0:00 调用：检测远端 Token 是否变化。变化则作废并要求重新激活。"""
    ok, remote = _fetch_remote_token()
    if not ok:
        logger.warning('每日 Token 校验失败（网络）：%s；本次不更新激活状态', remote)
        return
    activated = _apply_remote(remote, on_change_increment_epoch=True)
    logger.info('每日 Token 校验完成，激活状态=%s', activated)
