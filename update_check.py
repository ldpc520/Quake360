"""新版本检测：拉 GitHub 仓库 VERSION，缓存 6 小时，失败静默。

后台页面顶栏提示用；请求路径不阻塞——缓存过期时后台线程刷新，
本次请求先返回旧缓存（无缓存则先不提示）。
"""
import json
import os
import threading
import time
import urllib.request

BASE = os.path.dirname(os.path.abspath(__file__))
VERSION_URL = 'https://raw.githubusercontent.com/ldpc520/Quake360/main/VERSION'
CACHE_FILE = os.path.join(BASE, 'data', 'version-check.json')
CACHE_TTL = 6 * 3600

_lock = threading.Lock()
_refreshing = False


def parse_version(text):
    """'v1.2.10' -> (1, 2, 10)，数值比较（1.2.10 > 1.2.9）。"""
    parts = []
    for piece in str(text or '').strip().lstrip('vV').split('.'):
        digits = ''.join(c for c in piece if c.isdigit())
        parts.append(int(digits) if digits else 0)
    return tuple(parts) or (0,)


def current_version():
    try:
        with open(os.path.join(BASE, 'VERSION'), encoding='utf-8') as f:
            return f.read().strip() or 'dev'
    except OSError:
        return 'dev'


def _read_cache():
    try:
        with open(CACHE_FILE, encoding='utf-8') as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _fetch_latest():
    req = urllib.request.Request(VERSION_URL, headers={'User-Agent': 'Quake360'})
    with urllib.request.urlopen(req, timeout=3) as resp:
        return resp.read(1024).decode('utf-8', 'ignore').strip()


def _refresh():
    global _refreshing
    try:
        latest = _fetch_latest()
        if latest:
            os.makedirs(os.path.dirname(CACHE_FILE), exist_ok=True)
            tmp = CACHE_FILE + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump({'latest': latest, 'checked_at': time.time()}, f)
            os.replace(tmp, CACHE_FILE)
    except Exception:
        pass  # 失败静默，下个缓存周期再试
    finally:
        with _lock:
            _refreshing = False


def get_update_info():
    """返回 {'current','latest','has_update'}；过期时后台刷新不阻塞。"""
    global _refreshing
    cache = _read_cache()
    latest = cache.get('latest', '')
    checked_at = cache.get('checked_at', 0) or 0
    if time.time() - checked_at > CACHE_TTL:
        with _lock:
            if not _refreshing:
                _refreshing = True
                threading.Thread(target=_refresh, daemon=True,
                                 name='version-check').start()
    current = current_version()
    return {
        'current': current,
        'latest': latest,
        'has_update': bool(latest) and parse_version(latest) > parse_version(current),
    }
