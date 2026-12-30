"""节点面板 / 扫描任务 / 工具箱 / 播放重定向整合模块（原 ipscan 项目）。

整合方式（v1.2.5 导航整合）：
- 顶栏一层：地址列表 / 节点面板(/panel) / 历史 / 配置 / 日志；扫描任务、工具箱、
  系统概览并入配置页 TAB，扫描日志并入日志页 TAB；旧 /ipscan/* 页面 302 跳新位置，
  内部 API 仍挂 Blueprint 前缀 /ipscan，播放重定向 /udp、/hls 保持根路径不变；
- 登录与 Token 激活共用 Quake360 主应用（本模块不再有自己的登录/令牌逻辑）；
- 数据隔离在 data/ipscan/（config.ini、节点文件、scanner.log、组播ID/），
  旧 ipscan 的 data 内容拷入该目录即可迁移；
- CSRF 走主应用校验：页面响应注入 fetch 包装 + 表单隐藏字段（见 _inject_csrf）。
"""
from flask import Blueprint, Response, request, render_template_string, jsonify, redirect, session
from markupsafe import escape as _html_escape
import shutil
import os
import secrets
import re
import json
import configparser
import socket
import time
import hashlib
import urllib.request
import asyncio
import threading
import logging
from log_handler import TrimmingFileHandler, apply_log_limit
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
import ssl
import urllib.error
# ── 工具箱(酒店频道查询 IPTV)依赖的可选库 ──
http_requests = None
HAS_REQUESTS = False
try:
    import requests as http_requests
    HAS_REQUESTS = True
except ImportError:
    pass


bp = Blueprint('ipscan', __name__, url_prefix='/ipscan')
# 播放重定向蓝图：无前缀，/udp、/hls 保持根路径（播放器地址只改端口）
play_bp = Blueprint('ipscan_play', __name__)

# ═══════════════════════════════════════════════════════
#  基础配置 — 所有路径自动基于运行目录
# ═══════════════════════════════════════════════════════
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
# 数据隔离目录：与 Quake360 的 data/config.ini、iptv.db 互不干扰
DATA_DIR = os.path.join(BASE_DIR, 'data', 'ipscan')
CONFIG_FILE = os.path.join(DATA_DIR, 'config.ini')
os.makedirs(DATA_DIR, exist_ok=True)

# 扫描器集成配置
ENABLE_SCANNER = os.environ.get('ENABLE_SCANNER', '1') == '1'
SCAN_INTERVAL = int(os.environ.get('SCAN_INTERVAL', 15 * 60))  # 秒，可通过配置页「通用设置」修改

# 日志配置
SCANNER_LOG_FILE = os.path.join(DATA_DIR, 'scanner.log')
# 日志大小上限走主配置 general.log_max_mb（默认 10MB，与运行日志共用同一设置）：
# 达到上限自动删除旧日志、保留最新一半，见 log_handler.TrimmingFileHandler
def _scanner_log_max_bytes():
    try:
        from config_manager import get_log_max_mb
        return get_log_max_mb() * 1024 * 1024
    except Exception:
        return 10 * 1024 * 1024

# 组播 ID 目录
M3U_DIR = os.path.join(DATA_DIR, '组播ID')
# 仓库自带组播ID种子目录（首次启动拷入 M3U_DIR）
SEED_M3U_DIR = os.path.join(BASE_DIR, '组播ID')


def _read_cfg():
    cfg = configparser.ConfigParser(interpolation=None)
    cfg.read(CONFIG_FILE, encoding='utf-8')
    return cfg


# 配置写锁：与 scanner.py 共用其 WRITE_LOCK（懒导入），避免并发写坏 config.ini
_local_config_lock = threading.Lock()

# 统一日志器：与 scanner.py 共用 'scanner' logger，落盘 data/ipscan/scanner.log
# 大小上限 general.log_max_mb（默认 10MB），超限自动删旧保留最新一半
logger = logging.getLogger("scanner")
apply_log_limit(
    logger, SCANNER_LOG_FILE, _scanner_log_max_bytes(),
    logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))
logger.setLevel(logging.INFO)


def apply_scanner_log_limit(max_bytes=None):
    """配置保存后立即应用扫描日志上限（无需重启，已超限马上清理）。"""
    if max_bytes is None:
        max_bytes = _scanner_log_max_bytes()
    apply_log_limit(
        logging.getLogger("scanner"), SCANNER_LOG_FILE, max_bytes,
        logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))


# ── 解析 config.ini ──
def parse_config(path):
    cfg = configparser.ConfigParser(interpolation=None)
    cfg.read(path, encoding='utf-8')
    sections = []
    for sec in cfg.sections():
        info = dict(cfg.items(sec))
        info['_section'] = sec
        sections.append(info)
    return sections

# ── 读写扫描任务（config.ini 中的 [TaskN] 段）──
def load_tasks():
    """返回有序列表 [(index_int, {fields}), ...]，按 Task 编号排序。
    fields 的键为小写（configparser 默认），值为原文。"""
    cfg = _read_cfg()
    tasks = []
    for sec in cfg.sections():
        if not sec.startswith('Task'):
            continue
        try:
            idx = int(sec[4:])
        except ValueError:
            continue
        fields = dict(cfg.items(sec))
        tasks.append((idx, fields))
    tasks.sort(key=lambda x: x[0])
    return tasks


def save_tasks_to_config(task_list):
    """用 task_list=[(index, fields), ...] 重建 config.ini 的 Task 段。
    保留 [Settings] 及其它未知段落，顺序为 Task→其它→Settings。
    与 scanner.py 共用同一把写锁，避免并发写坏配置文件。"""
    # 与 scanner.py 共用 WRITE_LOCK（懒导入），失败则降级为本地锁
    try:
        import scanner
        lock = scanner.WRITE_LOCK
    except Exception:
        lock = _local_config_lock
    with lock:
        cfg = configparser.ConfigParser(interpolation=None)
        cfg.read(CONFIG_FILE, encoding='utf-8')
        settings_items = dict(cfg.items('Settings')) if cfg.has_section('Settings') else {}
        other_sections = {}
        for sec in cfg.sections():
            if sec.startswith('Task') or sec == 'Settings':
                continue
            other_sections[sec] = dict(cfg.items(sec))
        for sec in list(cfg.sections()):
            cfg.remove_section(sec)
        # 写入 Task 段（保持传入顺序）
        for index, fields in task_list:
            sec = f'Task{index}'
            cfg.add_section(sec)
            for k, v in fields.items():
                if k and v is not None:
                    cfg.set(sec, k, str(v))
        # 其它段落
        for sec, items in other_sections.items():
            cfg.add_section(sec)
            for k, v in items.items():
                cfg.set(sec, k, v)
        # Settings 放最后
        if settings_items:
            cfg.add_section('Settings')
            for k, v in settings_items.items():
                cfg.set('Settings', k, v)
        # 无 [Settings] 时不补建（登录已共用 Quake360，本模块不再存密码）
        with open(CONFIG_FILE, 'w', encoding='utf-8') as f:
            cfg.write(f)


def validate_task(name, ttype, fields):
    """校验单个任务表单，返回错误字符串或 None"""
    if not name:
        return '任务名称不能为空'
    if ttype not in ('udp', 'hls'):
        return '任务类型无效'
    try:
        int(fields['port'])
    except (ValueError, KeyError):
        return '端口必须为整数'
    try:
        sc = int(fields['start_c']); ec = int(fields['end_c'])
        if ec < sc:
            return '结束 C 段不能小于起始 C 段'
    except (ValueError, KeyError):
        return 'C 段必须为整数'
    if ttype == 'udp':
        if not fields.get('ip'):
            return 'UDP 服务器 IP 不能为空'
        if not fields.get('multicast'):
            return '组播地址不能为空'
    else:
        if not fields.get('base_ip'):
            return 'HLS 服务器 IP 不能为空'
        if not fields.get('path'):
            return 'HLS 路径不能为空'
    return None


def import_task_from_play_url(play_url, name=''):
    """把 Quake360 地址列表的完整播放地址导入为扫描任务。

    http://ip:port/udp/239.x.x.x:port -> UDP 任务（ip/port/multicast）
    其它 http://ip:port/路径 -> HLS 任务（base_ip/port/path）
    C 段范围默认 ±5（与任务表单默认偏移一致）。已存在相同任务则不重复导入。
    返回 (ok, msg)。
    """
    from urllib.parse import urlparse, unquote
    u = urlparse((play_url or '').strip())
    host = u.hostname or ''
    if u.scheme not in ('http', 'https') or not host:
        return False, '播放地址格式无法识别'
    port = u.port or (443 if u.scheme == 'https' else 80)
    m = re.match(r'^/(?:udp|rtp)/(.+)$', u.path or '')
    if m:
        fields = {'name': re.sub(r'\s+', '', name) or host, 'type': 'udp', 'port': str(port),
                  'ip': host, 'multicast': unquote(m.group(1)), 'enabled': 'yes'}
        key = ('udp', host, str(port), fields['multicast'])
    else:
        path = u.path or '/'
        if u.query:
            path += '?' + u.query
        fields = {'name': re.sub(r'\s+', '', name) or host, 'type': 'hls', 'port': str(port),
                  'base_ip': host, 'path': path, 'enabled': 'yes'}
        key = ('hls', host, str(port), path)
    octets = host.split('.')
    if len(octets) == 4 and all(o.isdigit() for o in octets):
        c = int(octets[2])
        fields['start_c'] = str(max(0, c - 5))
        fields['end_c'] = str(min(255, c + 5))
    else:
        fields['start_c'] = fields['end_c'] = '0'
    err = validate_task(fields['name'], fields['type'], fields)
    if err:
        return False, err
    tasks = load_tasks()
    for idx, f in tasks:
        existing = (f.get('type', ''), f.get('ip') or f.get('base_ip', ''),
                    f.get('port', ''), f.get('multicast') or f.get('path', ''))
        if existing == key:
            return False, f'已在扫描任务中（Task{idx} {f.get("name", "")}），无需重复导入'
    nidx = max([i for i, _ in tasks], default=0) + 1
    tasks.append((nidx, fields))
    save_tasks_to_config(tasks)
    return True, f'已导入扫描任务 Task{nidx}（{fields["name"]}）'

# ── 分组归并：按省份+运营商统一分组（v1.2.7）──
# 组播ID 本就是按省份+运营商一套（如广东各市电信共用广东电信.txt），
# 分组按城市分会导致播放器整套地址随城市分组失效而要重搞；统一后
# 播放地址 /udp/广东电信/239... 稳定不变，自动切换在全省池挑最快。
# 扫描任务本身不改名（仍是城市名），只是节点面板分组归并；
# 解析不出省份+运营商的保持原分组名，不合并、不丢节点。
_PROVINCES = (
    '内蒙古', '黑龙江', '新疆', '西藏', '宁夏', '广西',
    '北京', '天津', '上海', '重庆', '河北', '山西', '辽宁', '吉林',
    '江苏', '浙江', '安徽', '福建', '江西', '山东', '河南', '湖北',
    '湖南', '广东', '海南', '四川', '贵州', '云南', '陕西', '甘肃',
    '青海', '台湾', '香港', '澳门',
)
# 运营商识别（含「中国」前缀写法），长词在前
_OPERATORS = (
    ('中国电信', '电信'), ('电信', '电信'),
    ('中国联通', '联通'), ('联通', '联通'),
    ('中国移动', '移动'), ('移动', '移动'),
    ('中国广电', '广电'), ('广电', '广电'),
    ('中国铁通', '铁通'), ('铁通', '铁通'),
)


def group_key(name):
    """任务/分组名 -> 统一分组名（省份+运营商）。

    广东省梅州市中国电信 / 广东梅州电信 / 广东省中国电信 -> 广东电信；
    四川省成都市中国电信 -> 四川电信；内蒙古呼和浩特中国联通 -> 内蒙古联通。
    解析不了（无省份开头或运营商不在结尾）的保持原名（去空格）。
    """
    raw = re.sub(r'\s+', '', str(name or ''))
    if not raw:
        return raw
    province = next((p for p in _PROVINCES if raw.startswith(p)), None)
    if not province:
        return raw
    rest = raw[len(province):]
    # 去省/市/自治区等后缀（广西壮族自治区、宁夏回族自治区、新疆维吾尔自治区…）
    rest = re.sub(r'^(?:壮族|回族|维吾尔)?自治区', '', rest)
    rest = re.sub(r'^[省市]', '', rest)
    if not rest:
        return raw
    # 运营商须在结尾（允许尾随数字/字母，如 广东电信1），防误合并
    for token, short in _OPERATORS:
        m = re.search(re.escape(token) + r'[0-9A-Za-z]*$', rest)
        if m:
            return province + short
    return raw


# ── 酒店频道表指纹分组（v1.2.8）──
# 酒店频道表完全相同的同指纹归一组（酒店组-<指纹短码>），自动切换只在
# 同指纹组内切、节目不错位；不同指纹绝不合并；无指纹（非酒店/未采集到
# 频道表）保持原分组（省份+运营商或原名）。节点 ip:port 在酒店库中查指纹。
_fp_cache = {'stamp': None, 'map': {}}


def _hotel_fp_map():
    try:
        import db as _db
        stamp = None
        if os.path.exists(_db.DB_PATH):
            st = os.stat(_db.DB_PATH)
            stamp = (st.st_mtime_ns, st.st_size)
        if _fp_cache['stamp'] != stamp:
            _fp_cache['map'] = _db.get_hotel_fingerprint_map() if stamp else {}
            _fp_cache['stamp'] = stamp
        return _fp_cache['map']
    except Exception:
        return {}


def _is_hotel_group(group):
    return str(group or '').startswith('酒店组-')


# ── 收集所有节点 ──
def collect_nodes():
    udp_nodes = []
    hls_nodes = []
    for info in parse_config(CONFIG_FILE):
        t = info.get('type', '').lower()
        name = info.get('name', info['_section'])
        tid = re.sub(r'^Task', '', info['_section'])
        if t == 'udp':
            f = os.path.join(DATA_DIR, f'udp_ip_{tid}.txt')
            if os.path.exists(f):
                c = open(f, encoding='utf-8').read().strip()
                if c:
                    parts = c.split(':', 1)
                    udp_nodes.append({
                        'name': name, 'group': group_key(name),
                        'ip_port': c, 'type': 'udp', 'task_id': tid,
                        'ip': parts[0], 'port': parts[1] if len(parts) > 1 else '',
                        'multicast': info.get('multicast', ''),
                    })
        elif t == 'hls':
            f = os.path.join(DATA_DIR, f'hls_ip_{tid}.txt')
            if os.path.exists(f):
                c = open(f, encoding='utf-8').read().strip()
                if c:
                    parts = c.split(':', 1)
                    node = {
                        'name': name, 'group': group_key(name),
                        'ip_port': c, 'type': 'hls', 'task_id': tid,
                        'ip': parts[0], 'port': parts[1] if len(parts) > 1 else '',
                        'path': info.get('path', '').lstrip('/'),
                    }
                    fpinfo = _hotel_fp_map().get(c)
                    if fpinfo:
                        node.update({
                            'group': fpinfo['group'],
                            'hotel_group': True,
                            'fingerprint': fpinfo['fingerprint'],
                            'channel_count': fpinfo.get('channel_count'),
                            'hotel_label': (fpinfo.get('geo')
                                            or fpinfo.get('source_name')
                                            or fpinfo.get('region') or ''),
                        })
                    hls_nodes.append(node)
    return udp_nodes, hls_nodes

def get_groups(nodes):
    """将节点按统一分组（省份+运营商）分组，返回分组列表（保持出现顺序）"""
    groups = []
    seen = set()
    for n in nodes:
        g = n.get('group') or group_key(n['name'])
        if g not in seen:
            seen.add(g)
            groups.append(g)
    return groups

# ── TCP 测速：连接指定 IP:Port 并返回延迟(ms) ──
def tcp_ping(ip, port, timeout=3):
    """TCP 端口连通性测试，返回延迟(ms)，超时/失败返回 -1"""
    port = int(port) if port else 80
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        start = time.time()
        sock.connect((ip, port))
        elapsed = (time.time() - start) * 1000
        sock.close()
        return round(elapsed, 1)
    except Exception:
        return -1

# ── 选中节点持久化 ──
# 已选按统一分组（省份+运营商）存文件，如 udp_广东电信.txt；
# 旧城市分组已选（udp_广东省梅州市中国电信.txt）首次读取时自动迁移，
# 旧播放地址 /udp/广东省梅州市中国电信/... 映射到统一分组已选，继续可播。
def _safe_filename(name):
    """将分组名转为安全的文件名"""
    return re.sub(r'[\\/:*?"<>|]', '_', name)


_IP_PORT_RE = re.compile(r'^\d{1,3}(\.\d{1,3}){3}:\d{1,5}$')


def _entry_key(t, group, ip_port):
    """已选记录的归属分组：HLS 已选 ip 有酒店指纹时归指纹组（旧单家
    已选据此迁移、指纹变化后自动跟到新组）；否则省份+运营商统一分组。"""
    if t == 'hls':
        fpinfo = _hotel_fp_map().get(ip_port)
        if fpinfo:
            return fpinfo['group']
        if _is_hotel_group(group):
            return group
    return group_key(group)


def _resolve_group(t, group):
    """外部传入的分组名 -> 当前分组名。

    UDP：旧城市名 -> 省份+运营商统一分组。
    HLS：指纹组名原样；旧单家/任务名 -> 该节点当前指纹组（节点不在
    池里时按任务 base_ip 查指纹）；解析不了保持省份+运营商/原名。
    """
    clean = re.sub(r'\s+', '', str(group or ''))
    if t != 'hls':
        return group_key(clean)
    if _is_hotel_group(clean):
        return clean
    try:
        _, hls_nodes = collect_nodes()
    except Exception:
        hls_nodes = []
    for n in hls_nodes:
        if re.sub(r'\s+', '', n['name']) == clean \
                or group_key(n['name']) == group_key(clean):
            return n.get('group') or group_key(n['name'])
    # 节点结果文件已不在时，按扫描任务 base_ip:port 查酒店指纹
    try:
        for info in parse_config(CONFIG_FILE):
            if info.get('type', '').lower() != 'hls':
                continue
            name = info.get('name', '')
            if re.sub(r'\s+', '', name) == clean \
                    or group_key(name) == group_key(clean):
                ip_port = f"{info.get('base_ip', '')}:{info.get('port', '')}"
                fpinfo = _hotel_fp_map().get(ip_port)
                if fpinfo:
                    return fpinfo['group']
                break
    except Exception:
        pass
    return group_key(clean)


def _legacy_groups_of(entry):
    info = entry.get('info') or {}
    legacy = list(info.get('legacy_groups') or [])
    if info.get('migrated_from'):
        legacy.append(info['migrated_from'])
    return [re.sub(r'\s+', '', str(g)) for g in legacy if g]


def _selected_entries(t):
    """扫描某类型全部已选记录文件，返回条目列表。

    每条: {group(原始分组名), key(统一分组名), ip_port, info,
           txt_path, info_path, mtime}
    只认内容为合法 ip:port 的 .txt；info 缺失/损坏时 info={}。
    """
    entries = []
    if not os.path.isdir(DATA_DIR):
        return entries
    prefix = f'{t}_'
    for fn in sorted(os.listdir(DATA_DIR)):
        if not (fn.startswith(prefix) and fn.endswith('.txt') and '_info' not in fn):
            continue
        stem = fn[len(prefix):-4]
        if re.match(r'^ip_\d+$', stem):
            continue  # 节点结果文件 udp_ip_<task>.txt，不是已选记录
        txt_path = os.path.join(DATA_DIR, fn)
        try:
            ip_port = open(txt_path, encoding='utf-8').read().strip()
        except OSError:
            continue
        if not _IP_PORT_RE.match(ip_port or ''):
            continue
        info_path = os.path.join(DATA_DIR, f'{prefix}{stem}_info.json')
        info = {}
        if os.path.exists(info_path):
            try:
                info = json.load(open(info_path, encoding='utf-8')) or {}
            except Exception:
                info = {}
        group = re.sub(r'\s+', '', str(info.get('group') or stem))
        try:
            mtime = os.path.getmtime(txt_path)
        except OSError:
            mtime = 0
        entries.append({'group': group, 'key': _entry_key(t, group, ip_port),
                        'ip_port': ip_port, 'info': info,
                        'txt_path': txt_path,
                        'info_path': info_path if os.path.exists(info_path) else None,
                        'mtime': mtime})
    return entries


_migrate_lock = threading.Lock()


def migrate_selected(t=None):
    """旧分组已选自动迁移到当前分组，幂等。

    UDP：旧城市分组 -> 省份+运营商统一分组；HLS：旧单家分组 ->
    酒店频道表指纹组（按已选 ip 的指纹判定，指纹变化自动跟到新组）。
    多个旧已选冲突时：已有当前分组已选优先保留；否则优先仍在
    当前节点池的，其次健康分高，再其次最近选的。迁移后删除旧文件、
    旧组名记入 legacy_groups 供旧播放地址映射，并记日志。
    """
    types = (t,) if t in ('udp', 'hls') else ('udp', 'hls')
    migrated = []
    with _migrate_lock:
        for tt in types:
            buckets = {}
            for e in _selected_entries(tt):
                buckets.setdefault(e['key'], []).append(e)
            legacy_buckets = {k: v for k, v in buckets.items()
                              if any(e['group'] != k for e in v)}
            if not legacy_buckets:
                continue
            udp_nodes, hls_nodes = collect_nodes()
            pool = {n['ip_port'] for n in (udp_nodes if tt == 'udp' else hls_nodes)}
            health = _db_health_map()
            for key, entries in legacy_buckets.items():
                unified = [e for e in entries if e['group'] == key]
                if unified:
                    winner = unified[0]
                else:
                    def _rank(e):
                        when = str((e['info'] or {}).get('time') or '')
                        return (e['ip_port'] in pool,
                                health.get(e['ip_port'], 50),
                                when, e['mtime'])
                    winner = max(entries, key=_rank)
                    info = dict(winner['info'] or {})
                    node_id = info.get('id', '')
                    if not node_id:
                        nodes = udp_nodes if tt == 'udp' else hls_nodes
                        node = next((n for n in nodes
                                     if n['ip_port'] == winner['ip_port']), None)
                        if node:
                            node_id = (node.get('multicast') or '') if tt == 'udp' \
                                else (node.get('path') or '')
                    os.makedirs(DATA_DIR, exist_ok=True)
                    gsafe = _safe_filename(key)
                    with open(os.path.join(DATA_DIR, f'{tt}_{gsafe}.txt'),
                              'w', encoding='utf-8') as f:
                        f.write(winner['ip_port'])
                    legacy = _legacy_groups_of(winner)
                    for e in entries:
                        if e['group'] != key and e['group'] not in legacy:
                            legacy.append(e['group'])
                        for g in _legacy_groups_of(e):
                            if g != key and g not in legacy:
                                legacy.append(g)
                    info.update({'ip_port': winner['ip_port'], 'id': node_id,
                                 'group': key,
                                 'migrated_from': winner['group'],
                                 'legacy_groups': legacy})
                    info.setdefault('time', datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
                    with open(os.path.join(DATA_DIR, f'{tt}_{gsafe}_info.json'),
                              'w', encoding='utf-8') as f:
                        json.dump(info, f, ensure_ascii=False)
                removed = []
                if unified:
                    legacy = _legacy_groups_of(winner)
                    for e in entries:
                        if e['group'] != key and e['group'] not in legacy:
                            legacy.append(e['group'])
                        for g in _legacy_groups_of(e):
                            if g != key and g not in legacy:
                                legacy.append(g)
                    if legacy:
                        info = dict(winner['info'] or {})
                        info.update({'group': key, 'legacy_groups': legacy})
                        gsafe = _safe_filename(key)
                        with open(os.path.join(DATA_DIR, f'{tt}_{gsafe}_info.json'),
                                  'w', encoding='utf-8') as f:
                            json.dump(info, f, ensure_ascii=False)
                for e in entries:
                    if e['group'] == key:
                        continue
                    removed.append(e['group'])
                    for path in (e['txt_path'], e['info_path']):
                        if path:
                            try:
                                os.remove(path)
                            except OSError:
                                pass
                migrated.append({'type': tt, 'group': key,
                                 'from': removed, 'ip_port': winner['ip_port']})
                logger.info('[group-migrate] %s 旧分组已选 %s 迁移到分组「%s」'
                            '（已选 %s）', tt, removed, key, winner['ip_port'])
    return migrated


def _find_selected_entry(t, group):
    """按当前组名/旧组名（城市名、单家酒店名、旧指纹组）找已选条目。"""
    clean = re.sub(r'\s+', '', str(group or ''))
    key = _resolve_group(t, clean)
    entries = _selected_entries(t)
    hit = next((e for e in entries if e['group'] == key), None) \
        or next((e for e in entries if e['key'] == key), None) \
        or next((e for e in entries if e['group'] == clean), None) \
        or next((e for e in entries
                 if clean in _legacy_groups_of(e)
                 or group_key(clean) in [group_key(g)
                                         for g in _legacy_groups_of(e)]), None)
    return key, hit


def get_selected_group(t, group):
    """读取某分组选中的节点 ip:port。

    group 可传当前组名（广东电信/酒店组-xxxx）或旧组名（城市名、
    单家酒店任务名、旧指纹组），都映射到当前分组已选；空格不敏感。
    只有旧文件时先迁移（冲突选最优），保证新旧地址播同一节点。
    """
    key, hit = _find_selected_entry(t, group)
    if not hit:
        return None
    if hit['group'] != hit['key']:
        migrate_selected(t)
        _, hit = _find_selected_entry(t, group)
    return hit['ip_port'] if hit else None


def get_selected_group_info(t, group):
    """读取某分组选中的节点详细信息（当前组名/旧组名均可）。"""
    key, hit = _find_selected_entry(t, group)
    if not hit:
        return None
    info = dict(hit['info'] or {})
    info.setdefault('ip_port', hit['ip_port'])
    info['group'] = hit['key']
    return info


def get_all_selected(t):
    """获取某类型下所有已选分组: {统一分组: ip_port}（自动迁移旧已选）"""
    migrate_selected(t)
    result = {}
    for e in _selected_entries(t):
        result.setdefault(e['key'], e['ip_port'])
    return result


def get_all_selected_info(t):
    """获取某类型下所有已选分组的详细信息: {统一分组: info}"""
    migrate_selected(t)
    result = {}
    for e in _selected_entries(t):
        if e['key'] in result:
            continue
        info = dict(e['info'] or {})
        info.setdefault('ip_port', e['ip_port'])
        info['group'] = e['key']
        result[e['key']] = info
    return result


# ═══════════════════════════════════════════════════════
#  节点自动切换（已选节点挂了/卡顿自动切同组最快备用）
# ═══════════════════════════════════════════════════════
SWITCH_LOG_FILE = os.path.join(DATA_DIR, 'switch_log.jsonl')
_failover_lock = threading.Lock()


def _node_play_url(t, node):
    if t == 'udp':
        return f"http://{node['ip_port']}/udp/{node.get('multicast', '')}"
    return f"http://{node['ip_port']}/{(node.get('path') or '').lstrip('/')}"


def _write_selected(t, group, ip_port, node_id):
    # 已选一律存当前分组：HLS 酒店节点存指纹组，其它存省份+运营商统一分组
    if t == 'hls':
        fpinfo = _hotel_fp_map().get(ip_port)
        group = fpinfo['group'] if fpinfo else (
            group if _is_hotel_group(group) else group_key(group))
    else:
        group = group_key(group)
    gsafe = _safe_filename(group)
    with open(os.path.join(DATA_DIR, f'{t}_{gsafe}.txt'), 'w', encoding='utf-8') as f:
        f.write(ip_port)
    with open(os.path.join(DATA_DIR, f'{t}_{gsafe}_info.json'), 'w', encoding='utf-8') as f:
        json.dump({'ip_port': ip_port, 'id': node_id, 'group': group,
                   'time': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                   'auto_failover': True}, f, ensure_ascii=False)


def _record_switch(entry):
    try:
        with open(SWITCH_LOG_FILE, 'a', encoding='utf-8') as f:
            f.write(json.dumps(entry, ensure_ascii=False) + '\n')
    except OSError:
        pass


def recent_switches(limit=5):
    """最近自动切换记录（新到旧），面板展示用。"""
    try:
        lines = open(SWITCH_LOG_FILE, encoding='utf-8').read().splitlines()
    except OSError:
        return []
    out = []
    for line in reversed(lines[-50:]):
        try:
            out.append(json.loads(line))
        except ValueError:
            continue
        if len(out) >= limit:
            break
    return out


def _db_health_map():
    """ip:port -> 健康分（地址列表历史），自动切换选备用时综合参考。"""
    try:
        from db import get_all_ips, health_score
        m = {}
        for r in get_all_ips():
            key = f"{r['ip']}:{r['port']}"
            m[key] = max(m.get(key, 0), health_score(r))
        return m
    except Exception:
        return {}


def _default_measure_fn():
    """持续拉流判定（窗口封顶 10 秒、并发 5），自动切换/面板卡顿复核共用。"""
    from config_manager import load_config, get_general_int
    from validator import run_measure
    cp = load_config()
    timeout = get_general_int(cp, 'validate_timeout', 8, 1, 120)
    window = min(get_general_int(cp, 'measure_seconds', 30, 1, 600), 10)
    slow = get_general_int(cp, 'slow_kbps', 800, 100, 20000)
    stall = get_general_int(cp, 'stall_seconds', 3, 1, 30)
    def measure_fn(urls):
        return run_measure(urls, timeout=timeout, window=window,
                           slow_kbps=slow, concurrency=5,
                           stall_seconds=stall)
    return measure_fn


def _measure_confirmed(measure_fn, urls):
    """拉流判定 + 判坏复测确认：slow/broken 的再测一次，复测恢复
    valid 的按 valid 算，防单次抖动误杀/误切换；复测异常不确认
    判坏（按 valid 保留节点）。"""
    results = list(measure_fn(urls))
    bad_idx = [i for i, r in enumerate(results)
               if r.get('status') in ('slow', 'broken')]
    if not bad_idx:
        return results
    try:
        retry = measure_fn([urls[i] for i in bad_idx])
    except Exception as e:
        logger.warning('[failover] 判坏复测异常，本轮不确认判坏: %s', e)
        for i in bad_idx:
            results[i] = {**results[i], 'status': 'valid'}
        return results
    for i, r in zip(bad_idx, retry):
        results[i] = r
    return results


def _remove_bad_measured(pairs, latency_map=None):
    """把复测确认 slow/broken 的节点移除并禁用对应扫描任务
    （remove_timeout_nodes 开关关时不动）。pairs=[(node, result)]。"""
    bad = [(n, r) for n, r in pairs if r.get('status') in ('slow', 'broken')]
    if not bad or not _remove_timeout_enabled():
        return {}
    reasons = {n['ip_port']: r['status'] for n, r in bad}
    return remove_nodes(set(reasons), latency_map or {}, reasons=reasons)


def check_selected_nodes(measure_fn=None):
    """检测各分组已选节点，挂了/卡顿切到同组最快可用备用，并把
    复测确认卡顿/断流的节点直接移除、禁用对应扫描任务（与超时
    移除一致，remove_timeout_nodes 开关控制；无可用备用时移除后
    清除已选，不再保留卡顿节点）。

    measure_fn(urls) -> [{'status','speed_ms',...}]，默认用 validator
    持续拉流判定，判坏再复测一次确认；测试可注入假测速。
    返回切换记录列表。轻量：并发 5；扫描/流水线忙时跳过本轮。
    """
    if not _failover_lock.acquire(blocking=False):
        return []
    try:
        if _scanning_now:
            logger.info('[failover] 扫描进行中，跳过本轮自动切换检测')
            return []
        try:
            import tasks as _tasks
            if _tasks._task_lock.locked():
                logger.info('[failover] 采集/验证任务进行中，跳过本轮自动切换检测')
                return []
        except Exception:
            pass
        if measure_fn is None:
            measure_fn = _default_measure_fn()
        # 无已选分组先自动选：用持续拉流判定选 valid 中健康分高/延迟低的
        udp_nodes, hls_nodes = collect_nodes()
        health = _db_health_map()
        for t, nodes in (('udp', udp_nodes), ('hls', hls_nodes)):
            selected0 = get_all_selected(t)
            for group in get_groups(nodes):
                if selected0.get(group):
                    continue
                members = [n for n in nodes
                           if (n.get('group') or group_key(n['name'])) == group]
                if not members:
                    continue
                try:
                    results = _measure_confirmed(
                        measure_fn, [_node_play_url(t, n) for n in members])
                except Exception as e:
                    logger.warning('[auto-select] %s %s 检测异常: %s', t, group, e)
                    continue
                _remove_bad_measured(list(zip(members, results)))
                candidates = [(n, r) for n, r in zip(members, results)
                              if r.get('status') == 'valid']
                if not candidates:
                    continue
                candidates.sort(key=lambda nr: (
                    -health.get(nr[0]['ip_port'], 50),
                    nr[1].get('speed_ms') or 999999))
                best, best_res = candidates[0]
                node_id = best.get('multicast') if t == 'udp' else best.get('path', '')
                _write_selected(t, group, best['ip_port'], node_id)
                logger.info('[auto-select] %s分组「%s」无已选，自动选择 %s',
                            t, group, best['ip_port'])
        switches = []
        for t, nodes in (('udp', udp_nodes), ('hls', hls_nodes)):
            selected = get_all_selected(t)
            infos = get_all_selected_info(t)
            for group, ip_port in selected.items():
                group_nodes = [n for n in nodes
                               if (n.get('group') or group_key(n['name'])) == group]
                cur = next((n for n in group_nodes if n['ip_port'] == ip_port), None)
                if cur is None:
                    info = infos.get(group) or {}
                    node_id = info.get('id', '')
                    cur = {'name': group, 'ip_port': ip_port,
                           'multicast': node_id if t == 'udp' else '',
                           'path': node_id if t == 'hls' else ''}
                try:
                    res = _measure_confirmed(
                        measure_fn, [_node_play_url(t, cur)])[0]
                except Exception as e:
                    logger.warning('[failover] %s %s 检测异常: %s', t, group, e)
                    continue
                if res.get('status') == 'valid':
                    continue
                backups = [n for n in group_nodes if n['ip_port'] != ip_port]
                results = []
                if backups:
                    try:
                        results = _measure_confirmed(
                            measure_fn,
                            [_node_play_url(t, n) for n in backups])
                    except Exception as e:
                        logger.warning('[failover] %s %s 备用检测异常: %s', t, group, e)
                        continue
                    # 备用里复测确认卡顿/断流的同样直接移除+禁用任务
                    _remove_bad_measured(list(zip(backups, results)))
                candidates = [(n, r) for n, r in zip(backups, results)
                              if r.get('status') == 'valid']
                if not candidates:
                    if _remove_timeout_enabled():
                        # 卡顿/断流直接移除（含扫描任务），无可用备用清除已选
                        _remove_bad_measured([(cur, res)])
                        logger.warning('[failover] %s分组「%s」已选节点 %s %s，'
                                       '已移除并禁用扫描任务，无可用备用',
                                       t, group, ip_port, res.get('status'))
                    else:
                        logger.warning('[failover] %s分组「%s」已选节点 %s %s，无可用备用，保持原选中',
                                       t, group, ip_port, res.get('status'))
                    continue
                # 综合健康分（历史）+ 本次延迟选最优
                candidates.sort(key=lambda nr: (
                    -health.get(nr[0]['ip_port'], 50),
                    nr[1].get('speed_ms') or 999999))
                best, best_res = candidates[0]
                node_id = best.get('multicast') if t == 'udp' else best.get('path', '')
                _write_selected(t, group, best['ip_port'], node_id)
                entry = {
                    'time': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                    'type': t, 'group': group,
                    'from': ip_port, 'to': best['ip_port'],
                    'reason': res.get('status'),
                    'speed_ms': best_res.get('speed_ms'),
                }
                _record_switch(entry)
                switches.append(entry)
                logger.warning('[failover] %s分组「%s」已选节点 %s %s，自动切换到 %s（%sms）',
                               t, group, ip_port, res.get('status'),
                               best['ip_port'], best_res.get('speed_ms'))
                # 原已选复测确认卡顿/断流：切换后直接移除并禁用扫描任务
                _remove_bad_measured([(cur, res)])
        return switches
    finally:
        _failover_lock.release()



# ═══════════════════════════════════════════════════════
#  测速超时节点移除（复测确认后删节点 + 禁用对应扫描任务）
# ═══════════════════════════════════════════════════════
def _remove_timeout_enabled():
    try:
        from config_manager import load_config, get_general_bool
        return get_general_bool(load_config(), 'remove_timeout_nodes', True)
    except Exception:
        return True


def _clear_selected(t, group):
    """删除某分组已选记录：当前分组与旧组名文件一并清，防迁移复活。"""
    clean = re.sub(r'\s+', '', str(group or ''))
    key = _resolve_group(t, clean)
    if not os.path.isdir(DATA_DIR):
        return
    doomed_stems = set()
    for e in _selected_entries(t):
        if e['key'] == key or e['group'] in (key, clean) \
                or clean in _legacy_groups_of(e):
            doomed_stems.add(_safe_filename(e['group']))
    doomed_stems.add(_safe_filename(key))
    doomed_stems.add(_safe_filename(clean))
    for fn in os.listdir(DATA_DIR):
        if not fn.startswith(f'{t}_'):
            continue
        base = fn[len(t) + 1:]
        stem = base[:-10] if base.endswith('_info.json') else base[:-4] if base.endswith('.txt') else None
        if stem is None:
            continue
        stem_clean = re.sub(r'\s+', '', stem)
        if stem in doomed_stems or stem_clean in (key, clean) \
                or group_key(stem_clean) == key:
            try:
                os.remove(os.path.join(DATA_DIR, fn))
            except OSError:
                pass


_REASON_CN = {'timeout': '超时', 'slow': '卡顿', 'broken': '断流'}


def remove_nodes(ip_ports, latency_map=None, reason='timeout', reasons=None):
    """移除失效/卡顿节点：删节点结果文件、禁用对应扫描任务。

    ip_ports: ip_port 集合；latency_map: 本次测速 {ip_port: latency}，
    已选节点被移除时据此切同组最快可用节点，无可用则清除已选。
    reason/reasons: 移除原因（timeout/slow/broken，reasons 为
    {ip_port: 原因} 逐个指定）。扫描任务按节点 task_id 或任务种子
    ip/base_ip:port 匹配禁用（保留任务，可重新启用）；地址列表里
    有、节点池里还没有的卡顿地址同样能禁用其扫描任务。
    返回 {'removed':[...], 'switched':[...], 'cleared':[...]}。
    """
    latency_map = latency_map or {}
    reasons = reasons or {}
    targets_set = set(ip_ports or [])
    result = {'removed': [], 'switched': [], 'cleared': []}
    if not targets_set:
        return result
    udp_nodes, hls_nodes = collect_nodes()
    all_nodes = udp_nodes + hls_nodes
    targets = [n for n in all_nodes if n['ip_port'] in targets_set]
    target_task_ids = {str(n.get('task_id')) for n in targets}

    # 1) 禁用对应扫描任务（节点 task_id 或种子地址命中，保留可重新启用）
    disabled_tasks = []  # [(idx, fields)] 本次实际禁用的任务
    try:
        tasks = load_tasks()
        changed = False
        for idx, fields in tasks:
            seed = f"{fields.get('ip') or fields.get('base_ip', '')}:{fields.get('port', '')}"
            if str(idx) in target_task_ids or seed in targets_set:
                if str(fields.get('enabled', '')).lower() == 'yes':
                    fields['enabled'] = 'no'
                    changed = True
                    disabled_tasks.append((idx, fields))
                elif seed in targets_set and str(idx) not in target_task_ids:
                    disabled_tasks.append((idx, fields))  # 已禁用也记一笔
        if changed:
            save_tasks_to_config(tasks)
    except Exception as e:
        logger.warning('[node-remove] 禁用扫描任务失败: %s', e)

    # 2) 删除节点结果文件（内容仍是该 ip_port 才删，防与扫描并发误删新结果）
    seen_ip = set()
    for n in targets:
        f = os.path.join(DATA_DIR, f"{n['type']}_ip_{n.get('task_id')}.txt")
        try:
            if os.path.exists(f) and open(f, encoding='utf-8').read().strip() == n['ip_port']:
                os.remove(f)
        except OSError as e:
            logger.warning('[node-remove] 删除节点文件失败 %s: %s', f, e)
        r = reasons.get(n['ip_port'], reason)
        result['removed'].append({
            'type': n['type'], 'group': n.get('group') or group_key(n['name']),
            'name': n['name'], 'reason': r,
            'ip_port': n['ip_port'], 'task_id': n.get('task_id')})
        seen_ip.add(n['ip_port'])
        logger.warning('[%s-remove] 节点 %s（%s分组「%s」）%s，'
                       '已移除并禁用扫描任务 Task%s',
                       r, n['ip_port'], n['type'], n['name'],
                       _REASON_CN.get(r, r), n.get('task_id'))
    # 节点池里没有、但扫描任务种子命中的（如地址列表卡顿地址）也记移除
    for idx, fields in disabled_tasks:
        seed = f"{fields.get('ip') or fields.get('base_ip', '')}:{fields.get('port', '')}"
        if seed in seen_ip or seed not in targets_set:
            continue
        seen_ip.add(seed)
        r = reasons.get(seed, reason)
        result['removed'].append({
            'type': fields.get('type', ''), 'group': group_key(fields.get('name', '')),
            'name': fields.get('name', ''), 'reason': r,
            'ip_port': seed, 'task_id': idx})
        logger.warning('[%s-remove] 地址 %s（分组「%s」）%s，'
                       '已禁用扫描任务 Task%s',
                       r, seed, fields.get('name', ''),
                       _REASON_CN.get(r, r), idx)

    # 3) 已选节点被移除：切同组最快可用（本次测速有效），无可用清除已选
    removed_set = {r['ip_port'] for r in result['removed']} | targets_set
    for t, nodes in (('udp', udp_nodes), ('hls', hls_nodes)):
        for group, ip_port in get_all_selected(t).items():
            if ip_port not in removed_set:
                continue
            r = reasons.get(ip_port, reason)
            candidates = [n for n in nodes
                          if (n.get('group') or group_key(n['name'])) == group
                          and n['ip_port'] not in removed_set
                          and (latency_map.get(n['ip_port']) is not None
                               and latency_map[n['ip_port']] >= 0)]
            candidates.sort(key=lambda n: latency_map[n['ip_port']])
            if candidates:
                best = candidates[0]
                node_id = best.get('multicast') if t == 'udp' else best.get('path', '')
                _write_selected(t, group, best['ip_port'], node_id)
                entry = {'time': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                         'type': t, 'group': group, 'from': ip_port,
                         'to': best['ip_port'], 'reason': r,
                         'speed_ms': latency_map[best['ip_port']]}
                _record_switch(entry)
                result['switched'].append({**entry, 'id': node_id})
                logger.warning('[%s-remove] %s分组「%s」已选节点 %s %s移除，'
                               '自动切换到 %s', r, t, group, ip_port,
                               _REASON_CN.get(r, r), best['ip_port'])
            else:
                _clear_selected(t, group)
                result['cleared'].append({'type': t, 'group': group, 'from': ip_port})
                logger.warning('[%s-remove] %s分组「%s」已选节点 %s %s移除，'
                               '同组无可用节点，已清除已选', r, t, group,
                               ip_port, _REASON_CN.get(r, r))
    return result


def remove_timeout_nodes(timed_out, latency_map=None):
    """移除复测仍超时的节点（remove_nodes 的超时口径包装）。"""
    return remove_nodes(timed_out, latency_map, reason='timeout')

# ═══════════════════════════════════════════════════════
#  自动选择节点（无已选时自动选最快可用，面板不再有「清除」）
# ═══════════════════════════════════════════════════════
_auto_select_attempt = {}
_auto_select_lock = threading.Lock()


def auto_select_missing(ping_fn=None, force=False):
    """每分组确保有已选：无已选的分组 TCP 测速选最快可用节点写入。

    面板加载/扫描完成/测速后触发；全组超时则不硬选死节点，60 秒内
    不重复测（force 可跳过节流）。手动「选择」保留，用户指定后
    本函数不会覆盖已有已选。返回新选记录列表。
    """
    ping = ping_fn or tcp_ping
    udp_nodes, hls_nodes = collect_nodes()
    picked = []
    with _auto_select_lock:
        for t, nodes in (('udp', udp_nodes), ('hls', hls_nodes)):
            selected = get_all_selected(t)
            for group in get_groups(nodes):
                if selected.get(group):
                    continue
                members = [n for n in nodes
                           if (n.get('group') or group_key(n['name'])) == group]
                if not members:
                    continue
                key = (t, group)
                now = time.time()
                if not force and now - _auto_select_attempt.get(key, 0) < 60:
                    continue
                _auto_select_attempt[key] = now
                lat = {}
                with ThreadPoolExecutor(max_workers=min(len(members), 20)) as ex:
                    futs = {ex.submit(ping, n['ip'], n['port']): n
                            for n in members}
                    for fut in as_completed(futs):
                        try:
                            lat[futs[fut]['ip_port']] = fut.result()
                        except Exception:
                            lat[futs[fut]['ip_port']] = -1
                usable = [n for n in members if lat.get(n['ip_port'], -1) >= 0]
                if not usable:
                    logger.warning('[auto-select] %s分组「%s」无可用节点，暂无已选',
                                   t, group)
                    continue
                usable.sort(key=lambda n: lat[n['ip_port']])
                best = usable[0]
                node_id = best.get('multicast') if t == 'udp' else best.get('path', '')
                _write_selected(t, group, best['ip_port'], node_id)
                picked.append({'type': t, 'group': group,
                               'ip_port': best['ip_port'],
                               'latency': lat[best['ip_port']]})
                logger.info('[auto-select] %s分组「%s」无已选，自动选择最快节点 %s（%sms）',
                            t, group, best['ip_port'], lat[best['ip_port']])
    return picked


# ═══════════════════════════════════════════════════════
#  组播ID自动获取（公开仓库拉取 + 已选节点实测过滤，本地列表兜底）
# ═══════════════════════════════════════════════════════
_AUTO_META_FILE = os.path.join(M3U_DIR, '.auto_meta.json')
_refreshing_groups = set()
_refresh_lock = threading.Lock()
_AUTO_FETCH_INTERVAL = 6 * 3600  # 无列表自动获取的尝试间隔（秒）


def _load_auto_meta():
    try:
        with open(_AUTO_META_FILE, encoding='utf-8') as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_auto_meta(meta):
    try:
        os.makedirs(M3U_DIR, exist_ok=True)
        tmp = _AUTO_META_FILE + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(meta, f, ensure_ascii=False, indent=1)
        os.replace(tmp, _AUTO_META_FILE)
    except OSError as e:
        logger.warning('[mcast-ids] 保存自动获取状态失败: %s', e)


def _group_list_path(group):
    return os.path.join(M3U_DIR, _safe_filename(group) + '.txt')


def _read_group_list(group):
    """本地列表 -> [(频道名, 组播ID:端口)]，无文件返回 []。"""
    path = _group_list_path(group)
    if not os.path.exists(path):
        return []
    out = []
    try:
        for line in open(path, encoding='utf-8', errors='ignore'):
            line = line.strip()
            if not line or ',' not in line:
                continue
            name, url = line.split(',', 1)
            m = re.search(r'/udp/(\d{1,3}(?:\.\d{1,3}){3}:\d{1,5})', url)
            if m:
                out.append((name.strip(), m.group(1)))
    except OSError:
        return []
    return out


def multicast_id_status():
    """各 UDP 分组组播ID列表状态（工具箱后台展示）：来源/频道数/更新时间。

    分组来自当前 UDP 节点分组 + 本地已有列表文件（手动旧列表保留展示）。
    """
    import multicast_ids
    udp_nodes, _ = collect_nodes()
    groups = list(get_groups(udp_nodes))
    if os.path.isdir(M3U_DIR):
        for fn in sorted(os.listdir(M3U_DIR)):
            if fn.endswith('.txt') and fn[:-4] not in groups:
                groups.append(fn[:-4])
    meta = _load_auto_meta()
    selected = get_all_selected('udp')
    sel_hls = get_all_selected('hls')
    items = []
    for group in groups:
        path = _group_list_path(group)
        exists = os.path.exists(path)
        m = meta.get(group) or {}
        items.append({
            'group': group,
            'exists': exists,
            'channels': len(_read_group_list(group)) if exists else 0,
            'source': m.get('source') or ('本地已有列表' if exists else ''),
            'updated_at': m.get('updated_at') or (
                datetime.fromtimestamp(os.path.getmtime(path)).strftime(
                    '%Y-%m-%d %H:%M:%S') if exists else ''),
            'error': m.get('error', ''),
            'refreshing': group in _refreshing_groups,
            'has_source': bool(multicast_ids.sources_for_group(group)),
            'selected': selected.get(group, ''),
            'kind': 'multicast',
        })
    # 酒店指纹组：频道表来自已采集明细，同样可查看/导出整套
    hotel_groups = {}
    for ip_port, info in _hotel_fp_map().items():
        hotel_groups.setdefault(info['group'], []).append((ip_port, info))
    _, hls_nodes = collect_nodes()
    for n in hls_nodes:
        if n.get('hotel_group'):
            hotel_groups.setdefault(n['group'], [])
    for group in sorted(hotel_groups):
        members = hotel_groups[group]
        channels = max((i.get('channel_count') or 0) for _, i in members) if members else 0
        items.append({
            'group': group, 'exists': channels > 0, 'channels': channels,
            'source': '酒店频道表指纹（已采集明细）',
            'updated_at': '', 'error': '', 'refreshing': False,
            'has_source': False, 'selected': sel_hls.get(group, ''),
            'kind': 'hotel', 'hotels': len(members),
        })
    return items


def refresh_group_list(group, fetch_fn=None, validate_fn=None):
    """自动获取某分组组播ID列表：拉公开源 -> 已选/最快节点逐条实测
    （同主机限并发 3 + 失败串行重试，validator 机制）-> 只存通的。

    成功且实测有结果才覆盖本地列表（覆盖前备份 .bak）；拉取失败/
    全测不通保留旧表，断源时本地列表继续可用。返回状态 dict。
    """
    import multicast_ids
    group = group_key(group)
    meta = _load_auto_meta()
    entry = dict(meta.get(group) or {})
    entry['last_attempt'] = time.time()
    channels, source, error = multicast_ids.fetch_group_channels(
        group, fetch_fn=fetch_fn)
    if error or not channels:
        entry['error'] = error or '公开源解析到 0 个频道'
        meta[group] = entry
        _save_auto_meta(meta)
        logger.warning('[mcast-ids] 分组「%s」自动获取失败，保留本地列表: %s',
                       group, entry['error'])
        return {'ok': False, 'group': group, 'error': entry['error'],
                'channels': len(_read_group_list(group))}
    # 实测节点：已选优先，无已选先自动选最快
    auto_select_missing()
    node = get_selected_group('udp', group)
    if not node:
        entry['error'] = '分组暂无可用节点，无法实测频道（列表未更新）'
        meta[group] = entry
        _save_auto_meta(meta)
        return {'ok': False, 'group': group, 'error': entry['error'],
                'channels': len(_read_group_list(group))}
    # 同组播ID只测一次（同名备线/异名同ID共享结果）
    uniq_ids = sorted({cid for _, cid in channels})
    urls = [f'http://{node}/udp/{cid}' for cid in uniq_ids]
    if validate_fn is not None:
        results = validate_fn(urls)
    else:
        from validator import run_validation
        results = run_validation(urls, timeout=5, concurrency=20)
    ok_ids = {cid for cid, res in zip(uniq_ids, results)
              if (res[0] if isinstance(res, (tuple, list)) else res)}
    kept = [(name, cid) for name, cid in channels if cid in ok_ids]
    if not kept:
        entry['error'] = (f'公开源 {source} 共 {len(channels)} 个频道，'
                          f'用节点 {node} 实测全部不通，保留本地列表')
        meta[group] = entry
        _save_auto_meta(meta)
        logger.warning('[mcast-ids] %s', entry['error'])
        return {'ok': False, 'group': group, 'error': entry['error'],
                'channels': len(_read_group_list(group))}
    os.makedirs(M3U_DIR, exist_ok=True)
    path = _group_list_path(group)
    if os.path.exists(path):
        try:
            shutil.copyfile(path, path + '.bak')
        except OSError:
            pass
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        for name, cid in kept:
            f.write(f'{name},http://ip:prot/udp/{cid}\n')
    os.replace(tmp, path)
    entry.update({'source': source, 'channels': len(kept),
                  'total': len(channels), 'node': node, 'error': '',
                  'updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S')})
    meta[group] = entry
    _save_auto_meta(meta)
    logger.info('[mcast-ids] 分组「%s」组播ID自动获取完成：源 %s，'
                '实测通过 %d/%d 个频道（节点 %s）',
                group, source, len(kept), len(channels), node)
    return {'ok': True, 'group': group, 'source': source,
            'channels': len(kept), 'total': len(channels), 'node': node}


def _refresh_group_async(group):
    with _refresh_lock:
        if group in _refreshing_groups:
            return False
        _refreshing_groups.add(group)

    def _run():
        try:
            refresh_group_list(group)
        except Exception as e:
            logger.warning('[mcast-ids] 分组「%s」后台刷新异常: %s', group, e)
        finally:
            with _refresh_lock:
                _refreshing_groups.discard(group)

    threading.Thread(target=_run, daemon=True,
                     name=f'mcast-ids-{group}').start()
    return True


def ensure_group_lists():
    """分组无本地列表时后台自动获取一次（尝试间隔 6 小时，不阻塞页面）。"""
    import multicast_ids
    udp_nodes, _ = collect_nodes()
    meta = _load_auto_meta()
    started = []
    for group in get_groups(udp_nodes):
        if os.path.exists(_group_list_path(group)):
            continue
        if not multicast_ids.sources_for_group(group):
            continue
        last = (meta.get(group) or {}).get('last_attempt') or 0
        if time.time() - last < _AUTO_FETCH_INTERVAL:
            continue
        if _refresh_group_async(group):
            started.append(group)
    return started


def hotel_group_lines(group, host):
    """酒店指纹组整套频道 [(频道名, 代理地址)]。

    频道表来自已选酒店（无已选先自动选/取组内第一家）的已采集明细，
    默认用已有状态（优先 valid 频道，全失效则展示全部明细），
    导出前不逐条实测。地址走无分组短地址 /hls/<原路径>（按频道路径反查指纹组），
    已选酒店切换后播放器地址不变、节目不错位。
    """
    auto_select_missing()
    node = get_selected_group('hls', group)
    if not node:
        members = [ip for ip, info in _hotel_fp_map().items()
                   if info['group'] == group]
        node = sorted(members)[0] if members else None
    if not node or ':' not in node:
        return []
    ip, port = node.rsplit(':', 1)
    try:
        import db as _db
        rows = _db.get_hotel_channels(ip, int(port), valid_only=True)
        if not rows:
            rows = _db.get_hotel_channels(ip, int(port), valid_only=False)
    except Exception as e:
        logger.warning('[hotel-ids] 读取酒店频道明细失败 %s: %s', node, e)
        return []
    from urllib.parse import urlparse
    lines = []
    seen = set()
    for r in rows:
        name = (r.get('channel') or '').strip()
        parsed = urlparse(r.get('play_url') or '')
        path = (parsed.path or '').lstrip('/')
        if parsed.query:
            path += '?' + parsed.query
        if not name or not path or (name, path) in seen:
            continue
        seen.add((name, path))
        lines.append((name, f'http://{host}/hls/{path}'))
    return lines


def group_full_lines(group, host):
    """整套地址行 [(频道名, 代理地址)]，组播与酒店指纹组统一代理地址。

    组播：http://host/udp/<组播ID>；酒店：http://host/hls/<频道路径>。
    无分组短地址，播放时按组播ID/频道路径反查分组套已选节点，
    已选自动切换后地址不变；带分组旧地址仍可播。
    """
    group = re.sub(r'\s+', '', str(group or ''))
    if _is_hotel_group(group):
        return hotel_group_lines(group, host)
    group = group_key(group)
    return [(name, f'http://{host}/udp/{cid}')
            for name, cid in _read_group_list(group)]


# ═══════════════════════════════════════════════════════
#  统一导航外壳
# ═══════════════════════════════════════════════════════
NAV_CSS = r'''
<style>
.topnav{position:sticky;top:0;z-index:100;display:flex;align-items:center;gap:4px;
  min-height:52px;padding:0 18px;background:#20a53a;flex-wrap:wrap}
.topnav .brand{font-weight:700;color:#fff;font-size:16px;margin-right:18px;white-space:nowrap}
.topnav .nav-link{color:rgba(255,255,255,.85);text-decoration:none;font-size:14px;
  display:inline-flex;align-items:center;padding:6px 12px;border-radius:6px;transition:.15s}
.topnav .nav-link:hover{color:#fff;background:rgba(255,255,255,.15)}
.topnav .nav-link.active{color:#fff;background:rgba(0,0,0,.15);font-weight:600}
.topnav .spacer{flex:1}
.topnav .nav-form{display:inline}
.topnav .nav-logout{font-size:13px;padding:6px 14px;border-radius:6px;border:1px solid #fff;
  background:#fff;color:#20a53a;cursor:pointer;transition:.15s}
.topnav .nav-logout:hover{background:#1a8a30;color:#fff;border-color:#1a8a30}
.gbtn{font-size:13px;padding:6px 14px;border-radius:6px;border:1px solid #20a53a;background:#fff;
  color:#20a53a;cursor:pointer;text-decoration:none;display:inline-flex;align-items:center;
  transition:.15s;font-weight:500;line-height:1.4}
.gbtn:hover{background:#20a53a;color:#fff}
.gbtn.clear{border-color:#e74c3c;color:#e74c3c}
.gbtn.clear:hover{background:#e74c3c;color:#fff}

@media(max-width:560px){.topnav{padding:8px 12px;gap:6px}.topnav .brand{width:100%}}
.btn,.btn-primary{background:#fff!important;color:#20a53a!important;border:1px solid #20a53a!important;border-radius:6px!important}
.btn:hover,.btn-primary:hover{background:#20a53a!important;color:#fff!important}
</style>
'''

def _is_logged_in():
    if not session.get('logged_in'):
        return False
    try:
        import token_auth
        return session.get('auth_epoch') == token_auth.current_epoch()
    except Exception:
        return True


def nav_bar(active):
    """宝塔绿一层顶栏。未登录（公开面板）只显示品牌+后台登录。

    active 传新路径（/admin、/panel、/history、/config、/logs）；
    旧 /ipscan/* 路径自动映射到对应顶栏项高亮。
    """
    if not _is_logged_in():
        return (NAV_CSS
                + '<nav class="topnav"><span class="brand">Quake360</span>'
                + '<span class="spacer"></span>'
                + '<a href="/admin.php" style="font-size:13px;padding:7px 18px;border-radius:6px;'
                + 'border:1px solid #fff;background:#fff;color:#20a53a;text-decoration:none;font-weight:600">后台登录</a></nav>')
    _active_map = {'/ipscan/panel': '/panel', '/ipscan/': '/config',
                   '/ipscan/tasks': '/config', '/ipscan/tools': '/config',
                   '/ipscan/config': '/config', '/ipscan/log': '/logs'}
    active = _active_map.get(active, active)
    if active.startswith('/ipscan/ids/'):
        active = '/panel'
    main_items = [('/admin', '地址列表'), ('/panel', '节点面板'),
                  ('/history', '历史'), ('/config', '配置'), ('/logs', '日志')]
    links = ''.join(
        f'<a class="nav-link{" active" if url == active else ""}" href="{url}">{name}</a>'
        for url, name in main_items)
    banner = ''
    try:
        import update_check
        info = update_check.get_update_info()
        if info.get('has_update'):
            banner = ('<details style="background:#fff8e6;border-bottom:1px solid #f0d48a;'
                      'padding:8px 18px;font-size:13px;color:#7a5b00">'
                      f'<summary style="cursor:pointer">发现新版本 v{_html_escape(info["latest"])}'
                      f'（当前 v{_html_escape(info["current"])}），点开看升级方法</summary>'
                      '<div style="padding:8px 0 4px">拉新镜像重建容器即可（数据在 data 卷不丢）：<br>'
                      '<code>docker pull ken01982/quake360:latest</code> 后重建容器；更新内容见 '
                      '<a href="https://github.com/ldpc520/Quake360" target="_blank" rel="noopener">'
                      'GitHub 仓库 README 更新日志</a>。</div></details>')
    except Exception:
        banner = ''
    return (NAV_CSS
            + '<nav class="topnav"><span class="brand">Quake360</span>' + links
            + '<span class="spacer"></span>'
            + '<form method="post" action="/logout" class="nav-form">'
            + '<button class="nav-logout" type="submit">退出</button></form></nav>'
            + banner)


# ═══════════════════════════════════════════════════════
#  健康检查（Docker HEALTHCHECK）
# ═══════════════════════════════════════════════════════
@bp.route('/health')
def health():
    """Docker / K8s 健康检查端点"""
    return jsonify(ok=True, status='running'), 200


# ═══════════════════════════════════════════════════════
#  系统概览（原仪表盘，已并入配置页 TAB）
# ═══════════════════════════════════════════════════════
def render_overview_body():
    """系统概览（原仪表盘）body，嵌入配置页「系统概览」TAB。"""
    udp_nodes, hls_nodes = collect_nodes()
    sel_udp = get_all_selected('udp')
    sel_hls = get_all_selected('hls')
    log_size = os.path.getsize(SCANNER_LOG_FILE) if os.path.exists(SCANNER_LOG_FILE) else 0
    return render_template_string(DASHBOARD_HTML,
        udp_total=len(udp_nodes), hls_total=len(hls_nodes),
        udp_sel=len(sel_udp), hls_sel=len(sel_hls),
        scanner_on=ENABLE_SCANNER, scan_interval=SCAN_INTERVAL // 60,
        log_exists=os.path.exists(SCANNER_LOG_FILE),
        log_size=log_size,
        host=request.host)


@bp.route('/')
def dashboard():
    """旧仪表盘地址兼容：跳配置页「系统概览」TAB。"""
    return redirect('/config?tab=overview', code=302)


# ═══════════════════════════════════════════════════════
#  节点面板
# ═══════════════════════════════════════════════════════
@bp.route('/panel')
def panel_redirect():
    """旧节点面板地址兼容：跳顶栏新址 /panel（公开/登录行为不变）。"""
    return redirect('/panel', code=302)


def panel():
    if not session.get('csrf_token'):
        session['csrf_token'] = secrets.token_hex(16)
    # 无已选自动选最快可用（不再有清除，不会出现无已选）；
    # 分组无组播ID列表时后台自动获取（不阻塞面板）
    try:
        auto_select_missing()
        ensure_group_lists()
    except Exception as e:
        logger.warning('[panel] 自动选择/组播ID自动获取触发失败: %s', e)
    udp_nodes, hls_nodes = collect_nodes()
    udp_groups = get_groups(udp_nodes)
    hls_groups = get_groups(hls_nodes)
    sel_udp = get_all_selected('udp')
    sel_hls = get_all_selected('hls')
    # 已选置顶：每分组已选节点排最前，其余按健康分排序（前端测速后
    # 再按延迟细排，见 renderList 的 sortNodes）
    health = _db_health_map()
    for nodes, sel in ((udp_nodes, sel_udp), (hls_nodes, sel_hls)):
        for n in nodes:
            n['health'] = health.get(n['ip_port'], 50)
        group_order = {g: i for i, g in enumerate(get_groups(nodes))}
        nodes.sort(key=lambda n: (
            group_order.get(n.get('group') or group_key(n['name']), 999),
            0 if sel.get(n.get('group') or group_key(n['name'])) == n['ip_port'] else 1,
            -n['health'], n['name'], n['ip_port']))
    sel_info_udp = get_all_selected_info('udp')
    sel_info_hls = get_all_selected_info('hls')
    # 酒店指纹组展示信息：组名 -> 几家酒店/频道数（组名本身保持稳定）
    hls_group_meta = {}
    for g in hls_groups:
        members = [n for n in hls_nodes if n.get('group') == g and n.get('hotel_group')]
        if members:
            hotels = len({n['ip_port'] for n in members})
            channels = max((n.get('channel_count') or 0) for n in members)
            label = f'{g} · {hotels}家酒店' + (f' · {channels}频道' if channels else '')
            hls_group_meta[g] = {'label': label, 'hotels': hotels,
                                 'channels': channels}

    body = render_template_string(PANEL_HTML,
        udp_nodes=udp_nodes, hls_nodes=hls_nodes,
        udp_groups=udp_groups, hls_groups=hls_groups,
        sel_udp=sel_udp, sel_hls=sel_hls,
        sel_info_udp=sel_info_udp, sel_info_hls=sel_info_hls,
        hls_group_meta=hls_group_meta,
        logged_in=_is_logged_in(), host=request.host)
    switches = recent_switches(5)
    if switches:
        reason_cn = {'slow': '卡顿', 'broken': '断流', 'timeout': '超时'}
        for e in switches:
            e['reason_cn'] = reason_cn.get(e.get('reason'), '不可用')
        body += render_template_string(SWITCH_HTML, switches=switches)
    return render_template_string(LAYOUT, title='节点面板', nav=nav_bar('/panel'),
                                  body=body, host=request.host)



SWITCH_HTML = r'''
<div style="max-width:760px;margin:0 auto 20px;padding:12px 16px;background:#fff;border:1px solid #e3e8e3;border-radius:10px;box-sizing:border-box">
  <div style="font-size:13px;font-weight:600;color:#20a53a;margin-bottom:6px">最近自动切换</div>
  {% for e in switches %}
  <div style="font-size:12px;color:#666;padding:3px 0;word-break:break-all;line-height:1.6">{{ e.time }} 「{{ e.group }}」{{ e.from }} → {{ e.to }}（原节点{{ e.reason_cn }}）</div>
  {% endfor %}
</div>
'''

# ═══════════════════════════════════════════════════════
#  日志查看页
# ═══════════════════════════════════════════════════════
def render_scan_log_body(lines_arg=None):
    """扫描日志 body，嵌入日志页「扫描日志」TAB。"""
    lines = 200
    try:
        n = int(lines_arg if lines_arg is not None else request.args.get('lines', 200))
        lines = max(10, min(n, 2000))
    except Exception:
        pass
    log_text = ''
    if os.path.exists(SCANNER_LOG_FILE):
        try:
            with open(SCANNER_LOG_FILE, 'r', encoding='utf-8') as f:
                all_lines = f.readlines()
                log_text = ''.join(all_lines[-lines:])
        except Exception:
            log_text = '读取日志失败'
    return render_template_string(LOG_HTML,
        log_text=log_text, lines=lines,
        log_file=SCANNER_LOG_FILE,
        log_size=os.path.getsize(SCANNER_LOG_FILE) if os.path.exists(SCANNER_LOG_FILE) else 0,
        host=request.host)


@bp.route('/log')
def view_log():
    """旧扫描日志地址兼容：跳日志页「扫描日志」TAB（保留 lines 参数）。"""
    lines = request.args.get('lines', '').strip()
    target = '/logs?tab=scan' + (f'&lines={lines}' if lines.isdigit() else '')
    return redirect(target, code=302)


@bp.route('/api/clear_log', methods=['POST'])
def clear_log():
    """清空 scanner.log（保留文件本身，截断为 0 字节后写入标记行）"""
    try:
        if os.path.exists(SCANNER_LOG_FILE):
            # 截断文件为 0 字节；日志处理器以 a 模式打开，下一次写入会落到新文件末尾
            open(SCANNER_LOG_FILE, 'w', encoding='utf-8').close()
        logger = logging.getLogger('scanner')
        if logger.handlers:
            logger.info('日志已通过管理面板清空')
        return jsonify(ok=True)
    except Exception as e:
        return jsonify(ok=False, error=str(e)), 500


# ═══════════════════════════════════════════════════════
#  整套 ID（已移后台工具箱查看/导出，旧入口跳转）
# ═══════════════════════════════════════════════════════
@bp.route('/ids/<group>')
def group_ids(group):
    """旧整套ID地址兼容：跳后台工具箱组播ID页（需登录，旧链接不 404）。"""
    from urllib.parse import quote
    group = group_key(group)
    return redirect('/config?tab=tools&ids_group=' + quote(group, safe=''),
                    code=302)


# ═══════════════════════════════════════════════════════
#  扫描间隔设置（原系统配置页，已并入配置页「通用设置」；改密也在通用设置）
# ═══════════════════════════════════════════════════════
_runtime_scan_interval_min = None


def get_scan_interval_min():
    """当前扫描间隔（分钟）：运行时修改优先，其次 data/ipscan/config.ini。"""
    if _runtime_scan_interval_min is not None:
        return _runtime_scan_interval_min
    cfg = configparser.ConfigParser(interpolation=None)
    cfg.read(CONFIG_FILE, encoding='utf-8')
    if cfg.has_section('Settings'):
        try:
            return max(1, min(1440, int(cfg.get('Settings', 'scan_interval', fallback='15'))))
        except (ValueError, TypeError):
            pass
    return 15


def set_scan_interval_min(val):
    """保存扫描间隔（分钟，1-1440）：更新运行时变量并写回 ipscan 配置。"""
    global SCAN_INTERVAL, _runtime_scan_interval_min
    val = max(1, min(1440, int(val)))
    SCAN_INTERVAL = val * 60
    _runtime_scan_interval_min = val
    cfg_p = configparser.ConfigParser(interpolation=None)
    cfg_p.read(CONFIG_FILE, encoding='utf-8')
    if not cfg_p.has_section('Settings'):
        cfg_p.add_section('Settings')
    cfg_p.set('Settings', 'scan_interval', str(val))
    try:
        import scanner as _sc_mod
        _lock = getattr(_sc_mod, 'WRITE_LOCK', None)
    except ImportError:
        _lock = None
    def _w():
        with open(CONFIG_FILE, 'w', encoding='utf-8') as f:
            cfg_p.write(f)
    if _lock:
        with _lock:
            _w()
    else:
        _w()
    return val


@bp.route('/config', methods=['GET', 'POST'])
def config_page():
    """旧系统配置地址兼容：GET 跳配置页「通用设置」；旧表单 POST 保存扫描间隔后跳回。"""
    if request.method == 'POST' and request.form.get('action') == 'set_scan_interval':
        try:
            val = int(request.form.get('scan_interval_min', '15'))
        except (ValueError, TypeError):
            val = 15
        val = set_scan_interval_min(val)
        session['flash_config'] = {'msg': f'扫描间隔已更新为每 {val} 分钟 ✓',
                                   'msg_type': 'success'}
    return redirect('/config?tab=general', code=302)


def handle_tasks_post():
    msg = ''
    msg_type = ''  # success / error
    task_form = None
    task_open = False

    if request.method == 'POST':
        action = request.form.get('action', '')

        # 新增 / 编辑单个任务
        if action == 'save_task':
            name = re.sub(r'\s+', '', request.form.get('name', ''))  # 分组名进代理URL，去空格防播放器不识别
            ttype = request.form.get('type', '').strip().lower()
            port = request.form.get('port', '').strip()
            start_c = request.form.get('start_c', '').strip()
            end_c = request.form.get('end_c', '').strip()
            enabled = 'yes' if request.form.get('enabled') else 'no'
            idx_raw = request.form.get('task_index', '').strip()
            task_no_raw = request.form.get('task_no', '').strip()
            fields = {'name': name, 'type': ttype, 'port': port,
                      'start_c': start_c, 'end_c': end_c, 'enabled': enabled}
            if ttype == 'udp':
                fields['ip'] = request.form.get('ip', '').strip()
                fields['multicast'] = request.form.get('multicast', '').strip()
            else:
                fields['base_ip'] = request.form.get('base_ip', '').strip()
                fields['path'] = request.form.get('path', '').strip()

            err = validate_task(name, ttype, fields)
            if err:
                msg, msg_type = err, 'error'
                fields['task_index'] = idx_raw
                fields['task_no'] = task_no_raw
                task_form = fields
                task_open = True
            else:
                tasks = load_tasks()
                if idx_raw:
                    # 编辑模式：序号不变
                    idx = int(idx_raw)
                    tasks = [(i, f) for (i, f) in tasks if i != idx]
                    tasks.append((idx, fields))
                    msg, msg_type = f'任务 #{idx} 已保存 ✓', 'success'
                else:
                    # 新增模式：支持自定义序号
                    if task_no_raw:
                        try:
                            nidx = int(task_no_raw)
                            if nidx < 1:
                                raise ValueError()
                            # 冲突检测
                            existing_ids = {i for i, _ in tasks}
                            if nidx in existing_ids:
                                msg, msg_type = f'Task{nidx} 已存在，请换一个序号或留空自动分配', 'error'
                                fields['task_index'] = idx_raw
                                fields['task_no'] = task_no_raw
                                task_form = fields
                                task_open = True
                                tasks = None  # 跳过保存
                        except ValueError:
                            msg, msg_type = 'Task 序号必须为正整数，或留空自动分配', 'error'
                            fields['task_index'] = idx_raw
                            fields['task_no'] = task_no_raw
                            task_form = fields
                            task_open = True
                            tasks = None  # 跳过保存
                    else:
                        nidx = (max([i for i, _ in tasks], default=0) + 1)
                    if tasks is not None:
                        tasks.append((nidx, fields))
                        msg, msg_type = f'任务 #{nidx} 已新增 ✓', 'success'
                if tasks is not None:
                    save_tasks_to_config(tasks)

        # 删除任务
        elif action == 'delete_task':
            try:
                idx = int(request.form.get('task_index', ''))
                tasks = [(i, f) for (i, f) in load_tasks() if i != idx]
                save_tasks_to_config(tasks)
                msg, msg_type = f'任务 #{idx} 已删除 ✓', 'success'
            except (ValueError, TypeError):
                msg, msg_type = '任务编号无效', 'error'
    return msg, msg_type, task_form, task_open


def render_tasks_body(msg='', msg_type='', task_form=None, task_open=False):
    """扫描任务 body，嵌入配置页「扫描任务」TAB。"""
    # 当前任务列表（用于页面展示）
    tasks = load_tasks()
    tasks_json = [{
        'index': i,
        'name': f.get('name', ''),
        'type': f.get('type', ''),
        'enabled': f.get('enabled', 'yes'),
        'ip': f.get('ip', ''),
        'base_ip': f.get('base_ip', ''),
        'port': f.get('port', ''),
        'multicast': f.get('multicast', ''),
        'path': f.get('path', ''),
        'start_c': f.get('start_c', ''),
        'end_c': f.get('end_c', ''),
    } for i, f in tasks]

    return render_template_string(TASKS_HTML,
        msg=msg, msg_type=msg_type,
        tasks_json=tasks_json, task_form=task_form, task_open=task_open)


@bp.route('/tasks', methods=['GET', 'POST'])
def tasks_page():
    """旧扫描任务地址兼容：GET 跳配置页「扫描任务」TAB；旧表单 POST 处理后跳回（消息经 session 带回）。"""
    if request.method == 'POST':
        msg, msg_type, task_form, task_open = handle_tasks_post()
        session['flash_task'] = {'msg': msg, 'msg_type': msg_type,
                                 'task_form': task_form, 'task_open': task_open}
    return redirect('/config?tab=tasks', code=302)


# ── API: 选择节点（按分组存储） ──
@bp.route('/api/select', methods=['POST'])
def api_select():
    t = request.args.get('type', '')
    ip_port = request.args.get('ip_port', '')
    node_id = request.args.get('id', '')
    group = request.args.get('group', '')
    if t not in ('udp', 'hls'):
        return jsonify(ok=False, error='invalid type'), 400
    if not re.match(r'^\d{1,3}(\.\d{1,3}){3}:\d{1,5}$', ip_port):
        return jsonify(ok=False, error='invalid ip_port'), 400
    # 公开接口收紧：只能选择已存在节点，且分组与节点统一分组匹配
    # （旧前端传城市名也接受，映射到统一分组），防任意写 ip:port
    udp_nodes, hls_nodes = collect_nodes()
    nodes = udp_nodes if t == 'udp' else hls_nodes
    clean_group = re.sub(r'\s+', '', group or '')
    node = next((n for n in nodes
                 if n['ip_port'] == ip_port
                 and ((n.get('group') or group_key(n['name'])) in
                      (clean_group, _resolve_group(t, clean_group))
                      or re.sub(r'\s+', '', n['name']) == clean_group)), None)
    if not node:
        return jsonify(ok=False, error='节点不存在或分组不匹配'), 400
    group = node.get('group') or group_key(node['name'])
    migrate_selected(t)  # 先迁移旧已选，再写新选择，避免旧文件残留
    node_id = (node.get('multicast') or '') if t == 'udp' else (node.get('path') or '')

    gsafe = _safe_filename(group)
    with open(os.path.join(DATA_DIR, f'{t}_{gsafe}.txt'), 'w', encoding='utf-8') as f:
        f.write(ip_port)
    with open(os.path.join(DATA_DIR, f'{t}_{gsafe}_info.json'), 'w', encoding='utf-8') as f:
        json.dump({'ip_port': ip_port, 'id': node_id, 'group': group,
                    'time': datetime.now().strftime('%Y-%m-%d %H:%M:%S')},
                   f, ensure_ascii=False)
    return jsonify(ok=True, type=t, group=group, ip_port=ip_port, id=node_id)

def _db_live_status_map():
    """ip:port -> 地址库直播状态（多条取最差：broken>slow>valid）。"""
    rank = {'broken': 3, 'slow': 2, 'valid': 1}
    m = {}
    try:
        from db import get_all_ips
        for r in get_all_ips():
            st = r.get('live_status') or ''
            if st not in rank:
                continue
            key = f"{r['ip']}:{r['port']}"
            if rank[st] > rank.get(m.get(key, ''), 0):
                m[key] = st
    except Exception:
        pass
    return m


def _merge_removal(a, b):
    out = {'removed': [], 'switched': [], 'cleared': []}
    for src in (a or {}, b or {}):
        for k in out:
            out[k].extend(src.get(k) or [])
    return out


def _remove_slow_suspects(ip_ports, latency_map=None, measure_fn=None):
    """面板测速时复核地址库标记卡顿/断流的节点：持续拉流复测确认
    仍 slow/broken 的直接移除并禁用扫描任务（TCP 延迟测不出卡顿，
    只复核已标记的，不拖慢正常测速）。"""
    if not _remove_timeout_enabled():
        return {}
    status_map = _db_live_status_map()
    suspects = [x for x in ip_ports
                if status_map.get(x) in ('slow', 'broken')]
    if not suspects:
        return {}
    udp_nodes, hls_nodes = collect_nodes()
    by_ip = {}
    for t, nodes in (('udp', udp_nodes), ('hls', hls_nodes)):
        for n in nodes:
            by_ip.setdefault(n['ip_port'], (t, n))
    pairs = [(by_ip[x][1], by_ip[x][0]) for x in suspects if x in by_ip]
    if not pairs:
        return {}
    measure = measure_fn or _default_measure_fn()
    try:
        results = _measure_confirmed(
            measure, [_node_play_url(t, n) for n, t in pairs])
    except Exception as e:
        logger.warning('[slow-remove] 卡顿复核异常，本轮不移除: %s', e)
        return {}
    return _remove_bad_measured(
        [(n, r) for (n, _t), r in zip(pairs, results)], latency_map)


# ── API: 节点测速（单个） ──
@bp.route('/api/speedtest')
def api_speedtest():
    t = request.args.get('type', '')
    ip_port = request.args.get('ip_port', '')
    if t not in ('udp', 'hls'):
        return jsonify(ok=False, error='invalid type'), 400
    if not ip_port or ':' not in ip_port:
        return jsonify(ok=False, error='invalid ip_port'), 400
    udp_nodes, hls_nodes = collect_nodes()
    if ip_port not in {n['ip_port'] for n in udp_nodes + hls_nodes}:
        return jsonify(ok=False, error='节点不存在'), 400
    ip, port = ip_port.split(':', 1)
    latency = tcp_ping(ip, port)
    if latency < 0:
        latency = tcp_ping(ip, port)  # 复测确认，单次抖动不误删
    if latency < 0:
        removed = remove_timeout_nodes({ip_port}, {}) if _remove_timeout_enabled() else {}
        removed['auto_selected'] = auto_select_missing(force=True)
        return jsonify(ok=True, ip_port=ip_port, latency=-1, text='超时', **removed)
    # TCP 通但地址库标记卡顿/断流：拉流复测确认仍卡顿直接移除+禁用任务
    removed = _remove_slow_suspects([ip_port], {ip_port: latency})
    if removed.get('removed'):
        removed['auto_selected'] = auto_select_missing(force=True)
        reason = removed['removed'][0].get('reason', 'slow')
        return jsonify(ok=True, ip_port=ip_port, latency=-1,
                       text=_REASON_CN.get(reason, '卡顿') + '已移除', **removed)
    return jsonify(ok=True, ip_port=ip_port, latency=latency, text=f'{latency}ms')

# ── API: 批量并发测速 ──
@bp.route('/api/speedtest_batch', methods=['POST'])
def api_speedtest_batch():
    """接收 ip_port 列表，并发测速后返回结果"""
    data = request.get_json(force=True)
    ip_ports = data.get('ip_ports', [])
    if not ip_ports:
        return jsonify(ok=False, error='empty list'), 400
    udp_nodes, hls_nodes = collect_nodes()
    known = {n['ip_port'] for n in udp_nodes + hls_nodes}
    ip_ports = [x for x in ip_ports if x in known][:100]
    if not ip_ports:
        return jsonify(ok=False, error='节点不存在'), 400

    results_map = {}
    with ThreadPoolExecutor(max_workers=min(len(ip_ports), 20)) as executor:
        futures = {}
        for ip_port in ip_ports:
            if ':' in ip_port:
                ip, port = ip_port.split(':', 1)
                futures[executor.submit(tcp_ping, ip, port)] = ip_port

        for future in as_completed(futures):
            ip_port = futures[future]
            try:
                latency = future.result()
            except Exception:
                latency = -1
            results_map[ip_port] = {
                'ip_port': ip_port,
                'latency': latency,
                'text': f'{latency}ms' if latency >= 0 else '超时'
            }

    # 超时节点复测一次确认，单次网络抖动不误删
    timed_out = [ip for ip in ip_ports if results_map.get(ip, {}).get('latency', -1) < 0]
    if timed_out:
        with ThreadPoolExecutor(max_workers=min(len(timed_out), 20)) as executor:
            futures = {}
            for ip_port in timed_out:
                ip, port = ip_port.split(':', 1)
                futures[executor.submit(tcp_ping, ip, port)] = ip_port
            for future in as_completed(futures):
                ip_port = futures[future]
                try:
                    latency = future.result()
                except Exception:
                    latency = -1
                if latency >= 0:
                    results_map[ip_port] = {'ip_port': ip_port, 'latency': latency,
                                            'text': f'{latency}ms'}
    results = [results_map.get(ip, {'ip_port': ip, 'latency': -1, 'text': '超时'}) for ip in ip_ports]
    removal = {}
    still_out = {r['ip_port'] for r in results if r['latency'] < 0}
    latency_map = {r['ip_port']: r['latency'] for r in results}
    if still_out and _remove_timeout_enabled():
        removal = remove_timeout_nodes(still_out, latency_map)
    # TCP 通但地址库标记卡顿/断流的，拉流复测确认仍卡顿直接移除+禁用任务
    alive = [r['ip_port'] for r in results if r['latency'] >= 0]
    removal = _merge_removal(removal, _remove_slow_suspects(alive, latency_map))
    # 无已选分组自动选最快可用（失效移除后不留无已选）
    removal['auto_selected'] = auto_select_missing(force=True)
    return jsonify(ok=True, results=results, **removal)

# ═══════════════════════════════════════════════════════
#  ★ 核心：流式代理（302 到已选节点）
#    无分组短地址：/udp/<组播ID:端口>、/hls/<频道路径...>
#      播放时反查分组（组播查本地组播ID列表/网段/任务归属，
#      酒店查指纹组频道表），套该分组已选节点转发；查不到 404
#      提示改用带分组地址。
#    带分组旧地址：/udp/<group>/<channel_id>、/hls/<group>/<path>
#      完全兼容（旧城市名/单家酒店名仍映射当前分组已选）。
#    查询串（含酒店鉴权参数）原样透传到上游。
# ═══════════════════════════════════════════════════════
_CID_RE = re.compile(r'^\d{1,3}(?:\.\d{1,3}){3}:\d{1,5}$')
# 已知组播网段 -> 分组（本地列表/任务也推不出来时的兜底）
_KNOWN_MCAST_PREFIX = {'239.77': '广东电信'}


def _pick_candidate_group(t, candidates):
    """候选分组 {分组: 健康分或None} 中挑一个：有已选优先，
    其次已选/候选健康分高，再其次分组在当前节点池里。"""
    if not candidates:
        return None
    if len(candidates) == 1:
        return next(iter(candidates))
    selected = get_all_selected(t)
    health = _db_health_map()
    udp_nodes, hls_nodes = collect_nodes()
    pool_groups = {n.get('group') or group_key(n['name'])
                   for n in (udp_nodes if t == 'udp' else hls_nodes)}

    def _rank(item):
        group, cand_health = item
        sel = selected.get(group)
        h = health.get(sel, cand_health if cand_health is not None else 50)
        return (bool(sel), h, group in pool_groups)

    return max(candidates.items(), key=_rank)[0]


def _local_list_groups():
    if not os.path.isdir(M3U_DIR):
        return []
    return sorted(fn[:-4] for fn in os.listdir(M3U_DIR)
                  if fn.endswith('.txt'))


def resolve_udp_group(channel_id):
    """无分组组播ID -> 分组名，查不到返回 None。

    顺序：本地组播ID列表（data/ipscan/组播ID/*.txt）精确命中 ->
    扫描任务/节点/地址库中该组播ID的归属 -> 已知网段推断
    （本地列表/任务/地址库的 /16 网段唯一对应某分组，或内置
    239.77->广东电信）。多分组都命中时有已选/健康高者优先。
    """
    cid = str(channel_id or '').strip()
    if not _CID_RE.match(cid):
        return None
    # 1) 本地组播ID列表精确命中
    hits = {}
    for group in _local_list_groups():
        if any(c == cid for _, c in _read_group_list(group)):
            hits[group_key(group)] = None
    if hits:
        return _pick_candidate_group('udp', hits)
    # 2) 扫描任务 / 节点 / 地址库归属（精确组播ID）
    hits = {}
    try:
        for info in parse_config(CONFIG_FILE):
            if info.get('type', '').lower() == 'udp' \
                    and info.get('multicast', '').strip() == cid:
                hits[group_key(info.get('name', ''))] = None
    except Exception:
        pass
    try:
        udp_nodes, _ = collect_nodes()
        for n in udp_nodes:
            if (n.get('multicast') or '').strip() == cid:
                hits[n.get('group') or group_key(n['name'])] = None
    except Exception:
        pass
    db_rows = []
    try:
        import db as _db
        db_rows = _db.get_all_ips()
        for r in db_rows:
            if (r.get('multicast') or '').strip() == cid:
                g = group_key(f"{r.get('geo') or ''}{r.get('isp') or ''}") \
                    if r.get('isp') else group_key(r.get('region') or '')
                if g:
                    hits[g] = None
    except Exception:
        pass
    if hits:
        return _pick_candidate_group('udp', hits)
    # 3) 已知网段推断：/16 前缀在本地列表/任务/地址库中唯一对应分组
    prefix = '.'.join(cid.split(':')[0].split('.')[:2])
    prefix_groups = {}
    for group in _local_list_groups():
        for _, c in _read_group_list(group):
            pre = '.'.join(c.split(':')[0].split('.')[:2])
            prefix_groups.setdefault(pre, set()).add(group_key(group))
    try:
        for info in parse_config(CONFIG_FILE):
            if info.get('type', '').lower() != 'udp':
                continue
            m = (info.get('multicast') or '').strip()
            if _CID_RE.match(m):
                pre = '.'.join(m.split(':')[0].split('.')[:2])
                prefix_groups.setdefault(pre, set()).add(
                    group_key(info.get('name', '')))
    except Exception:
        pass
    for r in db_rows:
        m = (r.get('multicast') or '').strip()
        if _CID_RE.match(m):
            g = group_key(f"{r.get('geo') or ''}{r.get('isp') or ''}") \
                if r.get('isp') else group_key(r.get('region') or '')
            if g:
                pre = '.'.join(m.split(':')[0].split('.')[:2])
                prefix_groups.setdefault(pre, set()).add(g)
    groups = prefix_groups.get(prefix) or set()
    if len(groups) == 1:
        return next(iter(groups))
    if prefix in _KNOWN_MCAST_PREFIX:
        return _KNOWN_MCAST_PREFIX[prefix]
    return None


def resolve_hotel_group(channel_path):
    """无分组酒店频道路径 -> 酒店指纹组名，匹配不到返回 None。

    按频道路径匹配各指纹组频道表（归一化路径，鉴权等易变参数
    不参与匹配、原样透传）；多个指纹组都有同路径时优先有已选/
    健康分高者，并记日志说明歧义。
    """
    raw = str(channel_path or '').lstrip('/')
    if not raw:
        return None
    try:
        import db as _db
        rows = _db.get_hotel_channel_index()
    except Exception:
        return None
    if not rows:
        return None
    target = _db.normalize_channel_path('/' + raw)
    target_path = target.split('?', 1)[0]
    for path_only in (False, True):
        hits = {}
        for r in rows:
            norm = _db.normalize_channel_path(r.get('play_url') or '')
            if (norm.split('?', 1)[0] if path_only else norm) != \
                    (target_path if path_only else target):
                continue
            group = _db.hotel_group_name(r.get('fingerprint'))
            if not group:
                continue
            h = _db.health_score(r)
            if group not in hits or h > hits[group]:
                hits[group] = h
        if hits:
            group = _pick_candidate_group('hls', hits)
            if len(hits) > 1:
                logger.info('[play] 无分组酒店路径 %s 在多个指纹组 %s '
                            '都有同路径，按已选/健康优先选「%s」',
                            target_path, sorted(hits), group)
            return group
    return None


def _known_hls_group(name):
    """首段是否已知 HLS 分组（指纹组/已选/旧组名/节点分组/任务名），
    是则按带分组旧地址处理，否则整段当酒店频道路径反查。"""
    clean = re.sub(r'\s+', '', str(name or ''))
    if not clean:
        return False
    if _is_hotel_group(clean):
        return True
    try:
        for e in _selected_entries('hls'):
            if clean in (e['group'], e['key']) \
                    or clean in _legacy_groups_of(e):
                return True
        _, hls_nodes = collect_nodes()
        for n in hls_nodes:
            if clean in (n.get('group'), re.sub(r'\s+', '', n['name']),
                         group_key(n['name'])):
                return True
        for info in parse_config(CONFIG_FILE):
            if info.get('type', '').lower() == 'hls':
                name2 = info.get('name', '')
                if clean in (re.sub(r'\s+', '', name2), group_key(name2)):
                    return True
    except Exception:
        pass
    return False


def _play_no_selected(t, group):
    return Response(
        f'<html><body style="font-family:sans-serif;text-align:center;padding:60px;'
        f'background:#f0f2f0;color:#333">'
        f'<h2 style="color:#e74c3c">未选择 [{_html_escape(group)}] {t.upper()} 节点</h2>'
        f'<p>请先访问 <a style="color:#20a53a" href="/panel">面板</a> 选择节点</p>'
        f'</body></html>',
        status=503, content_type='text/html; charset=utf-8')


def _play_not_found(kind, ident, example):
    return Response(
        f'<html><body style="font-family:sans-serif;text-align:center;padding:60px;'
        f'background:#f0f2f0;color:#333">'
        f'<h2 style="color:#e74c3c">未找到{kind} [{_html_escape(ident)}] 所属分组</h2>'
        f'<p>无分组地址反查不到分组，请改用带分组地址，如 '
        f'<code>{_html_escape(example)}</code></p>'
        f'</body></html>',
        status=404, content_type='text/html; charset=utf-8')


def _selected_or_auto(t, group):
    server = get_selected_group(t, group)
    if not server:
        auto_select_missing()
        server = get_selected_group(t, group)
    return server


@play_bp.route('/udp/<path:rest>')
def proxy_udp(rest):
    """UDP 播放：/udp/<组播ID:端口> 无分组反查，/udp/<分组>/<组播ID> 旧地址兼容。"""
    rest = (rest or '').lstrip('/')
    qs = request.query_string.decode('utf-8', 'ignore')
    if _CID_RE.match(rest):
        channel_id = rest
        group = resolve_udp_group(channel_id)
        if not group:
            logger.info('[play] 无分组组播 %s 反查不到分组，404', channel_id)
            return _play_not_found('组播ID', channel_id,
                                   f'/udp/<分组>/{channel_id}')
    elif '/' in rest:
        group, channel_id = rest.split('/', 1)
        channel_id = channel_id.lstrip('/')
    else:
        return _play_not_found('组播ID', rest, f'/udp/<分组>/{rest}')
    server = _selected_or_auto('udp', group)
    if not server:
        return _play_no_selected('udp', group)
    upstream = f'http://{server}/udp/{channel_id}'
    if qs:
        upstream += '?' + qs
    print(f'[{datetime.now().strftime("%H:%M:%S")}] [{group}] UDP 302 -> {upstream}')
    return redirect(upstream, code=302)


@play_bp.route('/hls/<path:rest>')
def proxy_hls(rest):
    """HLS 播放：/hls/<频道路径...> 无分组反查指纹组，
    /hls/<分组>/<频道路径> 旧地址兼容；鉴权参数原样透传。"""
    rest = (rest or '').lstrip('/')
    qs = request.query_string.decode('utf-8', 'ignore')
    first, sep, remainder = rest.partition('/')
    if sep and remainder and _known_hls_group(first):
        group, channel_id = first, remainder.lstrip('/')
    else:
        channel_id = rest
        group = resolve_hotel_group(channel_id + (('?' + qs) if qs else ''))
        if not group:
            logger.info('[play] 无分组酒店路径 %s 反查不到指纹组，404',
                        channel_id)
            return _play_not_found('酒店频道路径', channel_id,
                                   f'/hls/<酒店组>/{channel_id}')
    server = _selected_or_auto('hls', group)
    if not server:
        return _play_no_selected('hls', group)
    upstream = f'http://{server}/{channel_id}'
    if qs:
        upstream += '?' + qs
    print(f'[{datetime.now().strftime("%H:%M:%S")}] [{group}] HLS 302 -> {upstream}')
    return redirect(upstream, code=302)


# ═══════════════════════════════════════════════════════
#  HTML 模板
# ═══════════════════════════════════════════════════════

# 统一页面外壳（含顶部导航）
LAYOUT = r'''
<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>{{ title }} - Quake360</title>
<style>
:root{--bg:#f0f2f0;--card:#ffffff;--border:#e3e8e3;--text:#333333;
--dim:#888888;--accent:#20a53a;--accent2:#20a53a;--danger:#e74c3c;--warn:#e6a23c;}
[data-theme="light"]{--bg:#f0f2f0;--card:#ffffff;--border:#e3e8e3;--text:#333333;
--dim:#888888;--accent:#20a53a;--accent2:#20a53a;--danger:#e74c3c;--warn:#e6a23c;}
*{margin:0;padding:0;box-sizing:border-box}
body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;
background:var(--bg);color:var(--text);min-height:100vh}
main{min-height:calc(100vh - 52px)}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.4}}

/* ── 面板 Tab (UDP/HLS 切换) ── */
.tabs{display:flex;gap:6px;margin-bottom:14px;background:rgba(26,26,36,.6);
  border-radius:12px;padding:5px;border:1px solid var(--border)}
.tabs .tab{flex:1;text-align:center;padding:11px 8px;font-size:14px;cursor:pointer;
  border-radius:8px;transition:.2s ease;color:var(--dim);border:none;background:transparent;
  font-weight:500;letter-spacing:.5px}
.tabs .tab:hover{color:var(--text);background:rgba(32,165,58,.08)}
.tabs .tab.active{background:linear-gradient(135deg,var(--accent) 0%,#1a8a30 100%);
  color:#fff !important;font-weight:600;box-shadow:0 4px 14px rgba(32,165,58,.45)}
.tabs .tab .cnt{opacity:.75;font-size:12px;margin-left:3px;font-weight:400}
.tabs .tab.active .cnt{opacity:.9}

/* ── 子分组 (全部 / 各分组) ── */
.subtabs-wrap{overflow-x:auto;white-space:nowrap;margin-bottom:14px;padding:2px 0}
.subtabs{display:inline-flex;gap:8px;padding:2px 0}
.subtab{font-size:12px;padding:6px 16px;border-radius:16px;cursor:pointer;
  border:1px solid var(--border);background:var(--card);color:var(--dim);transition:.2s;
  font-weight:500}
.subtab:hover{color:var(--text);border-color:#3a3a4a;background:#1f1f2a}
.subtab.active{background:linear-gradient(135deg,var(--accent) 0%,#1a8a30 100%);
  color:#fff !important;border-color:transparent;font-weight:600;box-shadow:0 2px 8px rgba(32,165,58,.35)}
.subtab.has-sel{border-color:#20a53a;color:#20a53a;background:rgba(32,165,58,.08)}
.subtab.has-sel:hover{background:rgba(32,165,58,.15)}
.subtab.has-sel.active{background:linear-gradient(135deg,#20a53a 0%,#1a8a30 100%);
  color:#fff !important;border-color:transparent;box-shadow:0 2px 10px rgba(32,165,58,.4)}
.subtab .cnt2{opacity:.75;margin-left:4px;font-weight:400}
.subtab.active .cnt2,.subtab.has-sel.active .cnt2{opacity:.9}

/* ── 节点卡片 (选择 / 已选 / hover) ── */
.nc{background:var(--card);border:1px solid var(--border);border-radius:12px;
  padding:14px 16px;margin-bottom:10px;display:flex;align-items:center;gap:14px;
  cursor:pointer;transition:.2s ease;position:relative}
.nc:hover{border-color:var(--accent);background:linear-gradient(135deg,rgba(32,165,58,.06) 0%,rgba(32,165,58,.02) 100%);
  transform:translateX(2px);box-shadow:-2px 0 0 0 var(--accent)}
.nc.sel{border-color:#20a53a;background:linear-gradient(135deg,rgba(32,165,58,.08) 0%,rgba(32,165,58,.02) 100%);
  box-shadow:0 0 0 1px rgba(32,165,58,.4) inset,-2px 0 0 0 #20a53a}
.nc.sel::before{content:'';position:absolute;left:0;top:0;bottom:0;width:3px;
  background:linear-gradient(180deg,#20a53a 0%,#1a8a30 100%);border-radius:12px 0 0 12px}
.nc .ni{flex:1;min-width:0}
.nc .name{font-size:14px;font-weight:600;color:var(--text);letter-spacing:.3px}
.nc .ip{font-size:13px;color:#20a53a;font-family:'Cascadia Code','Consolas',monospace;margin-top:5px;letter-spacing:.5px;font-weight:500}
.nc .extra{font-size:12px;color:#888;margin-top:4px;font-family:monospace;font-weight:500}
[data-theme="light"] .nc .ip{color:#20a53a}
[data-theme="light"] .nc .extra{color:#1a8a30}
.nc.sel .name{color:#20a53a}

/* ── pick 按钮 (选择 / 已选) ── */
.nc .pick{padding:7px 20px;border-radius:8px;font-size:12px;cursor:pointer;
  transition:.2s ease;flex-shrink:0;font-weight:600;letter-spacing:1px;min-width:60px;text-align:center;
  border:1px solid var(--accent);background:transparent;color:var(--accent)}
.nc:hover .pick{background:rgba(32,165,58,.15);transform:scale(1.05)}
.nc.sel .pick{background:linear-gradient(135deg,#20a53a 0%,#1a8a30 100%);
  color:#fff !important;border-color:transparent;font-weight:700;
  box-shadow:0 2px 10px rgba(32,165,58,.4);text-shadow:0 1px 2px rgba(0,0,0,.2)}
.nc.sel:hover .pick{transform:scale(1.05);box-shadow:0 4px 14px rgba(32,165,58,.55)}
[data-theme="light"] .nc{background:#fff;border-color:#e5e7eb}
[data-theme="light"] .nc .name{color:var(--text)}
[data-theme="light"] .nc.sel .name{color:#1a8a30}
[data-theme="light"] .nc .pick{border-color:#20a53a;color:#20a53a}
[data-theme="light"] .nc:hover .pick{background:rgba(32,165,58,.1)}
[data-theme="light"] .nc.sel .pick{background:linear-gradient(135deg,#1a8a30 0%,#059669 100%)}
[data-theme="light"] .tabs{background:#f3f4f6;border-color:#e5e7eb}
[data-theme="light"] .tabs .tab{color:#6b7280}
[data-theme="light"] .tabs .tab:hover{color:var(--text);background:rgba(32,165,58,.06)}
[data-theme="light"] .subtab{background:#fff;border-color:#e5e7eb;color:#6b7280}
[data-theme="light"] .subtab:hover{border-color:#20a53a;color:#20a53a}
[data-theme="light"] .subtab.active{background:linear-gradient(135deg,#20a53a 0%,#1a8a30 100%);color:#fff;border-color:transparent}
/* ── 手机端：分组卡片按钮组换行到卡片内，不溢出 ── */
.bar{box-sizing:border-box;max-width:100%;overflow:hidden}
.bar-top{flex-wrap:wrap}
.bar-top .gname{white-space:normal!important;word-break:break-all;min-width:0}
.bar-top .gip{word-break:break-all}
.bar-top .gbtns{flex-wrap:wrap;max-width:100%}
.bar-top .gbtns .gbtn{white-space:nowrap}
.bar-url{word-break:break-all}
@media(max-width:560px){
  .ct{padding:12px 10px 32px!important}
  .bar{padding:10px 12px!important}
  .bar-top{gap:6px!important}
  .bar-top .gname{flex:1 1 auto;font-size:13px}
  .bar-top .gip{flex:1 1 100%;order:3;padding-left:18px;white-space:normal!important;overflow:visible!important;text-overflow:clip!important}
  .bar-top .gbtns{flex:1 1 100%;order:4;flex-shrink:1!important;gap:6px!important;padding-left:18px;box-sizing:border-box}
  .bar-top .gbtns .gbtn{flex:0 1 auto;padding:6px 12px}
  .bar-url{padding-left:18px!important}
  .nc{flex-wrap:wrap;gap:8px;padding:12px}
  .nc .ni{flex:1 1 55%}
  .nc .name,.nc .ip,.nc .extra{word-break:break-all}
  .nc .pick{padding:6px 14px;min-width:0}
  .speed-bar{flex-wrap:wrap}
}
</style>
</head>
<body>
{{ nav|safe }}
<main>
{{ body|safe }}
</main>
<script>
(function(){
  var t = localStorage.getItem('theme') || 'light';
  document.documentElement.setAttribute('data-theme', t);
  var btn = document.getElementById('theme-toggle');
  if(btn) btn.textContent = t==='light'?'☀️':'🌙';
  window.toggleTheme = function(){
    var cur = document.documentElement.getAttribute('data-theme') || 'dark';
    var nxt = cur==='dark'?'light':'dark';
    document.documentElement.setAttribute('data-theme', nxt);
    localStorage.setItem('theme', nxt);
    if(btn) btn.textContent = nxt==='light'?'☀️':'🌙';
  };
})();
</script>
</body>
</html>
'''

DASHBOARD_HTML = r'''
<div class="db" style="max-width:960px;margin:0 auto;padding:24px 16px 40px">
  <h2 style="font-size:20px;color:var(--text);margin-bottom:4px">系统概览</h2>
  <p style="font-size:12px;color:var(--dim);margin-bottom:20px">IPTV 节点管理系统 · 代理地址前缀 http://{{ host }}</p>

  <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:14px">
    <div class="stat"><div class="num" style="color:var(--accent)">{{ udp_total }}</div><div class="lbl">UDP 节点总数</div></div>
    <div class="stat"><div class="num" style="color:var(--accent)">{{ hls_total }}</div><div class="lbl">HLS 节点总数</div></div>
    <div class="stat"><div class="num" style="color:var(--accent2)">{{ udp_sel }}</div><div class="lbl">UDP 已选分组</div></div>
    <div class="stat"><div class="num" style="color:var(--accent2)">{{ hls_sel }}</div><div class="lbl">HLS 已选分组</div></div>
  </div>

  <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:14px;margin-top:14px">
    <div class="stat wide">
      <div class="lbl">扫描器状态</div>
      <div class="val">{% if scanner_on %}✅ 已启用（每 {{ scan_interval }} 分钟）{% else %}⛔ 已禁用{% endif %}</div>
    </div>
    <div class="stat wide">
      <div class="lbl">扫描日志</div>
      <div class="val">{% if log_exists %}📄 {{ "%.1f"|format(log_size/1024) }} KB{% else %}📭 暂无日志{% endif %}</div>
    </div>
  </div>

</div>
<style>
.stat{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:18px 20px}
.stat.wide{padding:14px 18px}
.stat .num{font-size:30px;font-weight:700;line-height:1.1}
.stat .lbl{font-size:12px;color:var(--dim);margin-top:6px}
.stat .val{font-size:14px;color:var(--text);margin-top:4px}
</style>
'''


TASKS_HTML = r'''
  <div class="container" style="max-width:900px;margin:0 auto;padding:24px 16px 40px">
  <h1 style="font-size:22px;color:var(--text);margin-bottom:18px">📡 扫描任务管理</h1>
  {% if msg %}
  <p class="msg {{ 'msg-success' if msg_type=='success' else 'msg-error' }}">{{ msg }}</p>
  {% endif %}
  <!-- 扫描任务管理 -->
  <div class="card" style="background:var(--card);border:1px solid var(--border);border-radius:14px;padding:22px;margin-bottom:22px">
    <div style="display:flex;align-items:center;margin-bottom:14px">
      <h2 style="font-size:16px;color:var(--text)">📡 扫描任务管理 <span style="font-size:12px;color:var(--dim)">（共 <span id="task-total">{{ tasks_json|length }}</span> 个）</span></h2>
      <span style="flex:1"></span>
      <button class="btn btn-primary" type="button" onclick="openAdd()">➕ 新增任务</button>
    </div>
    <div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-bottom:14px">
      <span style="font-size:12px;color:var(--dim)">筛选:</span>
      <select id="filter-type" class="filter-sel" onchange="renderTasks()">
        <option value="all">全部类型</option>
        <option value="udp">UDP 组播</option>
        <option value="hls">HLS 酒店</option>
      </select>
      <select id="filter-status" class="filter-sel" onchange="renderTasks()">
        <option value="all">全部状态</option>
        <option value="on">启用</option>
        <option value="off">禁用</option>
      </select>
      <span style="font-size:12px;color:var(--dim);margin-left:auto">显示 <b id="task-shown" style="color:#20a53a">{{ tasks_json|length }}</b> 个</span>
    </div>
    <div id="task-list"></div>
  </div>
</div>
<!-- 任务编辑弹窗 -->
<div id="modal" style="display:none;position:fixed;inset:0;background:rgba(0,0,0,.6);z-index:200;align-items:center;justify-content:center;padding:16px">
  <div style="background:var(--card);border:1px solid var(--border);border-radius:14px;padding:22px;width:100%;max-width:460px;max-height:90vh;overflow-y:auto">
    <h3 id="modal-title" style="font-size:17px;color:var(--text);margin-bottom:16px">新增任务</h3>
    <form id="task-form" method="post" action="/config?tab=tasks">
      <input type="hidden" name="action" value="save_task">
      <input type="hidden" name="task_index" id="task_index" value="">
      <label class="fld" id="lbl-task-no">Task 序号
        <input type="text" id="f_task_no" name="task_no" placeholder="留空自动递增（如 3 可补上被删的 Task3）">
        <span style="font-size:11px;color:var(--dim)">留空则按最大序号+1自动分配，填写可补上被删除的序号</span>
      </label>
      <label class="fld">任务名称
        <input type="text" id="f_name" name="name" placeholder="如 广东广州电信" required>
      </label>
      <!-- 智能地址解析 -->
      <div style="background:#fff;border:1px solid rgba(32,165,58,.35);border-radius:10px;padding:12px 14px;margin-bottom:14px">
        <div style="display:flex;align-items:center;gap:6px;margin-bottom:8px">
          <span style="font-size:14px">🪄 智能地址解析</span>
          <span style="font-size:11px;color:var(--dim);margin-left:auto">粘贴地址自动识别填入</span>
        </div>
        <textarea id="f_parse" placeholder="粘贴组播/HLS地址，如：&#10;组播：http://14.19.178.43:4022/udp/239.77.0.129:5146&#10;酒店HLS：http://58.255.201.70:10443/tsfile/live/1003_1.m3u8?key=txiptv" style="width:100%;min-height:62px;background:var(--bg);border:1px solid var(--border);border-radius:8px;color:var(--text);font-size:13px;font-family:monospace;padding:8px 10px;outline:none;resize:vertical;line-height:1.5"></textarea>
        <div style="display:flex;gap:8px;margin-top:8px">
          <button type="button" class="btn btn-primary" style="flex:1" onclick="smartParse()">⚡ 一键识别并填入</button>
          <button type="button" class="btn" style="border:1px solid var(--border);background:transparent;color:var(--dim)" onclick="document.getElementById('f_parse').value=''">清空</button>
        </div>
      </div>
      <label class="fld">任务类型
        <div style="display:flex;gap:10px;margin-top:6px">
          <label style="flex:1"><input type="radio" name="type" value="udp" onchange="toggleType()" checked> UDP 组播</label>
          <label style="flex:1"><input type="radio" name="type" value="hls" onchange="toggleType()"> HLS 直播</label>
        </div>
      </label>
      <div id="udp-fields">
        <label class="fld">服务器 IP
          <input type="text" id="f_ip" name="ip" placeholder="如 113.101.245.14" oninput="onIpInput()">
        </label>
        <label class="fld">组播地址
          <input type="text" id="f_multicast" name="multicast" placeholder="如 239.77.0.112:5146">
        </label>
      </div>
      <div id="hls-fields" style="display:none">
        <label class="fld">服务器 IP
          <input type="text" id="f_base_ip" name="base_ip" placeholder="如 222.89.96.36" oninput="onIpInput()">
        </label>
        <label class="fld">路径 (path)
          <input type="text" id="f_path" name="path" placeholder="如 /hls/2/index.m3u8">
        </label>
      </div>
      <label class="fld">端口 (port)
        <input type="text" id="f_port" name="port" placeholder="如 9988" required>
      </label>
      <div class="cseg-wrap">
        <label class="fld">C 段范围 <span style="font-size:11px;color:var(--dim)">— 基于服务器 IP 的 C 段，输入偏移量自动计算起止</span>
          <div style="display:flex;gap:12px;align-items:flex-end">
            <div style="flex:1">
              <span style="font-size:12px;color:var(--dim)">起始 C 段 (start_c)</span>
              <input type="text" id="f_start_c" name="start_c" placeholder="自动计算" readonly style="background:rgba(32,165,58,.06);border-color:rgba(32,165,58,.25);color:#4ade80;font-weight:600;margin-top:4px">
            </div>
            <div class="stepper">
              <span style="font-size:12px;color:var(--dim);text-align:center;display:block">偏移 ±N</span>
              <div class="stepper-box">
                <button type="button" onclick="adjustRange(-1)" title="减少">−</button>
                <input type="text" id="f_range" value="5" inputmode="numeric" oninput="recalcRange()">
                <button type="button" onclick="adjustRange(1)" title="增加">+</button>
              </div>
            </div>
            <div style="flex:1">
              <span style="font-size:12px;color:var(--dim)">结束 C 段 (end_c)</span>
              <input type="text" id="f_end_c" name="end_c" placeholder="自动计算" readonly style="background:rgba(32,165,58,.06);border-color:rgba(32,165,58,.25);color:#4ade80;font-weight:600;margin-top:4px">
            </div>
          </div>
          <div id="cseg-info" style="font-size:11px;color:var(--dim);margin-top:6px">服务器 IP C 段: <b id="baseC-disp" style="color:#4ade80;font-family:monospace">--</b> &nbsp;|&nbsp; 范围: ±<b id="range-disp" style="color:#4ade80;font-family:monospace">5</b> &nbsp;|&nbsp; 结果: <b id="range-res" style="color:#4ade80;font-family:monospace">-- ~ --</b></div>
        </label>
      </div>
      <label class="fld" style="flex-direction:row;align-items:center;gap:8px">
        <input type="checkbox" id="f_enabled" name="enabled" checked style="width:auto"> 启用此任务
      </label>
      <div class="modal-btns">
        <button type="button" class="btn" onclick="closeModal()" style="border:1px solid var(--border);background:transparent;color:var(--dim)">取消</button>
        <button type="submit" class="btn btn-primary">保存</button>
      </div>
    </form>
  </div>
</div>
<!-- 删除用隐藏表单 -->
<form id="del-form" method="post" action="/config?tab=tasks" style="display:none">
  <input type="hidden" name="action" value="delete_task">
  <input type="hidden" name="task_index" id="del_index">
</form>
<style>
input[type=password], input[type=text]{width:100%;padding:11px 14px;border-radius:10px;border:1px solid var(--border);
background:var(--bg);color:var(--text);font-size:14px;outline:none;margin-bottom:4px}
input[type=text]:focus,input[type=password]:focus{border-color:var(--accent)}
.fld{display:flex;flex-direction:column;font-size:13px;color:var(--dim);margin-bottom:14px}
.btn{padding:9px 22px;border-radius:10px;border:none;font-size:14px;cursor:pointer;font-weight:600;transition:all .2s}
.btn-primary{background:var(--accent);color:#fff}
.btn-primary:hover{background:#1a8a30}
.btn-group{margin-top:14px}
.modal-btns{display:flex;gap:10px;justify-content:flex-end;margin-top:18px}
.msg{font-size:14px;margin-bottom:16px;padding:10px 16px;border-radius:8px}
.msg-success{background:#064e3b;color:#6ee7b7}
.msg-error{background:#7f1d1d;color:#fca5a5}
.hint{font-size:12px;color:var(--warn);margin-top:10px}
.stepper{display:flex;flex-direction:column;gap:4px;align-items:center}
.stepper-box{display:flex;align-items:center;border:1px solid var(--warn);border-radius:8px;overflow:hidden;background:rgba(245,158,11,.06);height:40px}
.stepper-box button{width:30px;height:100%;background:transparent;border:none;color:var(--warn);font-size:16px;font-weight:700;cursor:pointer;line-height:1;transition:.15s}
.stepper-box button:hover{background:rgba(245,158,11,.18)}
.stepper-box button:active{background:rgba(245,158,11,.3)}
.stepper-box input{width:42px;text-align:center;background:transparent;border:none;color:var(--warn);font-size:14px;font-weight:700;font-family:monospace;outline:none;min-width:0}
.stepper-box input::-webkit-inner-spin-button,.stepper-box input::-webkit-outer-spin-button{-webkit-appearance:none;margin:0}
.task-item{display:flex;align-items:center;gap:12px;background:var(--bg);border:1px solid var(--border);
border-radius:10px;padding:12px 14px;margin-bottom:8px}
.task-item .tmain{flex:1;min-width:0}
.task-item .tname{font-size:14px;font-weight:600;color:var(--text)}
[data-theme="light"] .task-item .tname{color:var(--text)}
.task-item .tmeta{font-size:12.5px;font-family:'Cascadia Code','Consolas',monospace;margin-top:4px;word-break:break-all;line-height:1.7}
.task-item .tmeta .m-ip{color:#20a53a;font-weight:500}
.task-item .tmeta .m-extra{color:#888;font-weight:500}
.task-item .tmeta .m-range{color:#fbbf24;font-weight:600}
[data-theme="light"] .task-item .tmeta .m-ip{color:#20a53a}
[data-theme="light"] .task-item .tmeta .m-extra{color:#1a8a30}
[data-theme="light"] .task-item .tmeta .m-range{color:#d97706}
.badge{font-size:11px;padding:2px 8px;border-radius:6px;font-weight:600}
.badge-udp{background:rgba(32,165,58,.15);color:#20a53a}
.badge-hls{background:rgba(32,165,58,.15);color:#4ade80}
.badge-on{background:rgba(32,165,58,.15);color:#4ade80}
.badge-off{background:rgba(239,68,68,.15);color:#f87171}
.task-idx{font-size:14px;padding:2px 9px;border-radius:6px;font-weight:700;background:rgba(32,165,58,.22);color:#c4b5fd;margin-right:6px;vertical-align:middle}
.task-btns{display:flex;gap:6px;flex-shrink:0}
.tbtn{font-size:12px;padding:5px 12px;border-radius:6px;border:1px solid var(--border);background:transparent;color:var(--dim);cursor:pointer;transition:.15s}
.tbtn:hover{border-color:var(--accent);color:var(--accent)}
.tbtn.del{background:#fff;border-color:var(--danger);color:var(--danger)}
.tbtn.del:hover{background:var(--danger);border-color:var(--danger);color:#fff}
.empty{padding:24px;text-align:center;color:var(--dim);font-size:13px;background:var(--bg);border:1px dashed var(--border);border-radius:10px}
.filter-sel{padding:7px 12px;border-radius:8px;border:1px solid var(--border);background:var(--bg);color:var(--text);font-size:13px;outline:none;cursor:pointer;margin-bottom:0;transition:border-color .2s}
.filter-sel:focus{border-color:var(--accent)}
.filter-sel:hover{border-color:#444}
[data-theme="light"] .filter-sel{background:#fff;border-color:#d1d5db;color:var(--text)}
[data-theme="light"] .task-item{background:#fff;border-color:#e5e7eb}
[data-theme="light"] .empty{background:#f9fafb;border-color:#e5e7eb}
[data-theme="light"] input[type=text],[data-theme="light"] input[type=password]{background:#fff;border-color:#d1d5db;color:var(--text)}
[data-theme="light"] .stepper-box{border-color:#d97706;background:rgba(217,119,6,.06)}
[data-theme="light"] textarea{background:#fff;border-color:#d1d5db;color:var(--text)}
</style>
<script>
var tasksJson = {{ tasks_json|tojson|safe }};
var prefill = {% if task_form %}{{ task_form|tojson|safe }}{% else %}null{% endif %};

function renderTasks(){
  var box = document.getElementById('task-list');
  var fType = document.getElementById('filter-type') ? document.getElementById('filter-type').value : 'all';
  var fStatus = document.getElementById('filter-status') ? document.getElementById('filter-status').value : 'all';
  var list = [];
  for(var i=0;i<tasksJson.length;i++){
    var tr = tasksJson[i];
    if(fType!=='all' && (tr.type||'udp')!==fType) continue;
    if(fStatus!=='all'){
      var on0 = (tr.enabled||'yes')==='yes';
      if(fStatus==='on' && !on0) continue;
      if(fStatus==='off' && on0) continue;
    }
    list.push(tr);
  }
  if(!tasksJson.length){
    box.innerHTML = '<div class="empty">暂无任务，点击右上角「➕ 新增任务」添加</div>';
    return;
  }
  if(!list.length){
    box.innerHTML = '<div class="empty">没有符合筛选条件的任务</div>';
    return;
  }
  var h = '';
  for(var i=0;i<list.length;i++){
    var t = list[i];
    var isUdp = (t.type||'udp')==='udp';
    var server = isUdp ? (t.ip||'') : (t.base_ip||'');
    var extra = isUdp ? ('组播: '+(t.multicast||'-')) : ('路径: '+(t.path||'-'));
    var range = (t.start_c||'?')+' - '+(t.end_c||'?');
    var on = (t.enabled||'yes')==='yes';
    h += '<div class="task-item">';
    h += '<div class="tmain"><div class="tname"><span class="task-idx">'+t.index+'</span> '+taskEsc(t.name)+' ';
    h += '<span class="badge '+(isUdp?'badge-udp':'badge-hls')+'">'+(isUdp?'UDP':'HLS')+'</span> ';
    h += '<span class="badge '+(on?'badge-on':'badge-off')+'">'+(on?'启用':'禁用')+'</span></div>';
    h += '<div class="tmeta"><span class="m-ip">'+taskEsc(server)+':'+taskEsc(t.port||'')+'</span> &nbsp;|&nbsp; <span class="m-range">C段 '+taskEsc(range)+'</span> &nbsp;|&nbsp; <span class="m-extra">'+taskEsc(extra)+'</span></div></div>';
    h += '<div class="task-btns">';
    h += '<button class="tbtn" onclick="openEdit('+t.index+')">编辑</button>';
    h += '<button class="tbtn del" onclick="deleteTask('+t.index+')">删除</button>';
    h += '</div></div>';
  }
  box.innerHTML = h;
  var shown = document.getElementById('task-shown');
  if(shown) shown.textContent = list.length;
}

function taskEsc(s){ s = s==null?'':String(s); return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;'); }

function openAdd(){
  document.getElementById('task-form').reset();
  document.getElementById('task_index').value = '';
  document.getElementById('f_task_no').value = '';
  document.getElementById('f_task_no').disabled = false;
  document.getElementById('f_task_no').placeholder = '留空自动递增（如 3 可补上被删的 Task3）';
  document.getElementById('lbl-task-no').style.display = '';
  document.getElementById('modal-title').textContent = '新增任务';
  document.querySelector('input[name=type][value=udp]').checked = true;
  document.getElementById('f_enabled').checked = true;
  baseC = null;
  autoFilledName = '';
  lastFetchedIp = '';
  document.getElementById('f_range').value = '5';
  document.getElementById('f_start_c').value = '';
  document.getElementById('f_end_c').value = '';
  updateCInfo();
  toggleType();
  document.getElementById('modal').style.display = 'flex';
}
function openEdit(idx){
  var t = null;
  for(var i=0;i<tasksJson.length;i++){ if(tasksJson[i].index===idx){ t=tasksJson[i]; break; } }
  if(!t) return;
  document.getElementById('task_index').value = idx;
  document.getElementById('modal-title').textContent = '编辑任务 #'+idx;
  document.getElementById('f_task_no').value = idx;
  document.getElementById('f_task_no').disabled = true;
  document.getElementById('f_task_no').placeholder = '编辑时序号不可修改';
  document.getElementById('lbl-task-no').style.display = '';
  document.getElementById('f_name').value = t.name||'';
  autoFilledName = '';
  lastFetchedIp = '';
  document.querySelector('input[name=type][value='+(t.type||'udp')+']').checked = true;
  document.getElementById('f_port').value = t.port||'';
  document.getElementById('f_ip').value = t.ip||'';
  document.getElementById('f_base_ip').value = t.base_ip||'';
  document.getElementById('f_multicast').value = t.multicast||'';
  document.getElementById('f_path').value = t.path||'';
  document.getElementById('f_enabled').checked = (t.enabled||'yes')==='yes';
  // 由已存的 start_c/end_c 反推基准 C 段与偏移，保证信息行显示一致
  var sc = parseInt(t.start_c,10), ec = parseInt(t.end_c,10);
  if(!isNaN(sc) && !isNaN(ec)){
    var diff = ec - sc;
    var r = Math.max(0, Math.round(diff/2));
    baseC = sc + r;
    document.getElementById('f_range').value = r;
  } else {
    baseC = null;
    document.getElementById('f_range').value = '5';
  }
  document.getElementById('f_start_c').value = t.start_c||'';
  document.getElementById('f_end_c').value = t.end_c||'';
  updateCInfo();
  toggleType();
  document.getElementById('modal').style.display = 'flex';
}
function toggleType(){
  var t = document.querySelector('input[name=type]:checked').value;
  document.getElementById('udp-fields').style.display = (t==='udp')?'block':'none';
  document.getElementById('hls-fields').style.display = (t==='hls')?'block':'none';
  onIpInput();
}

// ═══ 智能地址解析 ═══
var baseC = null;
var autoFilledName = '';   // 最近一次自动填入的任务名称（用于判断是否需要覆盖用户手动修改）
var lastFetchedIp = '';    // 已请求过归属地的 IP，避免重复请求

function getActiveIpId(){
  var t = document.querySelector('input[name=type]:checked').value;
  return t==='udp' ? 'f_ip' : 'f_base_ip';
}
function onIpInput(){
  var ip = document.getElementById(getActiveIpId()).value.trim();
  var m = ip.match(/^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if(m){
    if(baseC === null){
      setBaseC(parseInt(m[3],10));   // 仅未设定基准时跟随服务器 IP 的 C 段
    }
    fetchIpName(ip);                  // 自动获取归属地+运营商填入任务名称
  }
}
function fetchIpName(ip){
  if(!ip || ip === lastFetchedIp) return;
  lastFetchedIp = ip;
  fetch('/ipscan/api/ip_info?ip=' + encodeURIComponent(ip))
    .then(function(r){ return r.json(); })
    .then(function(d){
      if(d && d.ok && d.name){
        var cur = document.getElementById('f_name').value.trim();
        // 仅当名称仍为空，或仍是上一次自动填入的值时才覆盖（保留用户手动修改）
        if(cur === '' || cur === autoFilledName){
          document.getElementById('f_name').value = d.name;
          autoFilledName = d.name;
        }
      }
    })
    .catch(function(){ /* 查询失败静默忽略，不影响其它填写 */ });
}
function setBaseC(c){ if(isNaN(c)) return; baseC = c; recalcRange(); }
function updateCInfo(){
  document.getElementById('baseC-disp').textContent = (baseC===null?'--':baseC);
  var r = parseInt(document.getElementById('f_range').value,10); if(isNaN(r)) r=0;
  document.getElementById('range-disp').textContent = r;
  if(baseC===null){ document.getElementById('range-res').textContent = '-- ~ --'; return; }
  var s = Math.max(0, baseC - r), e = Math.min(255, baseC + r);
  document.getElementById('range-res').textContent = s+' ~ '+e;
}
function recalcRange(){
  var r = parseInt(document.getElementById('f_range').value,10);
  if(isNaN(r)||r<0) r=0; if(r>255) r=255;
  if(baseC === null){ updateCInfo(); return; }
  document.getElementById('f_start_c').value = Math.max(0, baseC - r);
  document.getElementById('f_end_c').value = Math.min(255, baseC + r);
  updateCInfo();
}
function adjustRange(d){
  var el = document.getElementById('f_range');
  var v = parseInt(el.value,10); if(isNaN(v)) v=0;
  v = Math.max(0, Math.min(255, v + d));
  el.value = v;
  if(baseC === null){
    var sc = parseInt(document.getElementById('f_start_c').value,10);
    baseC = isNaN(sc) ? 0 : sc;
  }
  recalcRange();
}
function smartParse(){
  var raw = document.getElementById('f_parse').value.trim();
  if(!raw){ alert('请先粘贴地址内容'); return; }
  // 清洗：把被换行截断的 URL 重新拼成完整的一行
  var cleaned = raw.replace(/(\r\n|\r|\n)/g,' ');
  cleaned = cleaned.replace(/\s+(https?:)/gi,'\n$1');
  var lines = cleaned.split('\n').map(function(l){ return l.trim().replace(/\s+/g,''); });
  var res = null;
  for(var i=0;i<lines.length;i++){
    var m = lines[i].match(/https?:\/\/([\d.]+):(\d+)\/udp\/([\d.]+):(\d+)/i);
    if(m){ res = {type:'udp', ip:m[1], port:m[2], multicast:m[3]+':'+m[4], baseC:parseInt(m[1].split('.')[2],10)}; break; }
  }
  if(!res){
    for(var j=0;j<lines.length;j++){
      var m2 = lines[j].match(/https?:\/\/([\d.]+):(\d+)(\/.*)/i);
      if(m2){ res = {type:'hls', ip:m2[1], port:m2[2], path:m2[3], baseC:parseInt(m2[1].split('.')[2],10)}; break; }
    }
  }
  if(!res){ alert('未能识别地址，请检查格式（需含 IP:端口，以及 /udp/ 或路径）'); return; }
  // 填充表单
  document.querySelector('input[name=type][value='+res.type+']').checked = true;
  toggleType();
  if(res.type==='udp'){
    document.getElementById('f_ip').value = res.ip;
    document.getElementById('f_multicast').value = res.multicast;
  } else {
    document.getElementById('f_base_ip').value = res.ip;
    document.getElementById('f_path').value = res.path;
  }
  document.getElementById('f_port').value = res.port;
  baseC = res.baseC;
  recalcRange();
  fetchIpName(res.ip);   // 解析后自动命名任务名称（归属地+运营商）
}
function closeModal(){ document.getElementById('modal').style.display = 'none'; }
function deleteTask(idx){
  if(!confirm('确定删除任务 #'+idx+'？\n删除后该任务对应的节点文件将不再显示（文件不会自动删除）。')) return;
  document.getElementById('del_index').value = idx;
  document.getElementById('del-form').submit();
}
document.getElementById('modal').addEventListener('click', function(e){
  if(e.target === this) closeModal();
});

// 校验失败回显
if(prefill){
  document.getElementById('task_index').value = prefill.task_index||'';
  document.getElementById('modal-title').textContent = prefill.task_index ? ('编辑任务 #'+prefill.task_index) : '新增任务';
  document.getElementById('f_task_no').value = prefill.task_no||'';
  document.getElementById('f_task_no').disabled = !!prefill.task_index;
  document.getElementById('f_name').value = prefill.name||'';
  document.querySelector('input[name=type][value='+(prefill.type||'udp')+']').checked = true;
  document.getElementById('f_port').value = prefill.port||'';
  document.getElementById('f_ip').value = prefill.ip||'';
  document.getElementById('f_base_ip').value = prefill.base_ip||'';
  document.getElementById('f_multicast').value = prefill.multicast||'';
  document.getElementById('f_path').value = prefill.path||'';
  var psc = parseInt(prefill.start_c,10), pec = parseInt(prefill.end_c,10);
  if(!isNaN(psc) && !isNaN(pec)){
    var pdiff = pec - psc;
    var pr = Math.max(0, Math.round(pdiff/2));
    baseC = psc + pr;
    document.getElementById('f_range').value = pr;
  } else {
    baseC = null;
    document.getElementById('f_range').value = '5';
  }
  document.getElementById('f_start_c').value = prefill.start_c||'';
  document.getElementById('f_end_c').value = prefill.end_c||'';
  document.getElementById('f_enabled').checked = (prefill.enabled||'yes')==='yes';
  updateCInfo();
  toggleType();
  document.getElementById('modal').style.display = 'flex';
}

renderTasks();
</script>
'''

LOG_HTML = r'''
<div class="scan-log-page">
<div class="top">
  <h1><span class="icon">📋</span>扫描日志</h1>
  <span class="info">{{ "%.1f"|format(log_size/1024) if log_size else 0 }} KB</span>
  <span class="info">{{ lines }} 行</span>
  <span class="spacer"></span>
  <div class="auto-row">
    <label class="auto-refresh"><input type="checkbox" id="auto" checked onchange="toggleAuto()"> 自动刷新</label>
    <button class="clear-log" onclick="clearLog()">清空日志</button>
    <button class="scan-now" id="scanNowBtn" onclick="triggerScan()">🔄 立即扫描</button>
    <button class="refresh" onclick="location.href='/logs?tab=scan'">刷新</button>
  </div>
</div>
<div class="log-wrap">
{% if log_text %}
{% for line in log_text.split('\n') %}
{% set cls = 'err' if 'ERROR' in line or 'CRITICAL' in line else ('warn' if 'WARNING' in line else 'info') %}
<div class="log-line {{ cls }}">{{ line }}</div>
{% endfor %}
{% else %}
<div class="empty"><span class="icon">📭</span>暂无日志</div>
{% endif %}
</div>
</div>
<style>
.scan-log-page{--bg:#f0f2f0;--card:#ffffff;--border:#e3e8e3;--text:#333333;--dim:#888888;--accent:#20a53a;--warn:#e6a23c;--err:#e74c3c;--ok:#20a53a}
.scan-log-page{font-family:'Consolas','Courier New',monospace;min-height:calc(100vh - 52px);overflow-x:hidden}
.scan-log-page .top{background:var(--card);border-bottom:1px solid var(--border);padding:10px 20px;display:flex;align-items:center;gap:14px}
.scan-log-page .top h1{font-size:15px;color:var(--text);white-space:nowrap;display:flex;align-items:center;gap:6px}
.scan-log-page .top .info{font-size:11px;color:var(--dim);white-space:nowrap}
.scan-log-page .top .spacer{flex:1;min-width:0}
.scan-log-page .top a,.top button{font-size:12px;padding:6px 16px;border-radius:6px;border:1px solid var(--border);background:transparent;color:var(--dim);cursor:pointer;text-decoration:none;transition:.15s;white-space:nowrap}
.scan-log-page .top a:hover,.top button:hover{border-color:var(--accent);color:var(--accent)}
.scan-log-page .top .refresh:hover{border-color:var(--ok);color:var(--ok)}
.scan-log-page .top .clear-log{background:#fff;border-color:var(--err);color:var(--err)}
.scan-log-page .top .clear-log:hover{background:var(--err);border-color:var(--err);color:#fff}
.scan-log-page .top .scan-now{font-size:12px;padding:6px 16px;border-radius:6px;border:1px solid rgba(32,165,58,.4);background:rgba(32,165,58,.08);color:var(--ok);cursor:pointer;transition:.15s;white-space:nowrap;font-weight:600}
.scan-log-page .top .scan-now:hover{border-color:var(--ok);background:rgba(32,165,58,.15);color:#fff}
.scan-log-page .top .scan-now:disabled{opacity:.5;cursor:not-allowed}
.scan-log-page .log-wrap{max-width:1200px;margin:0 auto;padding:12px 20px 40px}
.scan-log-page .log-line{font-size:13px;line-height:1.8;white-space:pre-wrap;word-break:break-all;padding:2px 8px;border-radius:3px;margin:1px 0;transition:background .1s}
.scan-log-page .log-line:hover{background:rgba(255,255,255,.03)}
.scan-log-page .log-line.info{color:var(--text)}
.scan-log-page .log-line.warn{color:var(--warn);background:rgba(234,179,8,.05)}
.scan-log-page .log-line.err{color:var(--err);background:rgba(239,68,68,.05)}
.scan-log-page .empty{text-align:center;padding:80px 20px;color:var(--dim);font-size:14px}
.scan-log-page .empty .icon{font-size:40px;display:block;margin-bottom:12px;opacity:.3}
@media(max-width:768px){
  .scan-log-page .top{flex-wrap:wrap;padding:10px 14px;gap:8px}
  .scan-log-page .top h1{font-size:14px;width:100%}
  .scan-log-page .top .info{font-size:10px;order:10}
  .scan-log-page .top .auto-row{order:20;display:flex;align-items:center;gap:8px;width:100%}
  .scan-log-page .top a,.top button{font-size:11px;padding:5px 12px}
  .scan-log-page .log-wrap{padding:8px 10px 30px;max-width:100%}
  .scan-log-page .log-line{font-size:11px;line-height:1.7;padding:2px 6px}
  .scan-log-page .empty{padding:60px 16px;font-size:13px}
}
</style>
<script>
var auto = true;
var scanTabActive = new URLSearchParams(location.search).get('tab') === 'scan';
function toggleAuto(){auto = document.getElementById('auto').checked}
function clearLog(){
  if(!confirm('确定要清空扫描日志吗？此操作不可恢复。')) return;
  var btn = document.querySelector('.clear-log');
  btn.disabled = true; btn.textContent = '清空中...';
  fetch('/ipscan/api/clear_log', {method:'POST'})
    .then(function(r){return r.json()})
    .then(function(d){
      if(d.ok){ location.href = '/logs?tab=scan'; }
      else { alert('清空失败：' + (d.error || '未知错误')); btn.disabled=false; btn.textContent='清空日志'; }
    })
    .catch(function(e){ alert('请求失败：' + e); btn.disabled=false; btn.textContent='清空日志'; });
}
function triggerScan(){
  var btn = document.getElementById('scanNowBtn');
  if(btn.disabled) return;
  btn.disabled = true; btn.textContent = '⏳ 触发中...';
  fetch('/ipscan/api/trigger_scan', {method:'POST'})
    .then(function(r){return r.json()})
    .then(function(d){
      if(d.ok){
        btn.textContent = '✅ 已触发';
        setTimeout(function(){ btn.disabled = false; btn.textContent = '🔄 立即扫描'; }, 3000);
        // 自动开始刷新日志
        if(!document.getElementById('auto').checked) {
          document.getElementById('auto').checked = true;
          toggleAuto();
        }
      } else {
        alert('触发失败：' + (d.error || '未知错误'));
        btn.disabled = false; btn.textContent = '🔄 立即扫描';
      }
    })
    .catch(function(e){
      alert('请求失败：' + e);
      btn.disabled = false; btn.textContent = '🔄 立即扫描';
    });
}
setInterval(function(){if(auto && scanTabActive) location.reload()}, 5000);
if(scanTabActive) window.scrollTo(0, document.body.scrollHeight);
</script>
'''

PANEL_HTML = r'''
<style>
.gbtn.icon{padding:6px 8px;line-height:0}
.gbtn.icon svg{width:16px;height:16px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.gbtn.icon.active{background:#20a53a;color:#fff}
.bar-list{margin-top:10px;border-top:1px dashed var(--border);padding-top:10px}
.bar-list-bar{display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:8px;font-size:12px;color:var(--dim)}
.bar-list-bar .gbtn{font-size:12px;padding:4px 10px}
.bar-list pre{font-family:Consolas,monospace;font-size:11px;line-height:1.8;max-height:300px;overflow:auto;margin:0;white-space:pre-wrap;word-break:break-all;color:var(--text)}
</style>
<div class="ct" style="max-width:760px;margin:0 auto;padding:16px 12px 40px">
<h1 style="font-size:18px;text-align:center;margin-bottom:4px;color:var(--text)">IPTV <span style="color:var(--accent)">节点面板</span></h1>
<p class="sub" style="text-align:center;font-size:12px;color:var(--dim);margin-bottom:16px">每个分组独立选择节点，同时生效</p>

<div class="tabs">
  <button class="tab active" data-tab="udp" onclick="switchTab('udp')">UDP 组播 <span class="cnt">({{ udp_nodes|length }})</span></button>
  <button class="tab" data-tab="hls" onclick="switchTab('hls')">HLS 直播 <span class="cnt">({{ hls_nodes|length }})</span></button>
</div>

<div class="subtabs-wrap" id="subtabs-wrap" style="overflow-x:auto;white-space:nowrap;margin-bottom:12px">
  <div class="subtabs" id="subtabs" style="display:inline-flex;gap:6px;padding:2px 0"></div>
</div>

<div class="bar-wrap" id="bar-wrap"></div>

<div class="speed-bar" id="speed-bar" style="display:flex;align-items:center;gap:8px;margin-bottom:12px">
  <button class="speed-all" id="speed-all-btn" onclick="speedTestAll()" style="padding:6px 16px;border-radius:6px;border:1px solid var(--accent);background:transparent;color:var(--accent);font-size:12px;cursor:pointer">⚡ 一键测速</button>
  <span class="speed-hint" id="speed-hint" style="font-size:11px;color:var(--dim)">点击测试当前分组节点延迟</span>
</div>

<div id="list"></div>

<p class="tip" style="text-align:center;font-size:12px;color:var(--dim);margin-top:24px;line-height:1.8">
  每个分组独立选择节点 → 复制代理地址 → 粘贴到播放器<br>
  <code id="url-hint" style="background:var(--card);padding:2px 8px;border-radius:4px;font-size:11px;word-break:break-all">http://{{ host }}/udp/239.77.0.1:5146  |  http://{{ host }}/hls/hls/2/index.m3u8</code>
</p>
</div>

<div class="toast" id="toast" style="position:fixed;bottom:30px;left:50%;transform:translateX(-50%);background:var(--accent2);color:#fff;padding:10px 24px;border-radius:20px;font-size:13px;z-index:999;opacity:0;transition:opacity .3s;pointer-events:none"></div>

<script>
var udpNodes = {{ udp_nodes|tojson|safe }};
var hlsNodes = {{ hls_nodes|tojson|safe }};
var udpGroups = {{ udp_groups|tojson|safe }};
var hlsGroups = {{ hls_groups|tojson|safe }};
var selUdp = {{ sel_udp|tojson|safe }};
var selHls = {{ sel_hls|tojson|safe }};
var selInfoUdp = {{ sel_info_udp|tojson|safe }};
var selInfoHls = {{ sel_info_hls|tojson|safe }};
var hlsGroupMeta = {{ hls_group_meta|tojson|safe }};
var host = '{{ host }}';
var ct = 'udp';
var subTab = 'all';

var speedCache = {};
var speedTesting = false;

function $(id){return document.getElementById(id)}

function nodesFor(tt){return tt==='udp'?udpNodes:hlsNodes}
function groupsFor(tt){return tt==='udp'?udpGroups:hlsGroups}
function selFor(tt){return tt==='udp'?selUdp:selHls}
function selInfoFor(tt){return tt==='udp'?selInfoUdp:selInfoHls}
function groupLabel(g){return (ct==='hls' && hlsGroupMeta[g]) ? hlsGroupMeta[g].label : g}

function switchTab(t){
  ct = t;
  document.querySelectorAll('.tab').forEach(function(el,i){
    el.classList.toggle('active', i===(t==='udp'?0:1));
  });
  subTab = 'all';
  buildSubTabs();
  renderAll();
  var ns = getFilteredNodes();
  var needTest = false;
  for (var i=0;i<ns.length;i++){ if (!speedCache[ns[i].ip_port]){ needTest = true; break; } }
  if (needTest){ setTimeout(function(){ speedTestAll(); }, 300); }
}

function buildSubTabs(){
  var groups = groupsFor(ct);
  var allNodes = nodesFor(ct);
  var selObj = selFor(ct);
  var h = '<button class="subtab active" onclick="switchSubTab(\'all\')">全部<span class="cnt2">(' + allNodes.length + ')</span></button>';
  for (var i=0;i<groups.length;i++){
    var g = groups[i];
    var cnt = 0;
    for (var j=0;j<allNodes.length;j++){ if ((allNodes[j].group||allNodes[j].name) === g) cnt++; }
    var cls = (subTab === g) ? ' active' : '';
    if (selObj[g]) cls += ' has-sel';
    h += '<button class="subtab'+cls+'" onclick="switchSubTab(\''+g.replace(/'/g,"\\'")+'\')">'+groupLabel(g)+'<span class="cnt2">('+cnt+')</span></button>';
  }
  $('subtabs').innerHTML = h;
}

function switchSubTab(g){
  subTab = g;
  buildSubTabs();
  renderAll();
}

function getFilteredNodes(){
  var all = nodesFor(ct);
  if (subTab === 'all') return all;
  var filtered = [];
  for (var i=0;i<all.length;i++){ if ((all[i].group||all[i].name) === subTab) filtered.push(all[i]); }
  return filtered;
}

function pick(ipPort){
  var ns = getFilteredNodes();
  var node = null;
  for (var i=0;i<ns.length;i++){ if (ns[i].ip_port === ipPort){ node = ns[i]; break; } }
  if (!node) return;
  var nodeId = ct==='udp' ? (node.multicast || '') : (node.path || '');
  var group = node.group || node.name;
  fetch('/ipscan/api/select?type='+ct+'&ip_port='+encodeURIComponent(node.ip_port)+'&id='+encodeURIComponent(nodeId)+'&group='+encodeURIComponent(group), {method:'POST'})
    .then(function(r){return r.json()})
    .then(function(data){
      if (data.ok){
        group = data.group || group;
        if (ct === 'udp') { selUdp[group] = node.ip_port; selInfoUdp[group] = {ip_port:node.ip_port, id:data.id, group:group}; }
        else { selHls[group] = node.ip_port; selInfoHls[group] = {ip_port:node.ip_port, id:data.id, group:group}; }
        buildSubTabs();
        renderAll();
        toast('已选择 [' + ct.toUpperCase() + '] ' + group + ' (' + node.ip_port + ')');
      }
    });
}

var loggedIn = {{ logged_in|tojson|safe }};
var ICON_COPY = '<svg viewBox="0 0 24 24"><rect x="9" y="9" width="12" height="12" rx="2"/><path d="M5 15V5a2 2 0 0 1 2-2h10"/></svg>';
var ICON_EYE = '<svg viewBox="0 0 24 24"><path d="M1 12s4-7 11-7 11 7 11 7-4 7-11 7S1 12 1 12z"/><circle cx="12" cy="12" r="3"/></svg>';
var openListKey = '';      // 当前展开列表 ct:group（手风琴，同时只开一个）
var openListLines = [];
function escHtml(t){return String(t).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;')}
function toggleGroupList(group){
  if (!loggedIn){ location.href = '/admin.php'; return; }  // 整套列表不公开，公开面板跳后台登录
  var key = ct + ':' + group;
  if (openListKey === key){ openListKey = ''; openListLines = []; renderBars(); return; }
  fetch('/ipscan/api/multicast_ids/view?group=' + encodeURIComponent(group))
    .then(function(r){return r.json()})
    .then(function(d){
      openListKey = key; openListLines = (d && d.lines) || [];
      renderBars();
    })
    .catch(function(){ toast('列表加载失败'); });
}
function copyAllList(){
  if (!openListLines.length){ toast('暂无频道'); return; }
  cp(openListLines.map(function(l){ return l.name + ',' + l.url; }).join('\n'));
  toast('整套列表已复制（' + openListLines.length + ' 条）');
}
function exportList(group, fmt){
  window.location.href = '/ipscan/api/multicast_ids/export?group=' + encodeURIComponent(group) + '&format=' + fmt;
}
function copyUrlForGroup(group){
  var info = selInfoFor(ct)[group];
  var selObj = selFor(ct);
  if (!selObj[group]){ toast('请先选择 ['+group+'] 节点'); return; }
  var nodeId = (info && info.id) ? info.id : (ct==='udp'?'239.77.0.1:5146':'hls/2/index.m3u8');
  var url = 'http://' + host + '/' + ct + '/' + nodeId.replace(/^\/+/, '');
  cp(url);
  toast('['+group+'] 代理地址已复制');
}

function renderAll(){
  renderBars();
  renderList();
  $('url-hint').textContent = ct==='udp' ?
    'http://' + host + '/udp/239.77.0.1:5146' :
    'http://' + host + '/hls/hls/2/index.m3u8';
}

function renderBars(){
  var selObj = selFor(ct);
  var infoObj = selInfoFor(ct);
  var groups = groupsFor(ct);
  var h = '';
  var hasAny = false;
  for (var i=0;i<groups.length;i++){
    var g = groups[i];
    var ipPort = selObj[g];
    if (!ipPort) continue;
    hasAny = true;
    var info = infoObj[g] || {};
    var nodeId = info.id || (ct==='udp'?'239.77.0.1:5146':'hls/2/index.m3u8');
    var url = 'http://' + host + '/' + ct + '/' + nodeId.replace(/^\/+/, '');
    h += '<div class="bar" style="background:var(--card);border:1px solid var(--border);border-radius:10px;padding:12px 14px;margin-bottom:8px">';
    h += '<div class="bar-top" style="display:flex;align-items:center;gap:10px;margin-bottom:6px;flex-wrap:wrap">';
    h += '<div class="dot" style="width:8px;height:8px;border-radius:50%;flex-shrink:0;background:var(--accent2);box-shadow:0 0 6px var(--accent2)"></div>';
    h += '<div class="gname" style="font-weight:600;color:var(--accent2);font-size:13px;word-break:break-all;min-width:0">'+groupLabel(g)+'</div>';
    h += '<div class="gip" style="color:var(--dim);font-family:monospace;font-size:12px;flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">'+ipPort+'</div>';
    var gq = g.replace(/'/g,"\\'");
    var isOpen = (openListKey === ct + ':' + g);
    h += '<div class="gbtns" style="display:flex;gap:6px;flex-wrap:wrap;max-width:100%">';
    h += '<button class="gbtn icon'+(isOpen?' active':'')+'" title="查看列表" aria-label="查看列表" onclick="toggleGroupList(\''+gq+'\')">'+ICON_EYE+'</button>';
    h += '<button class="gbtn icon" title="复制地址" aria-label="复制地址" onclick="copyUrlForGroup(\''+gq+'\')">'+ICON_COPY+'</button>';
    h += '</div></div>';
    h += '<div class="bar-url" onclick="copyUrlForGroup(\''+gq+'\')" style="color:var(--accent);font-family:monospace;font-size:11px;cursor:pointer;word-break:break-all;line-height:1.6;padding-left:18px">'+url+'</div>';
    if (isOpen){
      h += '<div class="bar-list"><div class="bar-list-bar"><span>'+escHtml(groupLabel(g))+' 整套列表（'+openListLines.length+' 条）</span><span>';
      h += '<button class="gbtn" onclick="copyAllList()">复制全部</button> ';
      h += '<button class="gbtn" onclick="exportList(\''+gq+'\',\'m3u\')">导出M3U</button> ';
      h += '<button class="gbtn" onclick="exportList(\''+gq+'\',\'txt\')">导出TXT</button>';
      h += '</span></div><pre>'+escHtml(openListLines.length ? openListLines.map(function(l){ return l.name + ',' + l.url; }).join('\n') : '暂无频道（组播请在后台工具箱刷新自动获取，酒店需先采集入库）')+'</pre></div>';
    }
    h += '</div>';
  }
  if (!hasAny){
    h = '<div class="bar-empty" style="text-align:center;padding:12px;color:var(--dim);font-size:12px;background:var(--card);border:1px dashed var(--border);border-radius:10px">尚未选择任何 ' + ct.toUpperCase() + ' 节点，点击下方节点卡片即可选择</div>';
  }
  $('bar-wrap').innerHTML = h;
}

function latencyClass(lat){
  if (lat < 0) return 'none';
  if (lat < 30) return 'fast';
  if (lat < 100) return 'mid';
  return 'slow';
}

function latencyHtml(ipPort){
  var cached = speedCache[ipPort];
  if (!cached) return '<span class="latency none" style="font-size:12px;font-weight:600;padding:4px 10px;border-radius:12px;flex-shrink:0;min-width:52px;text-align:center;background:rgba(106,106,122,.1);color:var(--dim)">--</span>';
  if (cached.testing) return '<span class="latency testing" style="font-size:12px;font-weight:600;padding:4px 10px;border-radius:12px;flex-shrink:0;min-width:52px;text-align:center;background:rgba(32,165,58,.15);color:var(--accent);animation:pulse .8s infinite">测速中</span>';
  var cls = latencyClass(cached.latency);
  var bg = cls==='fast'?'rgba(32,165,58,.15)':cls==='mid'?'rgba(234,179,8,.15)':'rgba(239,68,68,.15)';
  var col = cls==='fast'?'#20a53a':cls==='mid'?'#eab308':'#ef4444';
  return '<span class="latency '+cls+'" style="font-size:12px;font-weight:600;padding:4px 10px;border-radius:12px;flex-shrink:0;min-width:52px;text-align:center;background:'+bg+';color:'+col+'">'+cached.text+'</span>';
}

function sortNodes(ns){
  /* 已选置顶：按分组聚拢，每分组已选节点最前，其余测速延迟升序、
     未测速按健康分降序 */
  var selObj = selFor(ct);
  var groups = groupsFor(ct);
  return ns.slice().sort(function(a, b){
    var ga = a.group || a.name, gb = b.group || b.name;
    var ia = groups.indexOf(ga), ib = groups.indexOf(gb);
    if (ia !== ib) return ia - ib;
    var sa = selObj[ga] === a.ip_port ? 0 : 1;
    var sb = selObj[gb] === b.ip_port ? 0 : 1;
    if (sa !== sb) return sa - sb;
    var ca = speedCache[a.ip_port], cb = speedCache[b.ip_port];
    var la = (ca && !ca.testing && ca.latency >= 0) ? ca.latency : Infinity;
    var lb = (cb && !cb.testing && cb.latency >= 0) ? cb.latency : Infinity;
    if (la !== lb) return la - lb;
    return (b.health || 50) - (a.health || 50);
  });
}

function renderList(){
  var ns = sortNodes(getFilteredNodes());
  var selObj = selFor(ct);
  var h = '';
  if (!ns.length){
    h = '<div class="empty" style="text-align:center;padding:40px;color:var(--dim);font-size:14px">暂无 ' + (subTab!=='all'?subTab:ct.toUpperCase()) + ' 节点</div>';
  } else {
    for (var i=0;i<ns.length;i++){
      var n = ns[i];
      var ngroup = n.group || n.name;
      var isSel = selObj[ngroup] === n.ip_port;
      h += '<div class="nc'+(isSel?' sel':'')+'" onclick="pick(\''+n.ip_port+'\')">';
      h += '<div class="ni"><div class="name">'+n.name+'</div>';
      h += '<div class="ip">'+n.ip_port+'</div>';
      if (n.hotel_group) h += '<div class="extra">酒店指纹组: '+groupLabel(ngroup)+(n.hotel_label && n.hotel_label !== n.name ? ' · 归属: '+n.hotel_label : '')+'</div>';
      else if (ngroup !== n.name) h += '<div class="extra">分组: '+ngroup+'</div>';
      if (n.multicast) h += '<div class="extra">组播: '+n.multicast+'</div>';
      if (n.path) h += '<div class="extra">路径: '+n.path+'</div>';
      h += '</div>';
      h += latencyHtml(n.ip_port);
      h += '<button class="pick">'+(isSel?'已选':'选择')+'</button></div>';
    }
  }
  $('list').innerHTML = h;
}

function speedTestAll(){
  if (speedTesting) return;
  speedTesting = true;
  var btn = $('speed-all-btn');
  var hint = $('speed-hint');
  btn.style.opacity = '.6';
  btn.textContent = '测速中...';
  var ns = getFilteredNodes();
  if (!ns.length){
    speedTesting = false;
    btn.style.opacity = '1';
    btn.textContent = '⚡ 一键测速';
    toast('暂无节点');
    return;
  }
  var ipPorts = [];
  for (var i=0;i<ns.length;i++){ speedCache[ns[i].ip_port] = {testing: true}; ipPorts.push(ns[i].ip_port); }
  renderList();
  hint.textContent = '0/' + ns.length;
  fetch('/ipscan/api/speedtest_batch', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({ip_ports: ipPorts})
  })
  .then(function(r){return r.json()})
  .then(function(data){
    if (data.ok && data.results){
      for (var i=0;i<data.results.length;i++){ var r = data.results[i]; speedCache[r.ip_port] = {latency: r.latency, text: r.text}; }
    }
    var removedCount = applyRemovedNodes(data);
    speedTesting = false;
    btn.style.opacity = '1';
    btn.textContent = '⚡ 重新测速';
    hint.textContent = '全部完成，最快 ' + getFastest() + ' | 点击可重新测速';
    buildSubTabs();
    renderAll();
    toast(removedCount ? ('测速完成，已移除 ' + removedCount + ' 个超时/卡顿节点') : ('测速完成 (' + ns.length + ' 个节点)'));
    /* ★ 自动切换（UDP/HLS 通用）：若已选节点测速失败,自动切到同分组最快有效节点 */
    autoSelectFailed(ct);
  })
  .catch(function(){
    /* 请求本身失败（网络/服务异常）不判定节点超时，避免误切换/误删 */
    speedTesting = false;
    btn.style.opacity = '1';
    btn.textContent = '⚡ 一键测速';
    hint.textContent = '测速失败，请重试';
    for (var i=0;i<ns.length;i++){ delete speedCache[ns[i].ip_port]; }
    renderList();
  });
}

/* ★ 失效自动切换（UDP/HLS 通用）:遍历某类型的已选节点,若测速超时/失败,自动切到同分组最快有效节点;
   仅当分组内有其它有效节点时才切换;单节点分组或无其它有效节点则保持原选择(没得换) */
function autoSelectFailed(tt){
  var selObj = selFor(tt);
  var infoObj = selInfoFor(tt);
  var nodes = nodesFor(tt);
  /* 无已选分组：自动选同组测速最快可用（面板无清除，不留无已选） */
  var allGroups = groupsFor(tt);
  for (var gi=0;gi<allGroups.length;gi++){
    let g0 = allGroups[gi];
    if (selObj[g0]) continue;
    let best0 = null, bestLat0 = Infinity;
    for (var gj=0;gj<nodes.length;gj++){
      if ((nodes[gj].group||nodes[gj].name) !== g0) continue;
      var sc0 = speedCache[nodes[gj].ip_port];
      if (!sc0 || sc0.testing || sc0.latency < 0) continue;
      if (sc0.latency < bestLat0){ bestLat0 = sc0.latency; best0 = nodes[gj]; }
    }
    if (best0){
      var nid0 = tt==='udp' ? (best0.multicast || '') : (best0.path || '');
      selObj[g0] = best0.ip_port;
      infoObj[g0] = {ip_port: best0.ip_port, id: nid0, group: g0};
      fetch('/ipscan/api/select?type='+tt+'&ip_port='+encodeURIComponent(best0.ip_port)+
            '&id='+encodeURIComponent(nid0)+'&group='+encodeURIComponent(g0), {method:'POST'})
        .then(function(r){return r.json()})
        .then(function(data){ if (data.ok){ buildSubTabs(); renderAll(); } });
    }
  }
  var groups = Object.keys(selObj);
  for (var i=0;i<groups.length;i++){
    let g = groups[i];
    var curIp = selObj[g];
    var c = speedCache[curIp];
    if (c && c.testing) continue;          /* 正在测速中暂不判定 */
    if (c && c.latency >= 0) continue;     /* 当前节点测速有效,不动 */
    /* 当前节点失效 → 找同分组其它有效节点中速度最快的(不含当前节点本身) */
    var allInGroup = [];
    for (var j=0;j<nodes.length;j++){ if ((nodes[j].group||nodes[j].name) === g && nodes[j].ip_port !== curIp) allInGroup.push(nodes[j]); }
    let best = null, bestLat = Infinity;
    for (var k=0;k<allInGroup.length;k++){
      var sc = speedCache[allInGroup[k].ip_port];
      if (!sc || sc.testing || sc.latency < 0) continue;
      if (sc.latency < bestLat){ bestLat = sc.latency; best = allInGroup[k]; }
    }
    if (best){
      var nodeId = tt==='udp' ? (best.multicast || '') : (best.path || '');
      selObj[g] = best.ip_port;
      infoObj[g] = {ip_port: best.ip_port, id: nodeId, group: g};
      fetch('/ipscan/api/select?type='+tt+'&ip_port='+encodeURIComponent(best.ip_port)+
            '&id='+encodeURIComponent(nodeId)+'&group='+g.replace(/\s+/g,''), {method:'POST'})
        .then(function(r){return r.json()})
        .then(function(data){
          if (data.ok){
            buildSubTabs();
            renderAll();
            toast('['+g+'] 原节点失效,已自动切换到 '+best.ip_port+' ('+bestLat+'ms)');
          }
        });
    }
    /* 无其它有效节点(单节点分组或同组全失效):不切换、不清除,保持原选择 */
  }
}


/* 服务端已移除复测超时的节点：同步本地列表/已选/Tab 计数 */
function applyRemovedNodes(data){
  if (!data || !data.removed || !data.removed.length) return 0;
  var gone = {};
  data.removed.forEach(function(r){ gone[r.type + '|' + r.ip_port] = true; delete speedCache[r.ip_port]; });
  udpNodes = udpNodes.filter(function(n){ return !gone['udp|' + n.ip_port]; });
  hlsNodes = hlsNodes.filter(function(n){ return !gone['hls|' + n.ip_port]; });
  (data.switched || []).forEach(function(sw){
    if (sw.type === 'udp'){ selUdp[sw.group] = sw.to; selInfoUdp[sw.group] = {ip_port: sw.to, id: sw.id, group: sw.group}; }
    else { selHls[sw.group] = sw.to; selInfoHls[sw.group] = {ip_port: sw.to, id: sw.id, group: sw.group}; }
  });
  (data.auto_selected || []).forEach(function(p){
    if (p.type === 'udp'){ selUdp[p.group] = p.ip_port; }
    else { selHls[p.group] = p.ip_port; }
  });
  (data.cleared || []).forEach(function(cl){
    if (cl.type === 'udp'){ delete selUdp[cl.group]; delete selInfoUdp[cl.group]; }
    else { delete selHls[cl.group]; delete selInfoHls[cl.group]; }
  });
  var cnts = document.querySelectorAll('.tab .cnt');
  if (cnts.length >= 2){ cnts[0].textContent = '(' + udpNodes.length + ')'; cnts[1].textContent = '(' + hlsNodes.length + ')'; }
  if (subTab !== 'all' && !getFilteredNodes().length) subTab = 'all';
  return data.removed.length;
}

function getFastest(){
  var ns = getFilteredNodes();
  var fastest = null;
  for (var i=0;i<ns.length;i++){
    var c = speedCache[ns[i].ip_port];
    if (c && c.latency >= 0){ if (!fastest || c.latency < fastest.latency) fastest = c; }
  }
  return fastest ? fastest.text : '--';
}

function cp(text){
  if (navigator.clipboard){ navigator.clipboard.writeText(text).catch(function(){fallbackCopy(text)}); }
  else { fallbackCopy(text); }
}
function fallbackCopy(text){
  var ta = document.createElement('textarea');
  ta.value = text; ta.style.position='fixed';ta.style.opacity='0';
  document.body.appendChild(ta); ta.select();
  document.execCommand('copy'); document.body.removeChild(ta);
}
function toast(msg){
  var t = $('toast');
  t.textContent = msg; t.style.opacity = 1;
  clearTimeout(t._timer);
  t._timer = setTimeout(function(){t.style.opacity=0;}, 2000);
}
buildSubTabs();
renderAll();
setTimeout(function(){ speedTestAll(); }, 500);
</script>
'''

# ═══════════════════════════════════════════════════════
#  后台扫描器集成
# ═══════════════════════════════════════════════════════
_scan_trigger = threading.Event()   # 手动触发扫描的事件标志
_scan_lock = threading.Lock()       # 防止并发触发多次扫描
_scanning_now = False               # 当前是否正在扫描

def _task_cleanup_settings():
    """从主配置读扫描任务自动清理开关/阈值（配置页可改）。"""
    try:
        from config_manager import load_config, get_general_bool, get_general_int
        cp = load_config()
        return {
            'auto_disable': get_general_bool(cp, 'task_auto_disable', True),
            'max_fail_count': get_general_int(cp, 'task_fail_threshold', 3, 1, 30),
        }
    except Exception:
        return {'auto_disable': True, 'max_fail_count': 3}


def _run_single_scan():
    """在独立线程中执行一轮扫描（供手动触发使用）"""
    global _scanning_now
    with _scan_lock:
        if _scanning_now:
            logger.info("[trigger] 扫描正在进行中，跳过重复触发")
            return
        _scanning_now = True
    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        from scanner import scan_round
        logger.info("[trigger] 🔧 手动触发扫描开始 | %s", datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
        _s = _task_cleanup_settings()
        loop.run_until_complete(scan_round(
            config_file=CONFIG_FILE,
            output_dir=DATA_DIR,
            fail_count_file=os.path.join(DATA_DIR, 'fail_count.ini'),
            history_ip_file=os.path.join(DATA_DIR, 'history_ip.txt'),
            scan_interval=SCAN_INTERVAL,
            max_fail_count=_s['max_fail_count'],
            auto_disable=_s['auto_disable'],
        ))
        logger.info("[trigger] ✅ 手动触发扫描完成 | %s", datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
        auto_select_missing(force=True)
        ensure_group_lists()
        loop.close()
    except Exception as e:
        logger.error("[trigger] 手动扫描异常: %s", e, exc_info=True)
    finally:
        with _scan_lock:
            _scanning_now = False

@bp.route('/api/trigger_scan', methods=['POST'])
def api_trigger_scan():
    """手动触发一次即时扫描（无需等待定时器）"""
    if not ENABLE_SCANNER:
        return jsonify(ok=False, error='扫描器已禁用 (ENABLE_SCANNER=0)'), 400
    t = threading.Thread(target=_run_single_scan, daemon=True, name="manual-scan-"+str(int(time.time())))
    t.start()
    return jsonify(ok=True, msg='扫描已触发，请查看日志页面')

def _run_scanner_loop():
    """在独立线程中运行 asyncio 扫描循环"""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    scanner_logger = logging.getLogger("scanner")
    scanner_logger.setLevel(logging.INFO)
    apply_scanner_log_limit()

    from scanner import main_loop as scanner_main_loop

    scanner_config = CONFIG_FILE
    output_dir = DATA_DIR

    logger = logging.getLogger("scanner")
    logger.info(f"扫描器启动 | config={scanner_config} | output_dir={output_dir}")

    loop.run_until_complete(scanner_main_loop(
        config_file=scanner_config,
        output_dir=output_dir,
        fail_count_file=os.path.join(output_dir, 'fail_count.ini'),
        history_ip_file=os.path.join(output_dir, 'history_ip.txt'),
        scan_interval=SCAN_INTERVAL,
        settings_provider=_task_cleanup_settings,
        on_round_done=lambda: (auto_select_missing(force=True),
                               ensure_group_lists()),
    ))


# ═══════════════════════════════════════════════════════
#  注册移植的四大工具（酒店IP筛选 / 组播IP筛选 / 酒店频道查询 / 代理检测）
#  来源：ip_Sjzbm，详见 tools.py
# ═══════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════
#  工具箱（原 tools.py 已合并：📺 酒店频道查询 IPTV）
# ═══════════════════════════════════════════════════════
progress_lock = threading.Lock()
scan_progress = {"total": 0, "checked": 0, "valid": 0, "status": "idle", "phase": ""}
# ═══════════════════════════════════════════════════════

# ── 工具箱辅助：解析 IPTV 频道 TXT 接口 + SSRF 防护 ──
def parse_txt_source(ip, port, text):
    """解析 IPTV 频道 TXT 接口(live_interface.txt)为 [(name, url), ...]。
    兼容常见格式：每行 `名称,URL` / `名称$URL` / `名称,URL#`；相对 URL 基于 http://ip:port 补全。"""
    channels = []
    if not text:
        return channels
    base = "http://%s:%s" % (ip, port) if port else "http://%s" % ip
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        line = line.rstrip('#').strip()
        parts = re.split(r'[,\t$]', line, maxsplit=1)
        if len(parts) < 2:
            continue
        name = parts[0].strip()
        url = parts[1].strip()
        if not url:
            continue
        if url.startswith('//'):
            url = 'http:' + url
        elif url.startswith('/'):
            url = base + url
        channels.append((name, url))
    return channels


def _is_dangerous_ip(ip_str):
    """判断 IP 是否为回环/链路本地(含云元数据)/未指定地址"""
    import ipaddress
    ip = ipaddress.ip_address(ip_str)
    return ip.is_loopback or ip.is_link_local or ip.is_unspecified


def _host_is_blocked(host):
    """SSRF 防护：拦截回环/链路本地/未指定地址。
    注意：私有网段(10/8,172.16/12,192.168/16)允许访问，因为 IPTV 服务器通常就在内网。"""
    import socket
    if not host:
        return True
    host = host.strip().strip('[]')
    try:
        return _is_dangerous_ip(host)   # host 是 IP 字面量
    except ValueError:
        pass                            # 不是 IP，按域名处理
    try:
        infos = socket.getaddrinfo(host, None)
        addrs = {i[4][0] for i in infos}
    except Exception:
        return False                    # 解析失败则放行（内网常无 DNS），避免误伤合法主机名
    return any(_is_dangerous_ip(a) for a in addrs)


# ═══════════════════════════════════════════════════════
def http_get_json(url, timeout=10, headers=None):
    if HAS_REQUESTS and http_requests is not None:
        kw = {'timeout': timeout}
        if headers: kw['headers'] = headers
        resp = http_requests.get(url, **kw)
        resp.raise_for_status()
        return resp.json()
    else:
        code, text = http_get(url, timeout=timeout)
        if code != 200 or text is None:
            raise Exception('HTTP %s' % (code or '无响应'))
        return json.loads(text)


def http_get(url, timeout=8, encoding=None):
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    req = urllib.request.Request(url, headers={
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                      "AppleWebKit/537.36 (KHTML, like Gecko) "
                      "Chrome/120.0.0.0 Safari/537.36"
    })
    try:
        resp = urllib.request.urlopen(req, timeout=timeout, context=ctx)
        raw = resp.read()
        if encoding is None:
            charset = resp.headers.get_content_charset()
            if charset:
                try: return resp.status, raw.decode(charset)
                except Exception: pass
            for enc in ['utf-8', 'gb2312', 'gbk', 'gb18030', 'latin-1']:
                try: return resp.status, raw.decode(enc)
                except Exception: continue
            return resp.status, raw.decode('utf-8', errors='replace')
        else:
            return resp.status, raw.decode(encoding, errors='replace')
    except Exception as e:
        return None, str(e)


# ═══════════════════════════════════════════════════════
#  IP 解析工具
# ═══════════════════════════════════════════════════════
def extract_ips(text):
    pattern = re.compile(r'(?P<ip>(?:\d{1,3}\.){3}\d{1,3})\s*[:：]\s*(?P<port>\d{1,5})')
    seen, results = set(), []
    for m in pattern.finditer(text):
        ip, port = m.group('ip'), int(m.group('port'))
        if 1 <= port <= 65535:
            key = f"{ip}:{port}"
            if key not in seen:
                seen.add(key); results.append((ip, port))
    return results


def parse_ip_ports(text):
    text = text.replace('，', ',').replace('；', ',').replace(';', ',').replace('\r', '')
    lines = text.split('\n')
    pattern = re.compile(r'(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}:\d+)')
    seen, result = set(), []
    for line in lines:
        for m in pattern.findall(line):
            if m not in seen:
                seen.add(m); result.append(m)
    return result


def is_valid_ip_port(ip_port):
    parts = ip_port.rsplit(':', 1)
    if len(parts) != 2: return False
    ip, port = parts
    segs = ip.split('.')
    if len(segs) != 4: return False
    if any(not s.isdigit() or int(s) < 0 or int(s) > 255 for s in segs): return False
    if not port.isdigit(): return False
    p = int(port)
    return 1 <= p <= 65535


def _strip_region(s):
    """去除省/市/自治区等后缀，得到简短归属地，如 '广东省' -> '广东'"""
    if not s:
        return ''
    s = str(s).strip()
    return re.sub(r'(省|市|自治区|特别行政区|地区|壮族|回族|维吾尔)$', '', s)


def _safe_json(text):
    if not text:
        return None
    text = text.strip()
    m = re.search(r'\{.*\}', text, re.S)   # 兼容 var x = {...} / BOM 前缀
    if not m:
        return None
    try:
        return json.loads(m.group(0))
    except Exception:
        return None


def lookup_ip_info(ip):
    """根据 IP 查询归属地与运营商(中文)。返回 (location, isp)。
    失败或内网/组播/保留地址返回 ('', '')。"""
    if not re.match(r'^\d{1,3}(\.\d{1,3}){3}$', ip or ''):
        return '', ''
    try:
        segs = ip.split('.')
        f, s = int(segs[0]), int(segs[1])
        # 跳过内网/回环/组播/保留地址（这些地址查不到归属地）
        if f in (10, 127, 0) or f >= 224 or (f == 192 and s == 168) or (f == 172 and 16 <= s <= 31):
            return '', ''
    except Exception:
        pass
    sources = [
        'https://ip.useragentinfo.com/json?ip=' + ip,
        'https://whois.pconline.com.cn/ipJson.jsp?ip=' + ip + '&json=true',
        'https://ip-api.com/json/' + ip + '?lang=zh-CN&fields=status,regionName,city,isp',
    ]
    op_re = re.compile(r'(电信|联通|移动|铁通|广电|长城宽带|鹏博士|教育网|网通)')
    for url in sources:
        try:
            code, text = http_get(url, timeout=6)
            if not text:
                continue
            d = _safe_json(text)
            if not d:
                continue
            loc = isp = ''
            if 'useragentinfo' in url or 'pconline' in url:
                prov = d.get('province') or d.get('pro') or ''
                city = d.get('city') or ''
                isp = d.get('isp') or ''
                if not isp and d.get('addr'):
                    am = op_re.search(str(d.get('addr')))
                    if am:
                        isp = am.group(1)
                prov_s = _strip_region(prov)
                city_s = _strip_region(city)
                # 市与省同名或仅为「市辖区/县」时不再重复拼接
                if not city_s or city_s == prov_s or city_s in ('市辖区', '县'):
                    city_s = ''
                loc = prov_s + city_s
            else:
                prov_s = _strip_region(d.get('regionName') or '')
                city_s = _strip_region(d.get('city') or '')
                loc = (prov_s + city_s) if (city_s and city_s != prov_s) else (prov_s or city_s)
                isp = d.get('isp') or ''
            if loc or isp:
                return loc, isp
        except Exception:
            continue
    return '', ''



# ═══════════════════════════════════════════════════════
#  注册路由 + 前端页面
# ═══════════════════════════════════════════════════════



# ── 工具箱（已并入配置页 TAB）──
def render_tools_body(server='', ids_group=''):
    """工具箱 body，嵌入配置页「工具箱」TAB。

    ids_group 给定时（旧整套ID链接跳转）自动打开组播ID页并查看该分组。
    """
    server = (server or '').strip()
    if server and not re.match(r'^[\w.\-\[\]:]+$', server):
        server = ''
    ids_group = re.sub(r'\s+', '', str(ids_group or ''))
    if ids_group and not _is_hotel_group(ids_group):
        ids_group = group_key(ids_group)
    return render_template_string(
        TOOLS_HTML, autotab='m3u' if ids_group else '',
        autoserver=server, ids_group=ids_group, hint='', host=request.host)


@bp.route('/tools')
def tools_page():
    """旧工具箱地址兼容：跳配置页「工具箱」TAB（保留 server 参数）。"""
    server = request.args.get('server', '').strip()
    target = '/config?tab=tools'
    if server and re.match(r'^[\w.\-\[\]:]+$', server):
        from urllib.parse import quote
        target += '&server=' + quote(server, safe='')
    return redirect(target, code=302)
# ── 进度 API ──
@bp.route('/api/progress')
def api_progress():
    with progress_lock: return jsonify(dict(scan_progress))

# ── IP 归属地 + 运营商查询 API（用于自动命名任务）──
@bp.route('/api/ip_info')
def api_ip_info():
    ip = (request.args.get('ip') or '').strip()
    loc, isp = lookup_ip_info(ip)
    name = (loc + isp).strip()
    return jsonify({
        'ok': bool(name),
        'ip': ip,
        'location': loc,
        'isp': isp,
        'name': name,
    })

# ── IPTV 频道查询 API ──
@bp.route('/api/iptv/query')
def api_iptv_query():
    server = request.args.get('server', '').strip()
    source_type = request.args.get('source_type', 'auto')
    if not server:
        return jsonify({'code': -1, 'msg': '缺少 server 参数'}), 400
    if not re.match(r'^[\w.\-\[\]:]+$', server):
        return jsonify({'code': -1, 'msg': '非法的 server 参数'}), 400
    if not server.startswith('http://') and not server.startswith('https://'):
        server = 'http://' + server
    base = server.rstrip('/')
    _m = re.match(r'https?://([^/:]+)(?::(\d+))?', base)
    ip = _m.group(1) if _m else ''
    port = _m.group(2) if (_m and _m.group(2)) else '80'
    if _host_is_blocked(ip):
        return jsonify({'code': -1, 'msg': '目标地址被禁止（本地/链路本地地址不可访问）'}), 403

    def _to_relative(url):
        u = str(url).strip()
        if u.startswith(base): return u[len(base):]
        hm = re.match(r'https?://[^/]+', u)
        return u[hm.end():] if hm else u

    errors = []
    if source_type in ('auto', 'json'):
        json_url = base + '/iptv/live/1000.json?key=txiptv'
        try:
            data = http_get_json(json_url, timeout=15, headers={'Accept': 'application/json'})
            if data.get('code') != 0:
                errors.append('JSON 接口返回异常(code=%s)' % data.get('code'))
            else:
                data['source'] = 'json'; return jsonify(data)
        except Exception as e:
            errors.append('JSON 接口错误: %s' % str(e))

    if source_type in ('auto', 'txt'):
        txt_url = base + '/ZHGXTV/Public/json/live_interface.txt'
        try:
            code, text = http_get(txt_url, timeout=10)
            if code != 200 or text is None or len(text) < 100:
                errors.append('TXT 接口请求失败(%s)' % (code or '空'))
            else:
                channels = parse_txt_source(ip, port, text)
                if not channels: errors.append('TXT 接口未解析到任何频道')
                else:
                    data = [{'num': i+1, 'name': n, 'typename': '', 'url': _to_relative(u)}
                            for i, (n, u) in enumerate(channels)]
                    return jsonify({'code': 0, 'count': len(data), 'data': data, 'source': 'txt'})
        except Exception as e:
            errors.append('TXT 接口错误: %s' % str(e))

    return jsonify({'code': -1, 'msg': '两个数据源接口均未能获取频道列表：' + '；'.join(errors),
                    'count': 0, 'data': []}), 502


# ═══════════════════════════════════════════════════════════════════════════════
#  TOOLS_HTML — 四大工具前端（对标原版 ip_Sjzbm UI）
# ═══════════════════════════════════════════════════════════════════════════════
# ── 组播ID自动获取 API（工具箱「组播ID」TAB，后台登录后可用）──
@bp.route('/api/multicast_ids')
def api_multicast_ids():
    """各分组列表状态：来源/频道数/更新时间/刷新中/已选节点。"""
    try:
        return jsonify(ok=True, items=multicast_id_status())
    except Exception as e:
        return jsonify(ok=False, error=str(e)), 500


@bp.route('/api/multicast_ids/refresh', methods=['POST'])
def api_multicast_ids_refresh():
    """立即刷新某分组（后台线程拉取+实测，状态接口轮询进度）。"""
    data = request.get_json(silent=True) or {}
    group = group_key(data.get('group') or request.args.get('group', ''))
    if not group:
        return jsonify(ok=False, error='缺少分组'), 400
    import multicast_ids
    if not multicast_ids.sources_for_group(group):
        return jsonify(ok=False,
                       error=f'分组「{group}」无公开组播源，无法自动获取'), 400
    started = _refresh_group_async(group)
    return jsonify(ok=True, group=group, started=started,
                   msg='已开始刷新（拉取公开源并逐条实测）' if started
                   else '该分组正在刷新中')


@bp.route('/api/multicast_ids/view')
def api_multicast_ids_view():
    """后台查看整套地址：套当前已选节点。"""
    group = re.sub(r'\s+', '', request.args.get('group', ''))
    if not _is_hotel_group(group):
        group = group_key(group)
    lines = group_full_lines(group, request.host)
    selected = (get_selected_group('hls', group) if _is_hotel_group(group)
                else get_selected_group('udp', group)) or ''
    return jsonify(ok=True, group=group, selected=selected,
                   lines=[{'name': n, 'url': u} for n, u in lines])


@bp.route('/api/multicast_ids/export')
def api_multicast_ids_export():
    """后台导出整套地址 m3u/txt（套当前已选节点，文件下载）。"""
    group = re.sub(r'\s+', '', request.args.get('group', ''))
    if not _is_hotel_group(group):
        group = group_key(group)
    fmt = (request.args.get('format') or 'txt').lower()
    if fmt not in ('m3u', 'txt'):
        return jsonify(ok=False, error='format 只支持 m3u/txt'), 400
    lines = group_full_lines(group, request.host)
    if not lines:
        return jsonify(ok=False,
                       error=f'分组「{group}」暂无频道列表（组播请先刷新自动获取，酒店需先采集入库）'), 404
    if fmt == 'm3u':
        body = '#EXTM3U\n' + '\n'.join(
            f'#EXTINF:-1,{name}\n{url}' for name, url in lines) + '\n'
        mime = 'audio/x-mpegurl; charset=utf-8'
    else:
        body = '\n'.join(f'{name},{url}' for name, url in lines) + '\n'
        mime = 'text/plain; charset=utf-8'
    from urllib.parse import quote
    resp = Response(body, content_type=mime)
    resp.headers['Content-Disposition'] = (
        f"attachment; filename*=UTF-8''{quote(group + '.' + fmt)}")
    return resp


# ── 订阅地址（带密钥，播放器可直接填、自动刷新整套列表）──
# 整套列表仍不公开：无密钥/密钥错误一律 404；密钥存 data/ipscan/.sub_key
# （数据卷内，重建不丢；不进仓库/镜像），后台可重置，重置后旧地址立即失效。
_SUB_KEY_PATH = os.path.join(DATA_DIR, '.sub_key')
_sub_key_lock = threading.Lock()


def _sub_key(create=True):
    with _sub_key_lock:
        try:
            with open(_SUB_KEY_PATH, encoding='utf-8') as f:
                key = f.read().strip()
            if key:
                return key
        except OSError:
            pass
        if not create:
            return ''
        key = secrets.token_urlsafe(24)
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = _SUB_KEY_PATH + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            f.write(key)
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        os.replace(tmp, _SUB_KEY_PATH)
        return key


def _sub_urls(group, host):
    from urllib.parse import quote
    key = _sub_key()
    g = quote(group, safe='')
    return (f'http://{host}/sub/{key}/{g}.m3u',
            f'http://{host}/sub/{key}/{g}.txt')


@bp.route('/api/subscription')
def api_subscription():
    """后台取某分组订阅地址（需登录，整套列表不公开）。"""
    group = re.sub(r'\s+', '', request.args.get('group', ''))
    if not _is_hotel_group(group):
        group = group_key(group)
    if not group:
        return jsonify(ok=False, error='缺少分组'), 400
    m3u, txt = _sub_urls(group, request.host)
    return jsonify(ok=True, group=group, m3u=m3u, txt=txt)


@bp.route('/api/subscription/reset', methods=['POST'])
def api_subscription_reset():
    """重置订阅密钥：旧订阅地址立即失效（需登录+CSRF）。"""
    with _sub_key_lock:
        try:
            os.remove(_SUB_KEY_PATH)
        except OSError:
            pass
    _sub_key()
    return jsonify(ok=True, msg='订阅密钥已重置，旧订阅地址已失效，请重新复制')


@play_bp.route('/sub/<key>/<group>.m3u')
@play_bp.route('/sub/<key>/<group>.txt')
def subscription(key, group):
    """播放器订阅端点：密钥对才返回整套列表（内联，不下载文件）。

    频道地址用请求时的 host 生成，与导出文件一致；播放器每次刷新
    都拿到最新频道表，节点自动切换不影响地址。
    """
    expected = _sub_key(create=False)
    if not expected or not secrets.compare_digest(key, expected):
        return Response('not found', status=404)
    fmt = 'm3u' if request.path.endswith('.m3u') else 'txt'
    group = re.sub(r'\s+', '', group)
    if not _is_hotel_group(group):
        group = group_key(group)
    lines = group_full_lines(group, request.host)
    if not lines:
        return Response('no channels', status=404)
    if fmt == 'm3u':
        body = '#EXTM3U\n' + '\n'.join(
            f'#EXTINF:-1,{name}\n{url}' for name, url in lines) + '\n'
        mime = 'audio/x-mpegurl; charset=utf-8'
    else:
        body = '\n'.join(f'{name},{url}' for name, url in lines) + '\n'
        mime = 'text/plain; charset=utf-8'
    resp = Response(body, content_type=mime)
    resp.headers['Cache-Control'] = 'no-store'
    return resp


TOOLS_HTML = r'''
<div style="padding:20px 24px;max-width:1200px;margin:0 auto;font-family:-apple-system,'Microsoft YaHei',sans-serif">


<style>
.tb-tab{padding:10px 22px;border:none;border-radius:10px;background:var(--card);color:var(--dim);
  font-size:13px;font-weight:600;cursor:pointer;transition:all .2s;border:1px solid var(--border)}
.tb-tab:hover{background:rgba(32,165,58,.08);color:#1a8a30;border-color:#20a53a;transform:translateY(-1px)}
.tb-tab.active{background:linear-gradient(135deg,#20a53a,#1a8a30);color:#fff !important;border-color:transparent;
  box-shadow:0 4px 15px rgba(32,165,58,.35)}

.tb-card{background:var(--card);border:1px solid var(--border);border-radius:14px;padding:18px 20px;margin-bottom:16px;
  box-shadow:0 2px 8px rgba(0,0,0,.15)}
.tb-title{font-size:14px;font-weight:700;color:var(--text);margin-bottom:14px;display:flex;align-items:center;gap:8px}
.tb-input{width:100%;min-height:110px;background:#fff;color:var(--text);border:1px solid var(--border);
  border-radius:10px;padding:12px 14px;font-family:'JetBrains Mono','Consolas',monospace;font-size:12.5px;
  resize:vertical;outline:none;transition:border-color .2s}
.tb-input:focus{border-color:#20a53a;box-shadow:0 0 0 3px rgba(32,165,58,.15)}
.tb-input-sm{min-height:38px;padding:10px 14px}

.tb-btn{display:inline-flex;align-items:center;gap:6px;padding:9px 18px;border:none;border-radius:9px;
  font-size:13px;font-weight:600;cursor:pointer;transition:all .2s}
.tb-btn:disabled{opacity:.45;cursor:not-allowed}
.tb-btn-primary{background:linear-gradient(135deg,#20a53a,#1a8a30);color:#fff}
.tb-btn-primary:hover:not(:disabled){transform:translateY(-1px);box-shadow:0 4px 12px rgba(32,165,58,.35)}
.tb-btn-success{background:linear-gradient(135deg,#059669,#1a8a30);color:#fff}
.tb-btn-success:hover:not(:disabled){transform:translateY(-1px);box-shadow:0 4px 12px rgba(5,150,105,.35)}
.tb-btn-outline{background:transparent;color:var(--dim);border:1px solid var(--border)}
.tb-btn-outline:hover:not(:disabled){border-color:var(--accent);color:var(--accent)}
.tb-btn-sm{padding:7px 14px;font-size:12px}
.tb-btn-green{background:linear-gradient(135deg,#059669,#1a8a30);color:#fff}
.tb-btn-green:hover:not(:disabled){transform:translateY(-1px)}

.tb-stats{display:flex;gap:12px;margin-top:16px;flex-wrap:wrap}
.tb-stat{flex:1;min-width:100px;background:#fff;border:1px solid var(--border);border-radius:11px;
  padding:14px;text-align:center}
.tb-stat-val{font-size:24px;font-weight:800;line-height:1.2}
.tb-stat-val.c-blue{color:#60a5fa}.tb-stat-val.c-green{color:#34d399}
.tb-stat-val.c-orange{color:#fbbf24}.tb-stat-val.c-purple{color:#888}
.tb-stat-lbl{font-size:11px;color:var(--dim);margin-top:4px}

.tb-progress{height:8px;background:#fff;border-radius:6px;overflow:hidden;margin-top:12px;border:1px solid var(--border)}
.tb-progress-bar{height:100%;width:0%;background:linear-gradient(90deg,#20a53a,#1a8a30,#888);
  background-size:200% 100%;animation:shimmer 2s infinite linear;transition:width .3s}
@keyframes shimmer{0%{background-position:200% 0}100%{background-position:-200% 0}}
.tb-progress-text{font-size:12px;color:var(--dim);margin-top:6px;text-align:center}

/* 表格 */
.tb-table{width:100%;border-collapse:collapse;font-size:12.5px}
.tb-table th{padding:9px 10px;text-align:left;font-weight:700;color:var(--dim);
  border-bottom:2px solid var(--border);font-size:11.5px;text-transform:uppercase;letter-spacing:.5px}
.tb-table td{padding:9px 10px;border-bottom:1px solid var(--border);color:var(--text)}
.tb-table tr:hover td{background:rgba(32,165,58,.04)}

/* 标签 */
.tag-ok{display:inline-block;padding:2px 10px;border-radius:6px;font-size:11px;font-weight:600;
  background:rgba(52,211,153,.12);color:#34d399;border:1px solid rgba(52,211,153,.25)}
.tag-fail{display:inline-block;padding:2px 10px;border-radius:6px;font-size:11px;font-weight:600;
  background:rgba(248,113,113,.12);color:#f87171;border:1px solid rgba(248,113,113,.25)}

/* 操作按钮 */
.btn-play{padding:4px 12px;border-radius:7px;border:1px solid rgba(32,165,58,.4);
  background:rgba(32,165,58,.08);color:#20a53a;cursor:pointer;font-size:11.5px;font-weight:600;
  transition:all .15s}
.btn-play:hover{background:rgba(32,165,58,.18);transform:scale(1.05)}
.btn-copy{padding:4px 10px;border-radius:7px;border:1px solid var(--border);
  background:transparent;color:var(--dim);cursor:pointer;font-size:11.5px;transition:all .15s}
.btn-copy:hover{border-color:var(--accent);color:var(--accent)}
.btn-copy.del{background:#fff;border-color:#e74c3c;color:#e74c3c}
.btn-copy.del:hover{background:#e74c3c;border-color:#e74c3c;color:#fff}

/* Toast */
#toastBox{position:fixed;top:20px;right:20px;z-index:9999;pointer-events:none}
.toast{padding:10px 20px;border-radius:10px;font-size:13px;font-weight:500;
  margin-bottom:8px;opacity:0;transform:translateX(30px);transition:all .3s;pointer-events:auto;
  box-shadow:0 4px 20px rgba(0,0,0,.3);max-width:360px}
.toast.show{opacity:1;transform:translateX(0)}
.toast-ok{background:linear-gradient(135deg,#059669,#1a8a30);color:#fff}
.toast-err{background:linear-gradient(135deg,#dc2626,#ef4444);color:#fff}
.toast-info{background:linear-gradient(135deg,#20a53a,#3b82f6);color:#fff}

/* 可展开行 */
.server-header{cursor:pointer;display:flex;align-items:center;gap:10px;padding:10px 14px;
  background:rgba(32,165,58,.06);border:1px solid rgba(32,165,58,.15);border-radius:9px;
  margin-bottom:6px;transition:all .15s;font-size:13px;font-weight:600;color:var(--text)}
.server-header:hover{background:rgba(32,165,58,.1);border-color:rgba(32,165,58,.3)}
.server-header .arrow{transition:transform .2s;font-size:11px;color:var(--dim)}
.server-header.open .arrow{transform:rotate(90deg)}
.server-channels{display:none;padding:8px 0 8px 18px}
.server-header.open + .server-channels{display:block}
.ch-row{display:flex;align-items:center;gap:8px;padding:7px 10px;border-radius:7px;
  transition:background .15s;font-size:12.5px}
.ch-row:hover{background:rgba(255,255,255,.03)}
.ch-name{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:var(--text)}
.ch-speed{min-width:58px;text-align:right;font-weight:700;font-size:12px}
.ch-url{color:var(--dim);font-family:monospace;font-size:11px;max-width:38%;
  overflow:hidden;text-overflow:ellipsis;white-space:nowrap}

/* Select */
.tb-select{padding:9px 14px;border-radius:9px;background:#fff;color:var(--text);
  border:1px solid var(--border);outline:none;font-size:13px;cursor:pointer;min-width:120px}
.tb-select:focus{border-color:#20a53a}

/* Empty state */
.empty-state{text-align:center;padding:40px 20px;color:var(--dim)}
.empty-state .icon-lg{font-size:48px;margin-bottom:12px}

/* 组播/酒店子 TAB：白底绿边绿字，选中绿底白字 */
.ids-subtabs{display:flex;gap:8px;margin:0 0 12px;flex-wrap:wrap}
.ids-subtab{padding:6px 16px;border:1px solid #20a53a;border-radius:6px;background:#fff;
  color:#20a53a;font-size:13px;font-weight:600;cursor:pointer;transition:all .15s}
.ids-subtab:hover{background:rgba(32,165,58,.08)}
.ids-subtab.active{background:#20a53a;color:#fff}
/* 查看展开行：紧跟分组行下方 */
.ids-expand>td{background:rgba(32,165,58,.04);padding:12px 14px}
.ids-expand-bar{display:flex;justify-content:space-between;align-items:center;
  flex-wrap:wrap;gap:8px;margin-bottom:8px;font-size:12.5px;font-weight:600;color:var(--text)}
.ids-expand pre{font-family:Consolas,monospace;font-size:12px;line-height:1.8;
  white-space:pre-wrap;word-break:break-all;color:var(--text);max-height:480px;
  overflow-y:auto;margin:0}

@media(max-width:720px){
  .tb-stats{flex-direction:column }
  .tb-stat{min-width:auto }
  .tb-table{font-size:11.5px }
  .tb-table th,.tb-table td{padding:7px 6px }
  .ids-subtab{padding:6px 14px}
}
</style>

<!-- Toast 容器 -->
<div id="toastBox"></div>
<!-- Tab 按钮栏 -->
<div style="display:flex;gap:10px;margin-bottom:20px;flex-wrap:wrap">
  <button id="tabBtnIptv" class="tb-tab active" onclick="switchTab('iptv')">📺 频道查询</button>
  <button id="tabBtnM3u" class="tb-tab" onclick="switchTab('m3u')">📁 组播列表/酒店列表</button>
</div>



<!-- 📺 Tab3: 酒店频道查询 (IPTV)                     -->
<!-- ════════════════════════════════════════════════ -->
<div id="tabIptv" class="tb-pane" style="display:block">
  <p id="iptvHint" style="font-size:12px;color:#fbbf24;margin:0 0 14px;padding:10px 14px;
background:rgba(251,191,36,.08);border:1px solid rgba(251,191,36,.25);border-radius:9px;
display:{{ 'block' if hint else 'none' }}">{{ hint }}</p>

  <div class="tb-card">
<div class="tb-title">📺 输入 IPTV 服务器地址</div>
<div style="display:flex;gap:10px;align-items:stretch">
  <input id="iptvServer" style="flex:1;padding:13px 16px;background:#fff;color:var(--text);
    border:2px solid var(--border);border-radius:10px;font-size:14px;font-family:'JetBrains Mono',Consolas,monospace;
    outline:none;transition:border-color .2s"
    onfocus="this.style.borderColor='#20a53a'" onblur="this.style.borderColor='var(--border)'"
    placeholder="例如: 183.2.73.7:9901" onkeydown="if(event.key==='Enter')iptvQuery()">
  <button class="tb-btn tb-btn-primary" style="padding:13px 24px;font-size:14px" onclick="iptvQuery()">🔍 查询</button>
</div>
<div id="iptvStatusBar" style="display:none;margin-top:12px;font-size:12.5px;color:var(--dim);gap:8px;align-items:center">
  <span id="iptvStatusBadge"></span>
  <span id="iptvChannelCount"></span>
</div>
<div style="display:flex;gap:8px;margin-top:10px;flex-wrap:wrap;align-items:center">
  <button class="tb-btn tb-btn-outline tb-btn-sm" onclick="iptvExport('m3u')">🎵 导出 M3U</button>
  <button class="tb-btn tb-btn-outline tb-btn-sm" onclick="iptvExport('txt')">📄 导出 TXT</button>
  <button class="tb-btn tb-btn-outline tb-btn-sm" onclick="iptvCopyAll()">📋 复制全部</button>
  <span style="margin-left:auto;font-size:12px;color:var(--dim);display:flex;align-items:center;gap:5px">
    播放器:
    <select id="iptvPlayerSel" style="padding:4px 8px;border-radius:7px;font-size:11.5px;
      background:var(--card);color:var(--text);border:1px solid var(--border);outline:none">
      <option value="potplayer">PotPlayer</option>
      <option value="vlc">VLC</option>
      <option value="mpv">MPV</option>
    </select>
  </span>
</div>
  </div>

  <div id="iptvList" style="margin-top:16px"></div>
</div>
<!-- 📁 Tab: 组播列表/酒店列表查看/导出 -->
<div id="tabM3u" class="tb-pane" style="display:none">
  <div class="tb-card">
    <div class="tb-title"><span>📁 组播列表/酒店列表</span></div>
    <p style="font-size:12px;color:var(--dim);margin:0 0 12px">组播列表按省份+运营商从公开仓库自动获取并用已选节点逐条实测，只存通的；酒店指纹组频道表来自已采集明细。整套地址走代理分组路径，已选节点自动切换后地址不变。点「查看」在该行下方展开列表。点「订阅地址」复制带密钥的 M3U 订阅地址，填进 PC/电视播放器即可自动刷新整套列表，不用再导出文件；地址别外传，泄露了点 <a href="javascript:resetSubKey()" style="color:#20a53a">重置订阅密钥</a>，旧地址立即失效。</p>
    <div class="ids-subtabs">
      <button id="idsSubMulticast" class="ids-subtab active" onclick="switchIdsKind('multicast')">组播</button>
      <button id="idsSubHotel" class="ids-subtab" onclick="switchIdsKind('hotel')">酒店</button>
    </div>
    <div id="m3uList"></div>
  </div>
</div>

<!-- ═══════════════════════════════════════════════════════════════════════════════ -->
<script>
const AUTO_TAB = "{{ autotab }}";
const AUTO_SERVER = "{{ autoserver }}";
const IDS_GROUP = {{ ids_group|tojson|safe }};

// ─── Tab 切换 ───
function switchTab(name) {
  document.querySelectorAll('.tb-pane').forEach(function(p){ p.style.display='none' });
  document.querySelectorAll('.tb-tab').forEach(function(t){ t.classList.remove('active') });
  var pane = document.getElementById('tab' + name.charAt(0).toUpperCase() + name.slice(1));
  var btn = document.getElementById('tabBtn' + name.charAt(0).toUpperCase() + name.slice(1));
  if(pane) pane.style.display = 'block';
  if(btn) btn.classList.add('active');
  if(name === 'm3u') loadM3uFiles();
}

// ─── Toast ───
function toast(msg, type) {
  type = type || 'info';
  var box = document.getElementById('toastBox');
  var el = document.createElement('div');
  el.className = 'toast toast-' + type;
  el.textContent = msg;
  box.appendChild(el);
  setTimeout(function(){ el.classList.add('show'); }, 20);
  setTimeout(function(){ el.classList.remove('show'); setTimeout(function(){ if(el.parentNode) el.parentNode.removeChild(el); }, 300); }, 3000);
}

function esc(s) { var d = document.createElement('div'); d.textContent = s; return d.innerHTML; }
function escAttr(s) { return String(s).replace(/&/g,'&amp;').replace(/"/g,'&quot;').replace(/'/g,'&#39;').replace(/</g,'&lt;').replace(/>/g,'&gt;'); }

// ─── 复制 ───
function cp(text) {
  if(navigator.clipboard) { navigator.clipboard.writeText(text).then(function(){ toast('已复制: ' + text.slice(0,40)); }); return; }
  var ta = document.createElement('textarea'); ta.value = text; ta.style.position='fixed'; ta.style.opacity='0';
  document.body.appendChild(ta); ta.select(); document.execCommand('copy'); document.body.removeChild(ta);
  toast('已复制');
}

// ─── 外部播放器调用 ───
function openInPlayer(url, name, forcePlayer) {
  if(!url) { toast('该频道无播放地址', 'error'); return; }
  var player = forcePlayer || (document.getElementById('iptvPlayerSel') ? document.getElementById('iptvPlayerSel').value : 'potplayer');
  var cmd = '';
  switch(player) {
case 'potplayer': cmd = 'potplayer://' + url; break;
case 'vlc': cmd = 'vlc://' + url; break;
case 'mpv': cmd = 'mpv://' + url; break;
default: cmd = 'potplayer://' + url;
  }
  // 用隐藏 iframe 触发协议
  var iframe = document.createElement('iframe'); iframe.style.display='none';
  iframe.src = cmd; document.body.appendChild(iframe);
  var names = {potplayer:'PotPlayer', vlc:'VLC', mpv:'MPV'};
  toast('▶ 正在用 ' + (names[player]||player) + ' 播放「' + (name||'') + '」', 'ok');
  setTimeout(function(){ if(iframe.parentNode) iframe.parentNode.removeChild(iframe); }, 2500);
}


function downloadFile(content, mime, name) {
  var blob = new Blob([content], {type: mime});
  var a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = name; a.click();
}


/* ═══════════════════════════════════════════════════════
   📺 IPTV 频道查询
   ═══════════════════════════════════════════════════════ */
var iptvChannels = [];

function fullUrl(server, u) {
  if(!u) return '';
  if(u.startsWith('http://') || u.startsWith('https://')) return u;
  var base = 'http://' + server;
  if(u.startsWith('/')) return base + u;
  return base + '/' + u;
}

function iptvQuery() {
  var server = document.getElementById('iptvServer').value.trim();
  if(!server) { toast('请输入服务器地址', 'error'); return; }
  document.getElementById('iptvStatusBadge').textContent = '⏳ 查询中...';
  document.getElementById('iptvStatusBar').style.display = 'flex';
  document.getElementById('iptvList').innerHTML = '';

  var st = 'auto';
  var url = '/ipscan/api/iptv/query?server=' + encodeURIComponent(server);
  if(st !== 'auto') url += '&source_type=' + st;

  fetch(url).then(function(r){
if(!r.ok) throw new Error('HTTP ' + r.status);
var ct = r.headers.get('content-type') || '';
if(ct.indexOf('json') === -1) throw new Error('非 JSON 响应');
return r.json();
  }).then(function(d){
if(d.code !== 0 && d.code !== undefined) {
  document.getElementById('iptvList').innerHTML = '<div class="empty-state"><div class="icon-lg">😿</div><p>' + esc(d.msg || '查询失败') + '</p></div>';
  document.getElementById('iptvStatusBadge').textContent = '❌ 查询失败';
  return;
}
var chans = [];
if(Array.isArray(d.data)) chans = d.data;
else if(d.data && Array.isArray(d.data.data)) chans = d.data.data;
iptvChannels = chans.filter(function(c){ return c && (c.name || c.url); }).map(function(c){
  return {name: c.name || '', url: fullUrl(server, c.url || ''), typename: c.typename || '', num: c.num || 0};
});

document.getElementById('iptvChannelCount').textContent = '共 ' + iptvChannels.length + ' 个频道（来源: ' + (d.source || '?') + '）';
document.getElementById('iptvStatusBadge').textContent = '✅ 查询完成';
renderIptvGrid(iptvChannels);
  }).catch(function(e){
document.getElementById('iptvList').innerHTML = '<div class="empty-state"><div class="icon-lg">😿</div><p>请求出错: ' + esc(e.message) + '</p></div>';
document.getElementById('iptvStatusBadge').textContent = '❌ 请求出错';
  });
}

function renderIptvGrid(chans) {
  var grid = document.getElementById('iptvList');
  if(!chans.length) {
grid.innerHTML = '<div class="empty-state"><div class="icon-lg">📺</div><p>暂无频道</p></div>'; return;
  }
  var html = '<div class="tb-card"><div class="tb-title" style="justify-content:space-between;flex-wrap:wrap;gap:8px"><span>📋 频道列表 (' + chans.length + ')</span></div>';
  html += '<div style="overflow-x:auto"><table class="tb-table"><thead><tr><th>#</th><th>名称</th><th>速度</th><th>地址</th><th>操作</th></tr></thead><tbody>';
  chans.forEach(function(c, i) {
var ms = c.speed_ms || 0;
var safeUrl = escAttr(c.url);
html += '<tr>';
html += '<td style="color:var(--dim)">' + (c.num || i+1) + '</td>';
html += '<td style="font-weight:600">' + esc(c.name) + '</td>';
html += '<td style="color:var(--dim);font-weight:700">' + (ms ? ms+' ms' : '-') + '</td>';
html += '<td style="font-family:monospace;font-size:11px;max-width:35%;overflow:hidden;text-overflow:ellipsis" title="' + safeUrl + '">' + esc(c.url) + '</td>';
html += '<td>';
if(c.url) {
  html += '<button class="btn-play" onclick="openInPlayer(\'' + safeUrl + '\',\'' + escAttr(c.name) + '\')">▶</button> ';
  html += '<button class="btn-copy" onclick="cp(\'' + safeUrl + '\')">📋</button>';
}
html += '</td></tr>';
  });
  html += '</tbody></table></div></div>';
  grid.innerHTML = html;
}

function iptvExport(type) {
  if(!iptvChannels.length) { toast('暂无频道', 'error'); return; }
  var content = '', mime = '', name = '';
  if(type === 'm3u') {
content = '#EXTM3U\n' + iptvChannels.map(function(c){ return '#EXTINF:-1,' + c.name + '\n' + c.url; }).join('\n');
mime = 'audio/x-mpegurl'; name = 'channels.m3u';
  } else {
content = iptvChannels.map(function(c){ return c.name + ',' + c.url; }).join('\n');
mime = 'text/plain'; name = 'channels.txt';
  }
  downloadFile(content, mime, name);
  toast('已导出 ' + name, 'ok');
}

// ─── 组播列表/酒店列表：子 TAB + 行下展开查看 ───
var idsKind = 'multicast';       // 当前子 TAB：multicast | hotel
var idsItems = [];               // 状态接口缓存（两类都在，按 kind 过滤显示）
var idsOpenGroup = '';           // 当前展开的分组（手风琴，同时只开一个）
var idsOpenLines = [];           // 展开分组的频道行
var idsOpenSelected = '';
var m3uPollTimer = null;
function switchIdsKind(kind) {
  idsKind = kind;
  document.getElementById('idsSubMulticast').classList.toggle('active', kind === 'multicast');
  document.getElementById('idsSubHotel').classList.toggle('active', kind === 'hotel');
  renderIdsTable();
}
function loadM3uFiles() {
  var box = document.getElementById('m3uList');
  if(!box) return;
  fetch('/ipscan/api/multicast_ids').then(function(r){return r.json();}).then(function(d){
    if(!d.ok){ box.innerHTML = '<div class="empty-state"><div class="icon-lg">⚠️</div><p>'+esc(d.error||'加载失败')+'</p></div>'; return; }
    idsItems = d.items || [];
    renderIdsTable();
    if(m3uPollTimer){ clearTimeout(m3uPollTimer); m3uPollTimer = null; }
    if(idsItems.some(function(it){ return it.refreshing; }))
      m3uPollTimer = setTimeout(loadM3uFiles, 4000);
  }).catch(function(e){ box.innerHTML = '<div class="empty-state"><div class="icon-lg">⚠️</div><p>'+esc(e.message)+'</p></div>'; });
}
function renderIdsTable() {
  var box = document.getElementById('m3uList');
  if(!box) return;
  var items = idsItems.filter(function(it){ return it.kind === idsKind; });
  if(!items.length){
    box.innerHTML = '<div class="empty-state"><div class="icon-lg">📂</div><p>'
      + (idsKind === 'hotel' ? '暂无酒店指纹组（酒店采集入库后自动出现）'
                             : '暂无组播分组（先有 UDP 节点后自动出现）') + '</p></div>';
    return;
  }
  var html = '<div style="overflow-x:auto"><table class="tb-table"><thead><tr><th>分组</th><th>频道数</th><th>来源</th><th>更新时间</th><th>已选节点</th><th>操作</th></tr></thead><tbody>';
  items.forEach(function(it){
    var safe = escAttr(it.group);
    var open = (it.group === idsOpenGroup);
    html += '<tr><td style="font-weight:600">'+esc(it.group)+(it.kind==='hotel'&&it.hotels?' <span style="color:var(--dim);font-weight:400">('+it.hotels+'家)</span>':'')+'</td>';
    html += '<td>'+(it.exists?it.channels:'—')+'</td>';
    html += '<td style="color:var(--dim)">'+esc(it.source||(it.has_source?'待自动获取':'无公开源'))+(it.error?'<div style="color:#e74c3c;font-size:11px">'+esc(it.error)+'</div>':'')+'</td>';
    html += '<td style="color:var(--dim)">'+esc(it.updated_at||'—')+'</td>';
    html += '<td style="font-family:monospace;font-size:11px">'+esc(it.selected||'—')+'</td><td style="white-space:nowrap">';
    if(it.kind==='multicast'){
      html += '<button class="btn-copy" data-group="'+safe+'" '+(it.refreshing?'disabled':'')+' onclick="refreshIds(this.dataset.group)">'+(it.refreshing?'⏳ 刷新中':'🔄 立即刷新')+'</button> ';
    }
    html += '<button class="btn-copy" data-group="'+safe+'" onclick="viewIds(this.dataset.group)">'+(open?'▲ 收起':'👁 查看')+'</button> ';
    html += '<button class="btn-copy" data-group="'+safe+'" onclick="exportIds(this.dataset.group,\'m3u\')">M3U</button> ';
    html += '<button class="btn-copy" data-group="'+safe+'" onclick="exportIds(this.dataset.group,\'txt\')">TXT</button>';
    html += ' <button class="btn-copy" data-group="'+safe+'" onclick="copySub(this.dataset.group)">🔗 订阅地址</button>';
    html += '</td></tr>';
    if(open){
      html += '<tr class="ids-expand"><td colspan="6">'
        + '<div class="ids-expand-bar"><span>'+esc(it.group)+'（'+idsOpenLines.length+' 条'
        + (idsOpenSelected ? ' · 已选 '+esc(idsOpenSelected) : '')+'）</span><span>'
        + '<button class="btn-copy" data-group="'+safe+'" onclick="copyIdsView(this.dataset.group)">📋 复制全部</button> '
        + '<button class="btn-copy" data-group="'+safe+'" onclick="exportIds(this.dataset.group,\'m3u\')">🎵 导出 M3U</button> '
        + '<button class="btn-copy" data-group="'+safe+'" onclick="exportIds(this.dataset.group,\'txt\')">📄 导出 TXT</button>'
        + '</span></div><pre>'
        + esc(idsOpenLines.length
            ? idsOpenLines.map(function(l){ return l.name + ',' + l.url; }).join('\n')
            : '暂无频道（组播请先立即刷新自动获取，酒店需先采集入库）')
        + '</pre></td></tr>';
    }
  });
  html += '</tbody></table></div>';
  box.innerHTML = html;
}
function refreshIds(group) {
  fetch('/ipscan/api/multicast_ids/refresh', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({group: group})})
    .then(function(r){return r.json();}).then(function(d){
      toast(d.msg || d.error || '已开始刷新', d.ok ? 'ok' : 'error');
      loadM3uFiles();
    }).catch(function(e){ toast(e.message,'error'); });
}
function viewIds(group) {
  if(group === idsOpenGroup){  // 再次点击收起
    idsOpenGroup = ''; idsOpenLines = []; idsOpenSelected = '';
    renderIdsTable();
    return;
  }
  fetch('/ipscan/api/multicast_ids/view?group=' + encodeURIComponent(group)).then(function(r){return r.json();}).then(function(d){
    if(!d.ok){ toast(d.error||'加载失败','error'); return; }
    idsOpenGroup = d.group; idsOpenLines = d.lines || []; idsOpenSelected = d.selected || '';
    // 旧 ids_group 跳转：自动切到对应子 TAB 再展开
    var kind = d.group.indexOf('酒店组-') === 0 ? 'hotel' : 'multicast';
    if(kind !== idsKind) switchIdsKind(kind); else renderIdsTable();
  }).catch(function(e){ toast(e.message,'error'); });
}
function copyIdsView(group) {
  if(group !== idsOpenGroup || !idsOpenLines.length){ toast('暂无频道','error'); return; }
  cp(idsOpenLines.map(function(l){ return l.name + ',' + l.url; }).join('\n'));
}
function exportIds(group, fmt) {
  window.location.href = '/ipscan/api/multicast_ids/export?group=' + encodeURIComponent(group) + '&format=' + fmt;
}
function copySub(group) {
  fetch('/ipscan/api/subscription?group=' + encodeURIComponent(group))
    .then(function(r){return r.json();}).then(function(d){
      if(!d.ok){ toast(d.error||'获取订阅地址失败','error'); return; }
      cp(d.m3u);
      toast('订阅地址已复制，填进播放器的 M3U 订阅即可自动刷新', 'ok');
    }).catch(function(e){ toast(e.message,'error'); });
}
function resetSubKey() {
  if(!confirm('重置后所有旧订阅地址立即失效，播放器里要重新填新地址。确定重置？')) return;
  fetch('/ipscan/api/subscription/reset', {method:'POST'})
    .then(function(r){return r.json();}).then(function(d){
      toast(d.msg || d.error || '已重置', d.ok ? 'ok' : 'error');
    }).catch(function(e){ toast(e.message,'error'); });
}

function iptvCopyAll() {
  if(!iptvChannels.length) { toast('暂无频道', 'error'); return; }
  cp(iptvChannels.map(function(c){ return c.name + ',' + c.url; }).join('\n'));
  toast('已复制 ' + iptvChannels.length + ' 个频道', 'ok');
}




/* ═══════════════════════════════════════════════════════
   自动初始化
   ═══════════════════════════════════════════════════════ */
(function(){
  if(AUTO_TAB) switchTab(AUTO_TAB);
  if(IDS_GROUP) viewIds(IDS_GROUP);
  if(AUTO_SERVER) {
var si = document.getElementById('iptvServer');
if(si) { si.value = AUTO_SERVER; iptvQuery(); }
  }
})();
</script>
</div>
'''




# ═══════════════════════════════════════════════════════
#  整合入口：初始化数据目录 / 种子组播ID / 默认配置 / 扫描线程 / CSRF 注入
# ═══════════════════════════════════════════════════════
def init_ipscan():
    """首次启动准备 data/ipscan/：组播ID 种子、默认扫描任务配置。幂等。"""
    os.makedirs(M3U_DIR, exist_ok=True)
    if not os.listdir(M3U_DIR) and os.path.isdir(SEED_M3U_DIR):
        for fn in sorted(os.listdir(SEED_M3U_DIR)):
            if fn.endswith('.txt'):
                shutil.copyfile(os.path.join(SEED_M3U_DIR, fn),
                                os.path.join(M3U_DIR, fn))
        logger.info('已播种组播ID文件到 %s', M3U_DIR)
    if not os.path.exists(CONFIG_FILE):
        try:
            import scanner
            scanner.create_default_config(CONFIG_FILE)
        except Exception as e:
            logger.warning('生成 ipscan 默认配置失败: %s', e)


_scanner_started = False
_scanner_start_lock = threading.Lock()


def start_scanner():
    """随 Quake360 启动扫描后台线程（ENABLE_SCANNER=0 可关）。只启动一次。"""
    global _scanner_started
    if not ENABLE_SCANNER:
        logger.info('[ipscan] 扫描器已禁用 (ENABLE_SCANNER=0)')
        return
    with _scanner_start_lock:
        if _scanner_started:
            return
        _scanner_started = True
    t = threading.Thread(target=_run_scanner_loop, daemon=True, name='ipscan-scanner')
    t.start()
    logger.info('[ipscan] 后台扫描线程已启动（间隔 %s 分钟）', SCAN_INTERVAL // 60)


@bp.after_request
def _inject_csrf(resp):
    """给 ipscan 页面注入 CSRF：fetch 自动带 X-CSRFToken 头，POST 表单自动补隐藏字段。

    主应用 csrf_protect 对所有非安全方法统一校验；ipscan 内嵌页面没有逐个
    写令牌，这里在响应层统一注入，与 Quake360 现有机制一致。"""
    if resp.mimetype != 'text/html':
        return resp
    token = session.get('csrf_token')
    if not token:
        return resp
    html = resp.get_data(as_text=True)
    if '</body>' not in html:
        return resp
    script = (
        '<script>(function(){var T=' + json.dumps(token) + ';'
        'var of=window.fetch;window.fetch=function(u,o){o=o||{};'
        'var m=(o.method||"GET").toUpperCase();'
        'if(m!=="GET"&&m!=="HEAD"){o.headers=Object.assign({},o.headers,{"X-CSRFToken":T});}'
        'return of(u,o);};'
        'document.addEventListener("DOMContentLoaded",function(){'
        'document.querySelectorAll("form").forEach(function(f){'
        'if((f.method||"get").toLowerCase()==="post"&&!f.querySelector("input[name=csrf_token]")){'
        'var i=document.createElement("input");i.type="hidden";i.name="csrf_token";i.value=T;'
        'f.appendChild(i);}});});})();</script>'
    )
    resp.set_data(html.replace('</body>', script + '</body>', 1))
    return resp
