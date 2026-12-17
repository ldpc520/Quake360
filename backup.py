"""配置备份/恢复：导出 zip / 导入恢复（防 zip-slip，恢复前自动备份）。

备份内容：主 config.ini（含 api_key 与密码哈希，妥善保管）、
data/ipscan/config.ini、组播ID/*.txt、选中节点与节点结果文件。
不含 .secret_key（会话密钥，换机自动生成新的即可）。
"""
import io
import os
import re
import zipfile
from datetime import datetime

BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE, 'data')
IPSCAN_DIR = os.path.join(DATA_DIR, 'ipscan')

# 允许恢复的条目白名单：arcname -> 目标相对路径（相对 BASE）
_FIXED = {
    'config.ini': None,  # 特殊：写到 config_manager.CONFIG_PATH
    'ipscan/config.ini': 'data/ipscan/config.ini',
    'ipscan/fail_count.ini': 'data/ipscan/fail_count.ini',
    'ipscan/history_ip.txt': 'data/ipscan/history_ip.txt',
    'ipscan/switch_log.jsonl': 'data/ipscan/switch_log.jsonl',
}
_PATTERNS = [
    (re.compile(r'^ipscan/组播ID/[^/]+\.txt$'), 'data/ipscan/组播ID/'),
    (re.compile(r'^ipscan/(?:udp|hls)_[^/]+\.(?:txt|json)$'), 'data/ipscan/'),
]
_MAX_TOTAL = 20 * 1024 * 1024
_MAX_ENTRIES = 500


def _collect_files():
    """[(磁盘路径, arcname)] 待备份文件。"""
    from config_manager import CONFIG_PATH
    files = []
    if os.path.exists(CONFIG_PATH):
        files.append((CONFIG_PATH, 'config.ini'))
    ipscan_cfg = os.path.join(IPSCAN_DIR, 'config.ini')
    if os.path.exists(ipscan_cfg):
        files.append((ipscan_cfg, 'ipscan/config.ini'))
    for name in ('fail_count.ini', 'history_ip.txt', 'switch_log.jsonl'):
        p = os.path.join(IPSCAN_DIR, name)
        if os.path.exists(p):
            files.append((p, f'ipscan/{name}'))
    m3u = os.path.join(IPSCAN_DIR, '组播ID')
    if os.path.isdir(m3u):
        for fn in sorted(os.listdir(m3u)):
            if fn.endswith('.txt'):
                files.append((os.path.join(m3u, fn), f'ipscan/组播ID/{fn}'))
    if os.path.isdir(IPSCAN_DIR):
        for fn in sorted(os.listdir(IPSCAN_DIR)):
            if re.match(r'^(?:udp|hls)_.+\.(?:txt|json)$', fn):
                files.append((os.path.join(IPSCAN_DIR, fn), f'ipscan/{fn}'))
    return files


def build_backup_zip():
    """返回备份 zip 字节。"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w', zipfile.ZIP_DEFLATED) as z:
        for path, arc in _collect_files():
            z.write(path, arc)
    return buf.getvalue()


def _target_for(arcname):
    """校验条目名并返回目标绝对路径；非法返回 None。"""
    name = arcname.replace('\\', '/')
    if name.startswith('/') or '..' in name.split('/'):
        return None
    if name in _FIXED:
        if name == 'config.ini':
            from config_manager import CONFIG_PATH
            return CONFIG_PATH
        return os.path.join(BASE, _FIXED[name])
    for pattern, prefix in _PATTERNS:
        if pattern.match(name):
            return os.path.join(BASE, prefix, os.path.basename(name))
    return None


def restore_backup_zip(data):
    """从 zip 字节恢复。恢复前自动备份当前配置到 data/backups/。

    返回 (恢复文件数, 自动备份路径)。非法 zip/条目抛 ValueError。
    """
    try:
        z = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        raise ValueError('不是有效的 zip 文件')
    entries = [i for i in z.infolist() if not i.is_dir()]
    if not entries:
        raise ValueError('备份包为空')
    if len(entries) > _MAX_ENTRIES:
        raise ValueError('备份包文件过多')
    if sum(i.file_size for i in entries) > _MAX_TOTAL:
        raise ValueError('备份包过大')
    plan = []
    for info in entries:
        target = _target_for(info.filename)
        if target is None:
            raise ValueError(f'备份包含不允许的文件：{info.filename}')
        plan.append((info, target))
    # 恢复前自动备份当前
    backup_dir = os.path.join(DATA_DIR, 'backups')
    os.makedirs(backup_dir, exist_ok=True)
    stamp = datetime.now().strftime('%Y%m%d-%H%M%S')
    auto_path = os.path.join(backup_dir, f'backup-before-restore-{stamp}.zip')
    with open(auto_path, 'wb') as f:
        f.write(build_backup_zip())
    for info, target in plan:
        os.makedirs(os.path.dirname(target), exist_ok=True)
        tmp = target + '.restore-tmp'
        with open(tmp, 'wb') as f:
            f.write(z.read(info.filename))
        os.replace(tmp, target)
    return len(plan), auto_path
