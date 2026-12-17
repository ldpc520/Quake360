"""组播ID列表自动获取：按省份+运营商从公开仓库拉取频道表。

来源（2026-12-18 核实实际路径/格式）：
- 广东电信专用：Tzwcard/ChinaTelecom-GuangdongIPTV-RTP-List（master）
  GuangdongIPTV_rtp_all.m3u，#EXTINF + rtp://239.77.x.x:5146；
- 各省/运营商：xisohi/CHINA-IPTV（main）Multicast/<拼音>/<telecom|unicom|
  mobile|broadent>.txt，格式「频道名,rtp://组播IP:端口」+ #genre# 分组行；
- 兜底：imDazui/Tvlist-awesome-m3u-m3u8（master）m3u/<省份><运营商>组播.m3u
  等命名变体（文件不存在 404 自动跳过）。

拉取多源兜底：国内 GitHub 镜像优先，raw.githubusercontent 最后；
任一源解析出频道即用。解析只认组播地址（224.0.0.0/4），去重后
由调用方用已选节点逐条实测、只存通的，生成本地列表，断源时
本地列表继续可用。
"""
import ipaddress
import re
from urllib.parse import quote

# 省份 -> xisohi/CHINA-IPTV 的 Multicast 子目录（拼音）。
# 台湾/香港/澳门该仓无目录，不在此表 -> 无公开源，明确提示。
PROVINCE_PINYIN = {
    '北京': 'beijing', '天津': 'tianjin', '上海': 'shanghai', '重庆': 'chongqing',
    '河北': 'hebei', '山西': 'shanxi', '辽宁': 'liaoning', '吉林': 'jilin',
    '黑龙江': 'heilongjiang', '江苏': 'jiangsu', '浙江': 'zhejiang',
    '安徽': 'anhui', '福建': 'fujian', '江西': 'jiangxi', '山东': 'shandong',
    '河南': 'henan', '湖北': 'hubei', '湖南': 'hunan', '广东': 'guangdong',
    '广西': 'guangxi', '海南': 'hainan', '四川': 'sichuan', '贵州': 'guizhou',
    '云南': 'yunnan', '西藏': 'xizang', '陕西': 'shaanxi', '甘肃': 'gansu',
    '青海': 'qinghai', '宁夏': 'ningxia', '新疆': 'xinjiang',
    '内蒙古': 'neimenggu',
}
OPERATOR_FILE = {'电信': 'telecom', '联通': 'unicom', '移动': 'mobile',
                 '广电': 'broadent'}
_PROVINCES = tuple(sorted(PROVINCE_PINYIN, key=len, reverse=True))

# 国内镜像前缀（拼在 raw URL 前），raw 本身最后兜底
_MIRRORS = ('https://gh-proxy.com/', 'https://ghfast.top/',
            'https://mirror.ghproxy.com/')


def parse_group(group):
    """统一分组名 -> (省份, 运营商)；解析不了返回 None。

    只认「省份+运营商」精确形态（广东电信/内蒙古联通），酒店指纹组、
    城市名、铁通（无公开源目录）等返回 None。
    """
    g = re.sub(r'\s+', '', str(group or ''))
    for prov in _PROVINCES:
        if g.startswith(prov):
            op = g[len(prov):]
            if op in OPERATOR_FILE:
                return prov, op
            return None
    return None


def _raw_url(repo, branch, path):
    return ('https://raw.githubusercontent.com/' + repo + '/' + branch
            + '/' + quote(path, safe='/'))


def _with_mirrors(url):
    return [m + url for m in _MIRRORS] + [url]


def sources_for_group(group):
    """分组 -> [{name, urls:[镜像..., raw]}]，按优先顺序；无公开源返回 []。"""
    parsed = parse_group(group)
    if not parsed:
        return []
    prov, op = parsed
    sources = []
    if (prov, op) == ('广东', '电信'):
        sources.append({
            'name': 'Tzwcard/ChinaTelecom-GuangdongIPTV-RTP-List',
            'urls': _with_mirrors(_raw_url(
                'Tzwcard/ChinaTelecom-GuangdongIPTV-RTP-List', 'master',
                'GuangdongIPTV_rtp_all.m3u')),
        })
    sources.append({
        'name': 'xisohi/CHINA-IPTV',
        'urls': _with_mirrors(_raw_url(
            'xisohi/CHINA-IPTV', 'main',
            f'Multicast/{PROVINCE_PINYIN[prov]}/{OPERATOR_FILE[op]}.txt')),
    })
    # imDazui 命名不统一，逐个变体试（404 跳过）
    for fname in (f'{prov}{op}组播.m3u', f'{prov}{op}IPTV组播.m3u',
                  f'{prov}{op}udp组播.m3u', f'{prov}{op}rtp组播.m3u',
                  f'{prov}{op}.m3u'):
        sources.append({
            'name': 'imDazui/Tvlist-awesome-m3u-m3u8',
            'urls': _with_mirrors(_raw_url(
                'imDazui/Tvlist-awesome-m3u-m3u8', 'master', 'm3u/' + fname)),
        })
    return sources


_MCAST_RE = re.compile(
    r'(?:rtp|udp)://(\d{1,3}(?:\.\d{1,3}){3}):(\d{1,5})'
    r'|https?://[^/\s,]+/udp/(\d{1,3}(?:\.\d{1,3}){3}):(\d{1,5})',
    re.IGNORECASE)


def _valid_multicast(ip, port):
    try:
        addr = ipaddress.ip_address(ip)
    except ValueError:
        return False
    return addr.is_multicast and 1 <= int(port) <= 65535


def parse_multicast_list(text):
    """解析公开列表文本 -> [(频道名, '组播IP:端口'), ...]，去重保序。

    支持 m3u（#EXTINF 属性,频道名 + rtp:// 地址行）与 txt
    （频道名,rtp:// 地址 / 频道名,http://ip:prot/udp/组播ID）；
    #genre# 分组行、空地址行、非组播地址跳过。同名不同组播ID
    （备线）保留，同名同ID 去重。
    """
    channels = []
    seen = set()
    pending_name = ''
    for raw_line in str(text or '').splitlines():
        line = raw_line.strip().lstrip('﻿')
        if not line:
            continue
        if line.startswith('#EXTINF'):
            # 频道名在最后一个逗号后（属性里也可能有逗号）
            pending_name = line.rsplit(',', 1)[-1].strip() if ',' in line else ''
            continue
        if line.startswith('#'):
            continue
        m = _MCAST_RE.search(line)
        if not m:
            pending_name = ''
            continue
        ip = m.group(1) or m.group(3)
        port = m.group(2) or m.group(4)
        if not _valid_multicast(ip, port):
            pending_name = ''
            continue
        if pending_name:
            name = pending_name
        else:
            # txt 行：频道名在第一个逗号前；#genre# 已被地址正则挡掉
            name = line.split(',', 1)[0].strip() if ',' in line else ''
        pending_name = ''
        name = re.sub(r'[,\r\n]+', ' ', name).strip()
        if not name or name.endswith('#genre#'):
            continue
        cid = f'{ip}:{port}'
        if (name, cid) in seen:
            continue
        seen.add((name, cid))
        channels.append((name, cid))
    return channels


def _fetch_text(url, timeout=20):
    import requests
    resp = requests.get(url, timeout=timeout, headers={
        'User-Agent': 'Mozilla/5.0 (compatible; Quake360/1.2.10)'})
    if resp.status_code != 200:
        raise IOError(f'HTTP {resp.status_code}')
    raw = resp.content or b''
    for enc in ('utf-8-sig', 'gb18030'):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode('utf-8', errors='ignore')


def fetch_group_channels(group, fetch_fn=None):
    """按源顺序拉取并解析分组频道表。

    返回 (channels, source_name, error)：成功 channels 非空、error=''；
    无公开源/全部拉取失败 channels=[]、error 说明原因。
    fetch_fn(url)->text 可注入（测试用假源）。
    """
    sources = sources_for_group(group)
    if not sources:
        return [], '', f'分组「{group}」无公开组播源（仅省份+电信/联通/移动/广电支持自动获取）'
    fetch = fetch_fn or _fetch_text
    errors = []
    for src in sources:
        for url in src['urls']:
            try:
                channels = parse_multicast_list(fetch(url))
            except Exception as e:
                errors.append(f"{src['name']}: {type(e).__name__} {e}")
                continue
            if channels:
                return channels, src['name'], ''
            errors.append(f"{src['name']}: 解析到 0 个频道")
    return [], '', '公开源全部拉取失败：' + '；'.join(errors[:4])
