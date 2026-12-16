"""Quake 360 网络空间测绘 抓取器

通过官方 API (https://quake.360.net/api/v3) 检索 udpxy 服务资产。
鉴权：请求头 X-QuakeToken = API key（在 quake.360.net 账号设置里生成）。
免费账户：每月约 6000 次查询额度，单次最多 50 条/页（size <= 50）。

对外接口：
  build_query(province_kw, service_query, geo_field) -> DSL 查询串
  scrape_region(province_kw, api_key, page_size=50, max_pages=1,
                service_query='service.http.server:"udpxy"',
                geo_field='province_cn', session=None, timeout=15) -> [(ip, port), ...]
  make_session(api_key) -> requests.Session
  get_user_info(api_key) -> (ok, message, info_dict)
  check_quake(api_key) -> (ok, message, credits_left)   # 旧版兼容
"""
import ipaddress
import json
import re
import time
import requests
from datetime import datetime, timedelta, timezone
import logging

from netguard import is_public_ip, read_capped, safe_requests_get
logger = logging.getLogger(__name__)

QUAKE_API = "https://quake.360.net/api/v3"
SEARCH_EP = QUAKE_API + "/search/quake_service"
INFO_EP = QUAKE_API + "/user/info"
TIMEOUT = 15


def build_query(province_kw, service_query='service.http.server:"udpxy"',
                geo_field='province_cn'):
    """构造 Quake DSL 查询串。例如：
       service.http.server:"udpxy" AND province_cn:"广东"
    """
    kw = (province_kw or '').strip()
    if kw:
        return f'{service_query} AND {geo_field}:"{kw}"'
    return service_query


def make_session(api_key):
    s = requests.Session()
    s.headers.update({
        'X-QuakeToken': api_key or '',
        'User-Agent': 'Mozilla/5.0 (compatible; iptv-collector/1.0)',
        'Content-Type': 'application/json',
    })
    return s


def _valid_ip_port(ip, port):
    """Quake 资产 ip:port 合法性：必须是合法公网 IP（私网/保留地址不采集，
    也避免后续验证去请求内网）+ 合法端口。"""
    if not ip or port is None:
        return False
    try:
        ipaddress.ip_address(str(ip).strip())
        p = int(port)
    except (TypeError, ValueError):
        return False
    return is_public_ip(str(ip).strip()) and 1 <= p <= 65535


# 英文 ISP → 中文（命中其中任一关键字即翻译，按顺序匹配，越靠前优先级越高）
_ISP_CN_MAP = (
    (('china telecom', 'chinanet', '电信'), '中国电信'),
    (('china mobile',), '中国移动'),
    (('china unicom',), '中国联通'),
    (('tietong', '铁通'), '中国铁通'),
    (('china education', 'cernet'), '中国教育网'),
    (('china broadnet',), '中国广电'),
    (('dr.peng', 'dr peng', 'pengbo', '鹏博士'), '鹏博士'),
    (('great wall', '长城宽带', 'gwbn'), '长城宽带'),
)


def _translate_isp(s):
    """英文/拼音 org 字段映射成中文 ISP。命中常见名才翻译；
    未命中且仍含拉丁字母的英文组织名（如 Alibaba Cloud、广电网络公司）
    在列表里会显得突兀，直接返回空，只保留中文归属地。"""
    if not s:
        return ''
    low = s.lower()
    for keys, cn in _ISP_CN_MAP:
        for k in keys:
            if k in low:
                return cn
    # 仍未命中且包含英文字母：认为是未映射的英文组织名，不显示
    if re.search(r'[a-zA-Z]', s):
        return ''
    return s


def _extract_geo_isp(it):
    """从 Quake 单条资产提取 归属地(province/city) 与 运营商(org)。"""
    loc = it.get('location') or {}
    province = loc.get('province_cn') or it.get('province_cn') or ''
    city = loc.get('city_cn') or it.get('city_cn') or ''
    geo_parts = []
    if province:
        geo_parts.append(province)
    if city and city != province:
        geo_parts.append(city)
    geo = ' '.join(geo_parts).strip()
    isp = (it.get('org') or it.get('organization') or '').strip()
    return geo, _translate_isp(isp)


def _parse_items(items):
    """返回 [(ip, port, geo, isp), ...]，geo/isp 为 IP 的归属地与运营商。"""
    out = []
    for it in (items or []):
        ip = it.get('ip')
        port = it.get('port')
        if _valid_ip_port(ip, port):
            geo, isp = _extract_geo_isp(it)
            out.append((str(ip).strip(), int(port), geo, isp))
    return out


def _compute_time_range(window_months):
    """返回 (start_time, end_time) 字符串（UTC，格式 YYYY-MM-DD HH:MM:SS）。
    window_months<=0 表示不限制，返回 (None, None)。"""
    if not window_months or window_months <= 0:
        return None, None
    now = datetime.now(timezone.utc)
    start = now - timedelta(days=int(window_months) * 30)
    fmt = '%Y-%m-%d %H:%M:%S'
    return start.strftime(fmt), now.strftime(fmt)


def scrape_region(province_kw, api_key, page_size=50, max_pages=1,
                  service_query='service.http.server:"udpxy"',
                  geo_field='province_cn', session=None, timeout=TIMEOUT,
                  window_months=6):
    query = build_query(province_kw, service_query, geo_field)
    return scrape_query(query, api_key, page_size=page_size, max_pages=max_pages,
                        session=session, timeout=timeout, window_months=window_months)


def fill_query(template, province='', city='', country=''):
    """把来源查询模板里的占位符替换成实际值，并剔除未提供的 {city}/{country} 片段。
    例： 'response:"x" AND province_cn:"{province}"' + province='广东'
        -> 'response:"x" AND province_cn:"广东"'
    """
    subs = {'{province}': province, '{city}': city, '{country}': country}
    q = template
    for k, v in subs.items():
        if v:
            q = q.replace(k, v)
    # 去掉仍然带占位符的 AND field:"{x}" 片段（该维度未提供）
    q = re.sub(r'\s*AND\s+\w+:"\{?(?:province|city|country)\}?"', '', q)
    q = re.sub(r'\s*AND\s+\w+:"\{\w+\}"', '', q)
    return q.strip()


def scrape_query(query, api_key, page_size=50, max_pages=1,
                 session=None, timeout=TIMEOUT, window_months=6):
    """用完整 DSL 查询串检索 Quake，返回 [(ip, port, geo, isp), ...]。"""
    if not api_key:
        logger.warning('[quake] 未配置 api_key，无法抓取。请在 config.ini [quake] 填写 '
              'api_key（于 quake.360.net 账号设置生成）。')
        return []
    own_session = session is None
    s = session or make_session(api_key)
    # 确保 session 带有鉴权头（共享 session 时也可能已设置）
    s.headers['X-QuakeToken'] = api_key

    logger.info(f'[quake] 查询: {query}')
    size = max(1, min(int(page_size), 50))
    max_pages = max(1, int(max_pages))
    start_time, end_time = _compute_time_range(window_months)
    if start_time:
        logger.info(f'[quake] 时间窗口: {start_time} ~ {end_time}')

    all_pairs = []
    seen = set()
    page = 0
    retries = 0
    max_retries = 3  # 单页限流最多重试次数，避免无限等待耗尽额度
    while page < max_pages:
        start = page * size
        body = {'query': query, 'start': start, 'size': size, 'ignore_cache': False}
        if start_time:
            body['start_time'] = start_time
        if end_time:
            body['end_time'] = end_time
        try:
            r = s.post(SEARCH_EP, json=body, timeout=timeout, stream=True)
        except Exception as e:
            logger.warning(f'[quake] 请求异常: {type(e).__name__} {e}')
            break

        if r.status_code == 429:
            try:
                reset = int(r.headers.get('X-RateLimit-Reset', '5'))
            except ValueError:
                reset = 5
            r.close()
            wait = max(1, reset if 0 < reset < 3600 else 5)
            retries += 1
            if retries > max_retries:
                logger.warning(f'[quake] 限流重试 {max_retries} 次仍失败，跳过第 {page + 1}/{max_pages} 页')
                page += 1
                retries = 0
                continue
            logger.warning(f'[quake] 触发限流，等待 {wait}s 后重试第 {page + 1}/{max_pages} 页')
            time.sleep(wait)
            continue  # while 循环的 continue 不会推进 page，即重试同一页

        if r.status_code == 401:
            r.close()
            logger.error('[quake] API key 无效或未授权（401）。请检查 config.ini [quake] 的 api_key。')
            break

        try:
            raw, truncated = read_capped(r, 5 * 1024 * 1024)
            if truncated:
                logger.error('[quake] 响应体超过 5MB 上限，放弃本页')
                break
            data = json.loads(raw.decode('utf-8', 'replace'))
        except Exception:
            logger.error('[quake] 响应非 JSON 或读取失败')
            break
        finally:
            r.close()

        if data.get('code', -1) != 0:
            logger.error(f'[quake] 查询失败: code={data.get("code")} message={data.get("message")}')
            break

        items = data.get('data') or []
        for ip, port, geo, isp in _parse_items(items):
            key = (ip, port)
            if key not in seen:
                seen.add(key)
                all_pairs.append((ip, port, geo, isp))

        if not items or len(items) < size:
            break  # 已是最后一页
        page += 1
        retries = 0

    if own_session:
        s.close()
    return all_pairs


def _decode_best(raw, explicit_encoding=None):
    """对酒店接口返回的原始字节做最佳解码。

    优先尝试中文编码（GBK/GB18030/UTF-8），避免 GBK 字节流被 HTTP 默认的
    ISO-8859-1 错误解码成乱码。若多种编码都能"成功"，则按"中文字符最多、
    乱码指示符最少"打分选出最优。
    """
    candidates = []
    if explicit_encoding and explicit_encoding.lower() not in ('iso-8859-1', 'latin-1'):
        candidates.append(explicit_encoding)
    # IPTV 酒店接口常见 GBK；亦有 UTF-8
    candidates.extend(['gbk', 'gb18030', 'utf-8', 'iso-8859-1'])

    results = []
    seen = set()
    for enc in candidates:
        if not enc or enc.lower() in seen:
            continue
        seen.add(enc.lower())
        try:
            results.append((enc, raw.decode(enc)))
        except (UnicodeDecodeError, LookupError):
            continue

    if not results:
        return raw.decode('utf-8', errors='replace')

    def score(text):
        # 中文字符权重高；扣除常见"乱码指示符"（GBK 被 latin-1 错误解码时会出现）
        chinese = sum(1 for ch in text if '\u4e00' <= ch <= '\u9fff')
        garbage = sum(1 for ch in text if ch in (
            'ÃÂÄÅÆÇÈÉÊËÌÍÎÏÐÑÒÓÔÕÖØÙÚÛÜÝÞß'
            'ãáâäåæçèéêëìíîïðñòóôõöøùúûüýþÿ'
        ))
        return chinese * 10 - garbage

    results.sort(key=lambda x: score(x[1]), reverse=True)
    return results[0][1]


def fetch_text(url, timeout=TIMEOUT):
    """GET 文本，自动识别 utf-8 / gbk / gb18030 解码（酒店接口常出现乱码）。

    经 netguard 安全请求：只允许公网 http/https、重定向逐跳校验、
    响应体上限 5MB（超限放弃）。返回解码后的文本或 None。"""
    r = safe_requests_get(url, timeout=timeout, max_bytes=5 * 1024 * 1024)
    if r is None:
        logger.warning(f'[channel] 请求失败或被安全校验拦截 {url}')
        return None
    if r.status_code != 200:
        logger.info(f'[channel] 非 200 响应 {url}: {r.status_code}')
        return None
    if r.truncated:
        logger.warning(f'[channel] 响应体超过 5MB 上限，放弃 {url}')
        return None
    encoding = None
    ctype = r.headers.get('Content-Type') or ''
    m = re.search(r'charset=([\w.-]+)', ctype)
    if m:
        encoding = m.group(1)
    return _decode_best(r.content, encoding)


def fetch_json(url, timeout=TIMEOUT):
    """GET 并解析 JSON，返回 dict/list 或 None。"""
    text = fetch_text(url, timeout)
    if text is None:
        return None
    try:
        return json.loads(text)
    except Exception as e:
        logger.warning(f'[channel] JSON 解析失败 {url}: {e}')
        return None


def replace_default_host(url, ip, port, default_hosts=('10.8.8.200',)):
    """把频道 URL 里的默认内网 IP（如 10.8.8.200，可能带端口）替换为设备有效 ip:port。
    例： http://10.8.8.200:8080/udp/...  ->  http://{ip}:{port}/udp/...
    """
    if not url:
        return url
    new = url
    for h in default_hosts:
        # 匹配 10.8.8.200 或 10.8.8.200:port
        new = re.sub(rf'{re.escape(h)}(?::\d+)?', f'{ip}:{port}', new)
    return new


def _norm_channel_url(url, ip, port):
    """规范化频道播放地址：相对路径补设备前缀；含默认内网 IP 则替换为设备有效 ip:port。"""
    if not url:
        return url
    url = url.strip()
    if url.startswith('//'):
        url = 'http:' + url
    if url.startswith('/'):
        return f'http://{ip}:{port}{url}'
    if re.search(r'10\.8\.8\.200', url):
        return replace_default_host(url, ip, port)
    if not url.lower().startswith(('http://', 'https://')):
        return ''  # 非 http(s) 协议（rtsp/file 等）不透传，避免 SSRF/协议走私
    return url


def _try_fix_utf8_as_latin1(name):
    """尝试修复「UTF-8 字节被当作 Latin-1 解码」导致的系统性乱码。

    典型症状：原始 UTF-8 中文（如 '黑龙江卫视HD'）的每个字节被展开为
    单个 Latin-1 字符，变成 é»\x91é¾\x99æ±\x9få\x8d«è§\x86HD 这种形式。
    修复方法：encode('latin-1') 恢复原始字节，再 decode('utf-8') 还原中文。
    """
    if not name:
        return name
    # 快速判断：是否包含高字节字符（Latin-1 范围 80-FF），这是 mojibake 的典型特征
    has_high_byte = any(0x80 <= ord(c) <= 0xFF for c in name)
    if not has_high_byte:
        return name
    try:
        fixed = name.encode('latin-1').decode('utf-8')
        # 修复结果必须包含合法中文或纯 ASCII，否则说明不是这种 mojibake
        cjk_count = sum(1 for c in fixed if '\u4e00' <= c <= '\u9fff' or '\u3400' <= c <= '\u4dbf')
        ascii_count = sum(1 for c in fixed if c.isascii() and c.isalnum())
        if cjk_count > 0 or (ascii_count > 0 and len(fixed) < len(name)):
            return fixed
    except (UnicodeDecodeError, UnicodeEncodeError):
        pass
    return name


def _clean_channel_name(name):
    """清洗频道名：去除无意义前缀字符、修复常见乱码。

    已知问题：
    - 部分智能桌面接口返回频道名带单字母前缀（如 sCCTV1+戏曲）
    - 部分 GBK/UTF-8 编码被错误解码为 Latin-1 后出现 mojibake
      （如 CCTV9®*记录、黑龙江卫视HD → é»\x91é¾\x99…）
    """
    if not name:
        return name
    name = str(name).strip()
    # 去除 BOM
    if name.startswith('\ufeff'):
        name = name.lstrip('\ufeff')
    # ★ 第一步：系统性修复 UTF-8-as-Latin-1 乱码（优先级最高，覆盖面最广）
    name = _try_fix_utf8_as_latin1(name)
    # 去除开头的单个 ASCII 字母前缀（如 sCCTV -> CCTV），
    # 当该字母后面紧跟已知频道前缀模式时判定为垃圾前缀。
    _ch_prefixes = ('CCTV', 'cctv', 'CHD', 'CH', 'BTV', 'SCTV', 'ZJST',
                     '湖南', '浙江', '央视', '卫视', '高清', '综合')
    if (len(name) > 2 and name[0].isascii() and name[0].isalpha()
        and any(name[1:].startswith(p) for p in _ch_prefixes)
        or (len(name) > 2 and name[0].isascii() and name[0].isalpha()
            and name[1].isdigit())):
        name = name[1:]
    # 常见 mojibake 替换：GBK 中文被当 Latin-1 解码后的典型乱码片段
    mojibake_map = {
        '®*': '',       # "纪录" 的 GBK → Latin-1 乱码残留
        '®': '',
        '¥k': '调',
        '¥l': '试',
        '*·': '',
        '·*': '',
        '\u00ad': '',   # soft hyphen
        '\u200b': '',   # zero-width space
        '\u200c': '',   # zero-width non-joiner
        '\u200d': '',   # zero-width joiner
        '\ufeff': '',   # BOM
    }
    for bad, good in mojibake_map.items():
        name = name.replace(bad, good)
    # 收尾：去除首尾空白与控制字符
    name = ''.join(ch for ch in name if ch >= ' ' or ch in '\n\r\t').strip()
    return name or name


def parse_smartdesktop(json_obj):
    """解析智能桌面频道列表 JSON，返回 [(频道名, 播放地址), ...]。
    兼容常见结构： list/data 数组，每项含 name/title + url/playurl/src/link。
    """
    out = []
    if not isinstance(json_obj, (dict, list)):
        return out
    items = None
    if isinstance(json_obj, list):
        items = json_obj
    else:
        for k in ('data', 'list', 'channels', 'result', 'items'):
            v = json_obj.get(k)
            if isinstance(v, list):
                items = v
                break
        if items is None:
            items = [json_obj]
    for it in (items or []):
        if not isinstance(it, dict):
            continue
        name = it.get('name') or it.get('title') or it.get('channel') or it.get('chn_name') or ''
        url = (it.get('url') or it.get('playurl') or it.get('play_url')
               or it.get('src') or it.get('link') or it.get('url1') or '')
        if isinstance(url, list):
            url = url[0] if url else ''
        if name and url:
            out.append((_clean_channel_name(str(name)), str(url)))
    return out


def parse_zhgxtv(text):
    """解析智慧光迅频道列表文本（live_interface.txt），返回 [(频道名, 播放地址), ...]。
    常见格式：每行 `频道名,地址` 或 `频道名,类型,地址`，分隔符可能是逗号/制表符。
    """
    out = []
    if not text:
        return out
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        # 取最后一个字段作为地址，前面拼起来作为频道名
        parts = re.split(r'[,\t]', line)
        parts = [p.strip() for p in parts if p.strip()]
        if len(parts) < 2:
            continue
        url = parts[-1]
        name = ','.join(parts[:-1])
        if name and url:
            out.append((_clean_channel_name(name), url))
    return out


def check_reachable(ip, port, timeout=8):
    """非组播类型（酒店/直播代理/代理）的可达性检查：HTTP GET 设备根路径。
    经 netguard 安全请求（公网校验 + 重定向逐跳校验 + 响应体上限）。"""
    if not _valid_ip_port(ip, port):
        return False
    url = f'http://{ip}:{port}/'
    r = safe_requests_get(url, timeout=timeout, max_bytes=64 * 1024)
    return r is not None and r.status_code < 500


def _fetch_hotel_channels(src, api_url, timeout):
    """按频道接口模板特征选择解析器（不依赖来源名，改名/新增来源也能用）：
    .json / iptv/live 接口 -> 智能桌面 JSON 解析；.txt / live_interface /
    ZHGXTV -> 智慧光迅文本解析；特征不明的先试 JSON 再试文本。
    旧来源名「智能桌面」「智慧光迅」作为兼容兜底。"""
    name = src.get('name', '')
    low = api_url.lower()
    if name == '智能桌面' or '.json' in low or 'iptv/live' in low:
        obj = fetch_json(api_url, timeout)
        return parse_smartdesktop(obj) if obj is not None else []
    if name == '智慧光迅' or '.txt' in low or 'live_interface' in low or 'zhgxtv' in low:
        text = fetch_text(api_url, timeout)
        return parse_zhgxtv(text) if text is not None else []
    text = fetch_text(api_url, timeout)
    if text is None:
        return []
    try:
        return parse_smartdesktop(json.loads(text))
    except Exception:
        return parse_zhgxtv(text)


def probe_hotel_channels(ip, port, hotel_sources, timeout=TIMEOUT):
    """对酒店设备自动探测所有已知频道接口，返回首个成功来源的 (source_name, [(频道名, 原始地址), ...])。
    hotel_sources: 来自 config 中 type='酒店' 且启用、含 channel_api 模板的来源列表。
    解析方式由接口模板决定，与来源名无关。"""
    if not _valid_ip_port(ip, port):
        return None, []
    for src in hotel_sources:
        api_template = (src.get('channel_api') or '').strip()
        if not api_template:
            continue
        try:
            api_url = api_template.format(ip=ip, port=port)
        except (KeyError, IndexError, ValueError):
            continue
        stype = src.get('name', '')
        try:
            channels = _fetch_hotel_channels(src, api_url, timeout)
        except Exception as e:
            logger.warning(f'[hotel] 探测 {stype} {api_url} 异常: {e}')
            continue
        if channels:
            logger.info(f'[hotel] {ip}:{port} 接口匹配成功: {stype}，共 {len(channels)} 个频道')
            return stype, channels
    return None, []


def get_user_info(api_key):
    """查询 Quake 账号信息（额度/积分/会员）。

    返回 (ok, message, info_dict)，其中 info_dict 为接口 data 原始内容。
    info_dict 常见字段（不同账户/版本可能略有差异）：
      username / email / id       用户名 / 邮箱 / ID
      is_vip / member_type        会员类型
      credits / credits_left      剩余积分（长效积分，非按月）
      quota                       可能是一个对象 {total, used, remain} 或单值
      start_at / end_at           会员有效期
    """
    if not api_key:
        return False, '未配置 api_key', None
    try:
        r = requests.get(INFO_EP, headers={'X-QuakeToken': api_key},
                         timeout=TIMEOUT, stream=True)
        try:
            if r.status_code == 401:
                return False, 'API key 无效或未授权（401）', None
            raw, truncated = read_capped(r, 1024 * 1024)
            if truncated:
                return False, '响应体超过 1MB 上限', None
            data = json.loads(raw.decode('utf-8', 'replace'))
        except Exception:
            return False, '响应非 JSON 或读取失败', None
        finally:
            r.close()
        if data.get('code', -1) != 0:
            return False, data.get('message', '未知错误'), None
        return True, '查询成功', data.get('data') or {}
    except Exception as e:
        return False, f'请求异常: {type(e).__name__} {e}', None


def _extract_quota_info(info):
    """从 user/info 的 data 中提取展示用的额度信息（兼容多种字段命名）。"""
    if not isinstance(info, dict):
        return {}
    out = {}

    # 用户名 / 邮箱
    out['username'] = info.get('username') or info.get('email') or info.get('id') or '-'

    # 会员类型
    if 'member_type' in info and info['member_type'] is not None:
        out['member_type'] = info['member_type']
    elif 'is_vip' in info:
        out['member_type'] = '会员' if info['is_vip'] else '普通用户'

    # 剩余积分（长效积分）
    for k in ('persistent_credit', 'credit', 'credits', 'credits_left',
              'long_term_credits', 'points', 'constant_credit'):
        if k in info and info[k] is not None:
            out['credits'] = info[k]
            break

    # 本月查询额度：Quake 实际字段是 month_remaining_credit + role 内 credit
    if 'month_remaining_credit' in info and info['month_remaining_credit'] is not None:
        out['quota_remain'] = info['month_remaining_credit']
    if isinstance(info.get('role'), list) and info['role']:
        # role 是按 priority 排序的列表，credit 字段就是本月额度上限
        for r in info['role']:
            if isinstance(r, dict) and r.get('credit') is not None:
                out['quota_total'] = r.get('credit')
                break
    # 有效期
    role_validity = info.get('role_validity')
    if isinstance(role_validity, dict):
        out['start_at'] = role_validity.get('start_at') or out.get('start_at')
        out['end_at'] = role_validity.get('end_at') or out.get('end_at') or info.get('time')
    out['start_at'] = out.get('start_at') or info.get('start_at')
    out['end_at'] = out.get('end_at') or info.get('end_at') or info.get('time')

    # 查询额度：优先 nested quota 对象，其次平铺字段
    quota = info.get('quota')
    if isinstance(quota, dict):
        total = quota.get('total') or quota.get('total_quota') or quota.get('limit')
        used = quota.get('used') or quota.get('used_quota') or quota.get('consumed')
        remain = quota.get('remain') or quota.get('remaining') or quota.get('left') or quota.get('available')
        out['quota_total'] = total
        out['quota_used'] = used
        out['quota_remain'] = remain
    else:
        for total_k, used_k in (
            ('quota_total', 'quota_used'), ('total_quota', 'used_quota'),
            ('query_total', 'query_used'), ('monthly_quota', 'monthly_used'),
            ('quota_limit', 'quota_consumed'),
        ):
            if total_k in info and info[total_k] is not None:
                out['quota_total'] = info.get(total_k)
                out['quota_used'] = info.get(used_k)
                break
        for rk in ('quota_remain', 'quota_remaining', 'remain', 'remaining',
                   'query_remain', 'available'):
            if rk in info and info[rk] is not None:
                out['quota_remain'] = info[rk]
                break

    # 由 total/used 推算剩余
    if out.get('quota_total') is not None and out.get('quota_remain') is None:
        try:
            used = out.get('quota_used') or 0
            out['quota_remain'] = int(out['quota_total']) - int(used)
        except (TypeError, ValueError):
            pass

    return out


def check_quake(api_key):
    """旧版兼容：仅返回 (ok, message, credits_left)。"""
    ok, msg, info = get_user_info(api_key)
    if not ok:
        return ok, msg, None
    return True, 'API key 有效', _extract_quota_info(info).get('credits')
