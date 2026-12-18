"""配置文件读写：config.ini

配置格式说明：
  [general]
    password             页面登录密码
    scrape_times_per_day 每天抓取次数（平均分配到 24 小时）
    validate_hours       每天拉流验证的小时（逗号分隔，可多个）
    validate_timeout     单条拉流验证超时（秒）

  [quake]  Quake 360 网络空间测绘（官方 API，免费账户每月约 6000 次额度，每页最多 50 条）
    api_key         quake.360.net 账号设置生成的 API key（必填）
    service_query   匹配 udpxy 的查询片段（默认 service.http.server:"udpxy"）
    geo_field       地理字段（province_cn=中文省份；province=英文）
    page_size       每页条数（≤50）
    max_pages       翻页数

  [regions]
    省份关键词 = 组播ID:端口
    例：广东 = 239.77.0.129:5146
"""
import configparser
import ipaddress
import os
import re
import secrets
import tempfile

from werkzeug.security import check_password_hash, generate_password_hash

# werkzeug 哈希格式： method(:param)*$salt$hash
_WERKZEUG_HASH_RE = re.compile(
    r'^[A-Za-z0-9]+(?::[A-Za-z0-9]+)*\$[A-Za-z0-9+/=_.-]+\$[A-Za-z0-9+/=_.-]+$'
)

BASE = os.path.dirname(os.path.abspath(__file__))


def _resolve_config_path():
    """配置文件位置（按优先级）：
    1. 环境变量 CONFIG_PATH 显式指定；
    2. data/config.ini 已存在（Docker 部署，data 为持久卷）；
    3. 项目根 config.ini 已存在（本地运行 / 旧部署挂载兼容）；
    4. 都不存在时用 data/config.ini（新装 Docker 重建不丢配置；
       镜像内不含 config.ini，见 .dockerignore）。
    """
    env = os.environ.get('CONFIG_PATH')
    if env:
        return env
    data_cfg = os.path.join(BASE, 'data', 'config.ini')
    if os.path.exists(data_cfg):
        return data_cfg
    root_cfg = os.path.join(BASE, 'config.ini')
    if os.path.exists(root_cfg):
        return root_cfg
    return data_cfg


CONFIG_PATH = _resolve_config_path()

DEFAULT_PASSWORD = '123456'
MIN_PASSWORD_LEN = 8


def atomic_write_text(path, text, mode=None):
    """原子写文本文件：同目录临时文件 + fsync + os.replace，
    写一半崩溃不会损坏原文件。mode 为空时保留原文件权限，新文件 0o600。"""
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    if mode is None:
        try:
            mode = os.stat(path).st_mode & 0o777
        except OSError:
            mode = 0o600
    fd, tmp = tempfile.mkstemp(dir=directory, prefix='.tmp-', suffix='.part')
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise

DEFAULT_CONFIG = """[general]
; 页面登录密码：留空表示使用初始密码 123456，首次登录后会被强制要求改成至少 8 位的新密码
; 也可在此直接填写明文或 werkzeug 哈希（保存配置时明文会自动升级为哈希）
password =

; 监听地址：0.0.0.0 监听所有网卡（云服务器/局域网可访问，需配合强密码 + 防火墙/安全组限制）；仅本机访问改回 127.0.0.1
bind_host = 0.0.0.0

; 服务器级 Token 认证：远端令牌文件地址（首次启动需填入该文件内容激活；每天 0:00 校验是否变化）
token_url = https://nav.sdyun.eu.org/token/ip_token.txt

; 每天自动抓取的次数（会平均分配到 24 小时内，例如 3 表示 0/8/16 点各一次）
scrape_times_per_day = 3

; 是否启用每天定时自动采集（关闭后只会在「手动采集」时执行，节省 Quake API 积分）
auto_scrape = true

; 采集后自动流水线：自动/手动采集后依次全量验证、断流检测、清理卡顿/断流，
; 再按分组把每组最快稳定不卡顿的 5 个自动加入扫描任务（关闭则只采集）
auto_pipeline = true

; 每天对所有已存档 IP 拉流验证的时间点（小时 0-23，逗号分隔，可多个）
validate_hours = 3

; 单条拉流验证超时时间（秒）
validate_timeout = 8

; 断流/卡顿检测时每条源持续拉流的时长（秒），越长越准但越慢
measure_seconds = 30

; 卡顿判定阈值：持续拉流平均码率低于此值（Kbps）即判为“卡顿”
; 参考：SD 约 1000-2000Kbps，HD 约 4000-8000Kbps；低于频道码率播放就会缓冲
slow_kbps = 800

; 停顿判定阈值（秒）：持续拉流中相邻数据块间隔超过此值判卡顿，
; 之后再无数据判断流（首包等待不计入）
stall_seconds = 3

; 节点自动切换：后台定时检测各分组已选节点，挂了/卡顿自动切到同组最快可用备用
auto_failover = true

; 自动切换检测间隔（分钟）
failover_interval_min = 5

; 扫描任务自动清理：连续多次扫描无有效节点自动禁用任务（保留可恢复）
task_auto_disable = true

; 自动禁用阈值：连续扫描失败次数达到此值禁用
task_fail_threshold = 3

; 失效/卡顿节点移除：面板测速复测仍超时、或拉流复测确认卡顿/断流的节点自动移除，并禁用对应扫描任务
remove_timeout_nodes = true

; 日志大小上限（MB）：运行日志 app.log 与扫描日志 scanner.log 各自的上限，
; 达到上限自动删除旧日志、保留最新一半，不生成轮转备份；保存后立即生效
log_max_mb = 10

[quake]
; ===== Quake 360 网络空间测绘（官方 API，免费账户每月约 6000 次额度，每页最多 50 条）=====
; 在 https://quake.360.net 登录 → 右上角头像 → 个人中心 / API KEY 里生成，把值填到下面。
api_key =

; 匹配 udpxy 的查询片段（fofa 里是 server="udpxy"，这里对应 HTTP Server 头）：
;   默认 service.http.server:"udpxy"
;   若搜不到，可尝试 app:"udpxy"  或  response:"udpxy"
service_query = service.http.server:"udpxy"

; 地理字段：中文省份用 province_cn（默认）；若用英文名请用 province
geo_field = province_cn

; 每页条数（≤50，免费账户单次上限）
page_size = 50

; 翻页抓取页数（1 = 仅第一页，最多 page_size 条；想抓更多可调大，例如 3）
max_pages = 1

; 每次采集前自动检查 Quake 剩余 API 查询次数和积分，不足时跳过并告警
quota_precheck = true

; 搜索时间范围（月）：仅返回该时间窗口内的资产，0 表示不限制（默认 6 个月）
search_window_months = 6

[regions]
; 格式： 省份关键词 = 组播ID:端口
; 省份关键词用于 Quake 搜索（对应 geo_field，如 province_cn:"广东"）；组播ID:端口用于拉流验证
; 增减省份只需在此增删行即可
广东 = 239.77.0.129:5146
四川 = 239.94.2.52:5140
湖北 = 239.69.2.20:11274

[sources]
; 多套 Quake 搜索语法（与 FOFA 通用，字段微调）。每行格式：
;   来源名 = 类型 | Quake查询语句 | 频道列表接口模板(可选)
; 类型取值： 组播 | 酒店 | 直播代理 | 代理
; 查询语句中可用占位符： {province} {city} {country}
;   - 含 {province} 时，会按 [regions] 的省份逐个替换并分别搜索
;   - 不含占位符时，整句原样搜索一次
; 频道列表接口模板（仅酒店类需要）：支持 {ip} {port} 占位，指向该设备上的频道列表接口；
;   抓取后会解析频道并写入地址列表，且把列表里默认内网 IP（如 10.8.8.200）替换为该设备有效 ip:port。
组播udpxy = 组播 | service.http.server:"udpxy" AND province_cn:"{province}" | | true
智能桌面 = 酒店 | response:"iptv/live/zh_cn.js" AND country: "China" | http://{ip}:{port}/iptv/live/1000.json?key=txiptv | true
智慧光迅 = 酒店 | response:"ZHGXTV" AND country: "China" | http://{ip}:{port}/ZHGXTV/Public/json/live_interface.txt | true
华视美达 = 酒店 | response:"华视美达" AND province_cn:"{province}" | | true
Tvheadend = 直播代理 | title:"Tvheadend" | | true
Socks5 = 代理 | service:"socks5" AND country:"China" | | true
"""


def ensure_config():
    """若 config.ini 不存在则写入默认配置。"""
    if not os.path.exists(CONFIG_PATH):
        atomic_write_text(CONFIG_PATH, DEFAULT_CONFIG)
    return CONFIG_PATH


def load_config():
    """读取 config.ini，保留键名大小写。"""
    ensure_config()
    cp = configparser.ConfigParser(interpolation=None)
    cp.optionxform = str  # 保留大小写（标签可能是中文/英文混合）
    cp.read(CONFIG_PATH, encoding='utf-8')
    return cp


def get_password(cp=None):
    if cp is None:
        cp = load_config()
    return cp.get('general', 'password', fallback='').strip()


def verify_password(plain, cp=None):
    """校验登录密码。兼容历史明文存储与新版 werkzeug 哈希存储。"""
    stored = get_password(cp)
    if not stored:
        # 未设置密码：初始密码 123456（登录后强制修改，见 app.must_change_password）
        return secrets.compare_digest(DEFAULT_PASSWORD, str(plain))
    # werkzeug 哈希形如 pbkdf2:sha256:600000$salt$hash / scrypt$salt$hash。
    # 该版本 check_password_hash 对非法格式返回 False 而非抛异常，
    # 故显式判断格式：匹配则按哈希校验，否则按旧版明文比较。
    if _WERKZEUG_HASH_RE.match(stored):
        try:
            return check_password_hash(stored, plain)
        except (ValueError, TypeError):
            return False
    return secrets.compare_digest(stored, str(plain))


_default_pw_cache = {}


def is_default_password(cp=None):
    """当前密码是否仍为初始密码 123456（未设置 / 明文 / 其哈希均算）。
    结果按存储值缓存，避免每次请求都跑一遍 scrypt 校验。"""
    stored = get_password(cp)
    if not stored:
        return True
    if stored not in _default_pw_cache:
        _default_pw_cache.clear()
        _default_pw_cache[stored] = verify_password(DEFAULT_PASSWORD, cp)
    return _default_pw_cache[stored]


def get_bind_host(cp=None):
    """监听地址：默认 0.0.0.0（监听所有网卡，云服务器/局域网可访问）。"""
    if cp is None:
        cp = load_config()
    host = cp.get('general', 'bind_host', fallback='0.0.0.0').strip()
    return host or '0.0.0.0'


def get_token_url(cp=None):
    """服务器级 Token 认证所用的远端令牌文件地址。"""
    if cp is None:
        cp = load_config()
    default = 'https://nav.sdyun.eu.org/token/ip_token.txt'
    return cp.get('general', 'token_url', fallback=default).strip() or default


def get_general_bool(cp, key, fallback=True):
    raw = cp.get('general', key, fallback='true' if fallback else 'false')
    return str(raw).strip().lower() in ('1', 'true', 'yes', 'on', '是')


def get_general_int(cp, key, fallback, lo=None, hi=None):
    try:
        v = int(cp.get('general', key, fallback=str(fallback)))
    except (TypeError, ValueError):
        v = fallback
    if lo is not None:
        v = max(lo, v)
    if hi is not None:
        v = min(hi, v)
    return v


LOG_MAX_MB_DEFAULT = 10
LOG_MAX_MB_MIN = 1
LOG_MAX_MB_MAX = 1024


def get_log_max_mb(cp=None):
    """日志大小上限（MB，默认 10，钳制 1-1024）。

    cp 为空时只读现有配置文件、不触发 ensure_config 写默认配置，
    供日志 handler 在应用启动早期（配置可能尚未生成）安全调用。
    """
    if cp is None:
        if not os.path.exists(CONFIG_PATH):
            return LOG_MAX_MB_DEFAULT
        cp = configparser.ConfigParser(interpolation=None)
        cp.optionxform = str
        try:
            cp.read(CONFIG_PATH, encoding='utf-8')
        except (OSError, configparser.Error):
            return LOG_MAX_MB_DEFAULT
    return get_general_int(cp, 'log_max_mb', LOG_MAX_MB_DEFAULT,
                           LOG_MAX_MB_MIN, LOG_MAX_MB_MAX)


def get_quake_config(cp=None):
    """返回 Quake 360 配置字典：
       {api_key, service_query, geo_field, page_size, max_pages}
    """
    if cp is None:
        cp = load_config()

    def g(key, fallback):
        if cp.has_section('quake'):
            return cp.get('quake', key, fallback=fallback)
        return fallback

    api_key = g('api_key', '').strip()
    service_query = g('service_query', 'service.http.server:"udpxy"').strip()
    geo_field = g('geo_field', 'province_cn').strip()

    try:
        page_size = int(g('page_size', '50'))
    except ValueError:
        page_size = 50
    page_size = max(1, min(page_size, 50))  # 免费账户单次上限 50

    try:
        max_pages = int(g('max_pages', '1'))
    except ValueError:
        max_pages = 1
    max_pages = max(1, max_pages)

    try:
        search_window_months = int(g('search_window_months', '6'))
    except ValueError:
        search_window_months = 6
    if search_window_months < 0:
        search_window_months = 0

    quota_precheck = g('quota_precheck', 'true').strip().lower() in (
        '1', 'true', 'yes', 'on', '是',
    )

    return {
        'api_key': api_key,
        'service_query': service_query,
        'geo_field': geo_field,
        'page_size': page_size,
        'max_pages': max_pages,
        'search_window_months': search_window_months,
        'quota_precheck': quota_precheck,
    }


def get_regions(cp=None):
    """返回 {省份关键词: {'province_kw':..., 'multicast':..., 'enabled':...}}

    兼容两种写法：
      新格式  省份关键词 = 组播ID:端口
      旧格式  标签 = 省份关键词 | 组播ID:端口   （标签被忽略，取省份关键词）
    组播值末尾可追加 | true/false 控制该地区是否参与采集（默认启用）。
    """
    if cp is None:
        cp = load_config()
    regions = {}
    if cp.has_section('regions'):
        for key, val in cp.items('regions'):
            val = val.strip()
            if not val:
                continue
            # 拆分启用标记（末尾 | true/false）
            enabled = True
            if '|' in val:
                parts = [p.strip() for p in val.split('|')]
                # 启用标记在最后一节
                if len(parts) >= 2 and parts[-1].lower() in ('true', 'false', '1', '0'):
                    flag = parts[-1].lower()
                    enabled = flag in ('true', '1')
                    parts = parts[:-1]
                val_rest = '|'.join(parts)
            else:
                val_rest = val

            if '|' in val_rest:
                # 旧格式： 标签 = 省份关键词 | 组播ID:端口
                parts = [p.strip() for p in val_rest.split('|')]
                province_kw = parts[0]
                multicast = parts[1] if len(parts) > 1 else ''
            else:
                # 新格式： 省份关键词 = 组播ID:端口
                province_kw = key.strip()
                multicast = val_rest
            if province_kw and multicast:
                regions[province_kw] = {'province_kw': province_kw, 'multicast': multicast, 'enabled': enabled}
    return regions


SOURCE_TYPES = ('组播', '酒店', '直播代理', '代理')


def _split_source_value(val):
    """按未转义的 | 切分来源行，并还原 \\| 与 \\\\ 转义（兼容旧格式）。"""
    parts, buf, i = [], [], 0
    while i < len(val):
        ch = val[i]
        if ch == '\\' and i + 1 < len(val) and val[i + 1] in ('|', '\\'):
            buf.append(val[i + 1])
            i += 2
        elif ch == '|':
            parts.append(''.join(buf).strip())
            buf = []
            i += 1
        else:
            buf.append(ch)
            i += 1
    parts.append(''.join(buf).strip())
    return parts


def _escape_source_field(text):
    return str(text).replace('\\', '\\\\').replace('|', '\\|')


def get_sources(cp=None):
    """返回来源列表：[{'name','type','query','channel_api','enabled'}, ...]

    每行格式： 来源名 = 类型 | Quake查询 | 频道列表接口模板(可选) | 是否启用(true/false)
    兼容：若没有 [sources] 段，则用 [quake].service_query 生成一个 组播 来源。
    """
    if cp is None:
        cp = load_config()
    sources = []
    if cp.has_section('sources'):
        for name, val in cp.items('sources'):
            parts = _split_source_value(val)
            if len(parts) < 2 or not parts[1]:
                continue
            stype = parts[0] if parts[0] in SOURCE_TYPES else '组播'
            rest = parts[1:]
            enabled = True
            if len(rest) >= 2 and rest[-1].lower() in (
                    'true', 'false', '1', '0', 'yes', 'no', 'on', 'off', '是', '否'):
                enabled = rest[-1].lower() not in ('0', 'false', 'no', 'off', '否')
                rest = rest[:-1]
            # rest = [查询] 或 [查询, 频道接口]；旧格式查询本身含未转义 | 时
            # 会多出几段：末段像接口模板（含 {ip} 或以 http 开头）才认作接口，
            # 其余段拼回查询，避免错位损坏。
            channel_api = ''
            if len(rest) >= 2 and ('{ip}' in rest[-1] or rest[-1].startswith(('http://', 'https://')) or rest[-1] == ''):
                channel_api = rest[-1]
                rest = rest[:-1]
            query = ' | '.join(rest)
            if not query:
                continue
            sources.append({
                'name': name.strip(),
                'type': stype,
                'query': query,
                'channel_api': channel_api,
                'enabled': enabled,
            })
    if not sources:
        q = get_quake_config(cp).get('service_query', '')
        if q:
            sources.append({'name': '组播udpxy', 'type': '组播', 'query': q, 'channel_api': '', 'enabled': True})
    return sources


def _parse_int_setting(settings, name, label, minimum, maximum):
    raw = str(settings.get(name, '')).strip()
    try:
        value = int(raw)
    except (TypeError, ValueError):
        raise ValueError(f'{label}必须是整数')
    if not minimum <= value <= maximum:
        raise ValueError(f'{label}必须在 {minimum} 到 {maximum} 之间')
    return value


def _normalize_validate_hours(raw):
    values = []
    for part in str(raw or '').replace('，', ',').split(','):
        part = part.strip()
        if not part:
            continue
        if not part.isdigit() or not 0 <= int(part) <= 23:
            raise ValueError('每日验证小时须用 0-23 的整数并以逗号分隔')
        hour = int(part)
        if hour not in values:
            values.append(hour)
    if not values:
        raise ValueError('至少填写一个每日验证小时')
    return ','.join(str(v) for v in values)


def _validate_bind_host(value):
    """校验监听地址：空/非法回退 127.0.0.1（仅本机，最安全）。"""
    raw = str(value or '').strip()
    if not raw:
        return '127.0.0.1'
    if ' ' in raw or len(raw) > 253:
        raise ValueError('监听地址格式无效')
    # IP 直接放行
    try:
        ipaddress.ip_address(raw)
        return raw
    except ValueError:
        pass
    # 主机名：字母数字、点、连字符，且不以连字符开头/结尾
    if re.fullmatch(r'[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?)*', raw):
        return raw
    raise ValueError('监听地址必须是合法 IP 或主机名')


def _validate_multicast(value):
    raw = str(value or '').strip()
    if ':' not in raw:
        raise ValueError('组播ID须使用“组播IP:端口”格式')
    host, port_text = raw.rsplit(':', 1)
    try:
        ip = ipaddress.ip_address(host.strip())
        port = int(port_text.strip())
    except (ValueError, TypeError):
        raise ValueError(f'组播地址格式无效：{raw}')
    if ip.version != 4 or not ip.is_multicast:
        raise ValueError(f'组播IP必须在 224.0.0.0-239.255.255.255 范围内：{host}')
    if not 1 <= port <= 65535:
        raise ValueError(f'组播端口必须在 1-65535 之间：{port_text}')
    return f'{ip}:{port}'


def save_structured_config(settings, region_rows):
    """校验页面表单并写入 config.ini。成功后返回规范化后的 ConfigParser。"""
    # 密码留空表示不修改。两种情况：
    #   1) 当前已是哈希 -> 原样保持；
    #   2) 当前仍是旧明文 -> 顺带升级为哈希（密码本身不变，仅存储形式变化），
    #      这样即使不再改密码，任意一次保存都会自动从明文迁移到哈希。
    # 填写新密码则一律按 werkzeug 哈希存储，不再明文落盘。
    current_pw = get_password(load_config())
    form_pw = str(settings.get('password', '')).strip()
    if form_pw and len(form_pw) < MIN_PASSWORD_LEN:
        raise ValueError(f'新密码至少 {MIN_PASSWORD_LEN} 位')
    if form_pw:
        password = generate_password_hash(form_pw)
    elif not current_pw:
        password = ''  # 仍未设置（初始密码状态），保持留空
    elif _WERKZEUG_HASH_RE.match(current_pw):
        password = current_pw
    else:
        password = generate_password_hash(current_pw)

    bind_host_raw = str(settings.get('bind_host', '')).strip()
    bind_host = _validate_bind_host(bind_host_raw)

    scrape_times = _parse_int_setting(
        settings, 'scrape_times_per_day', '每天采集次数', 1, 24,
    )
    auto_scrape = bool(settings.get('auto_scrape'))
    auto_pipeline = bool(settings.get('auto_pipeline'))
    auto_failover = bool(settings.get('auto_failover')) if 'auto_failover' in settings else get_general_bool(load_config(), 'auto_failover', True)
    failover_interval_min = _parse_int_setting(
        settings, 'failover_interval_min', '自动切换检测间隔', 1, 1440,
    ) if str(settings.get('failover_interval_min', '')).strip() else 5
    task_auto_disable = bool(settings.get('task_auto_disable')) if 'task_auto_disable' in settings else get_general_bool(load_config(), 'task_auto_disable', True)
    task_fail_threshold = _parse_int_setting(
        settings, 'task_fail_threshold', '任务自动禁用阈值', 1, 30,
    ) if str(settings.get('task_fail_threshold', '')).strip() else 3
    remove_timeout_nodes = bool(settings.get('remove_timeout_nodes')) if 'remove_timeout_nodes' in settings else get_general_bool(load_config(), 'remove_timeout_nodes', True)
    log_max_mb = _parse_int_setting(
        settings, 'log_max_mb', '日志大小上限', LOG_MAX_MB_MIN, LOG_MAX_MB_MAX,
    ) if str(settings.get('log_max_mb', '')).strip() else get_log_max_mb(load_config())
    validate_timeout = _parse_int_setting(
        settings, 'validate_timeout', '拉流验证超时', 1, 120,
    )
    measure_seconds = _parse_int_setting(
        settings, 'measure_seconds', '卡顿检测拉流时长', 1, 600,
    )
    slow_kbps = _parse_int_setting(
        settings, 'slow_kbps', '卡顿判定码率阈值', 100, 20000,
    )
    stall_seconds = _parse_int_setting(
        settings, 'stall_seconds', '停顿判定阈值', 1, 30,
    ) if str(settings.get('stall_seconds', '')).strip() else 3
    search_window_months = _parse_int_setting(
        settings, 'search_window_months', '搜索时间范围', 0, 120,
    )
    validate_hours = _normalize_validate_hours(settings.get('validate_hours', ''))

    api_key = str(settings.get('api_key', '')).strip()
    if any(c in api_key for c in '\r\n'):
        raise ValueError('API Key 格式无效')
    # 旧版单来源查询语句已迁移到 [sources]：页面不再展示、保存不再强制。
    # 但保留 config.ini 中的旧值作为兜底（仅当 [sources] 为空时 get_sources 才会用到）。
    legacy_service_query = get_quake_config(load_config()).get('service_query', '')
    geo_field = str(settings.get('geo_field', '')).strip()
    if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_.]*', geo_field):
        raise ValueError('地理字段只能包含字母、数字、下划线和点，且不能以数字开头')
    page_size = _parse_int_setting(settings, 'page_size', '每页条数', 1, 50)
    max_pages = _parse_int_setting(settings, 'max_pages', '抓取页数', 1, 100)
    quota_precheck = str(settings.get('quota_precheck', '')).lower() in (
        '1', 'true', 'yes', 'on', '是',
    )

    normalized_regions = []
    seen_provinces = set()
    for row in region_rows:
        province_kw = str(row.get('province_kw', '')).strip()
        multicast_raw = str(row.get('multicast', '')).strip()
        enabled = str(row.get('enabled', 'true')).strip().lower() not in ('0', 'false', 'no', 'off', '否')
        if not province_kw and not multicast_raw:
            continue
        if not province_kw or not multicast_raw:
            raise ValueError('每个地区都必须填写省份关键词和组播ID')
        if any(c in province_kw for c in '\r\n=[]'):
            raise ValueError(f'省份关键词含非法字符：{province_kw}')
        if province_kw in seen_provinces:
            raise ValueError(f'省份关键词不能重复：{province_kw}')
        seen_provinces.add(province_kw)
        normalized_regions.append({
            'province_kw': province_kw,
            'multicast': _validate_multicast(multicast_raw),
            'enabled': enabled,
        })
    if not normalized_regions:
        raise ValueError('至少配置一个地区和组播ID')

    # 来源（多套 Quake 搜索语法）
    source_names = request_source_lists(settings)
    n_sources = len(source_names['name'])
    if len(source_names['enabled']) != n_sources:
        raise ValueError(
            f'来源启用状态数量（{len(source_names["enabled"])}）与来源行数（{n_sources}）不一致，'
            f'请刷新页面后重新保存。关闭启用开关只会跳过搜索，不会删除来源。'
        )
    normalized_sources = []
    seen_source_names = set()
    for sname, stype, squery, sapi, senabled in zip(
        source_names['name'], source_names['type'], source_names['query'],
        source_names['api'], source_names['enabled']
    ):
        sname = str(sname or '').strip()
        stype = str(stype or '组播').strip()
        squery = str(squery or '').strip()
        sapi = str(sapi or '').strip()
        senabled = str(senabled or 'true').strip().lower() not in ('0', 'false', 'no', 'off', '否')
        if not sname and not squery:
            continue
        if not squery:
            raise ValueError('每条来源都必须填写 Quake 查询语句')
        if any(c in sname for c in '\r\n=[]') or any(
                c in field for field in (squery, sapi) for c in '\r\n'):
            raise ValueError('来源名称/查询语句含非法字符（换行或方括号）')
        if stype not in SOURCE_TYPES:
            raise ValueError(f'来源类型必须是 {", ".join(SOURCE_TYPES)}：{stype}')
        if sname in seen_source_names:
            raise ValueError(f'来源名称不能重复：{sname}')
        seen_source_names.add(sname)
        normalized_sources.append((sname, stype, squery, sapi, senabled))

    # 在现有配置上合并：未知段落与 general/quake 里的未知键保留不丢
    # （regions/sources 是表单全量编辑的数据行，整段替换，删行才生效）
    cp = load_config()
    for section in ('general', 'quake', 'regions', 'sources'):
        if not cp.has_section(section):
            cp.add_section(section)
    cp['general'].update({
        'password': password,
        'bind_host': bind_host,
        'token_url': get_token_url(load_config()),
        'scrape_times_per_day': str(scrape_times),
        'auto_scrape': 'true' if auto_scrape else 'false',
        'auto_pipeline': 'true' if auto_pipeline else 'false',
        'validate_hours': validate_hours,
        'validate_timeout': str(validate_timeout),
        'measure_seconds': str(measure_seconds),
        'slow_kbps': str(slow_kbps),
        'stall_seconds': str(stall_seconds),
        'auto_failover': 'true' if auto_failover else 'false',
        'failover_interval_min': str(failover_interval_min),
        'task_auto_disable': 'true' if task_auto_disable else 'false',
        'task_fail_threshold': str(task_fail_threshold),
        'remove_timeout_nodes': 'true' if remove_timeout_nodes else 'false',
        'log_max_mb': str(log_max_mb),
    })
    cp['quake'].update({
        'api_key': api_key,
        'service_query': legacy_service_query,
        'geo_field': geo_field,
        'page_size': str(page_size),
        'max_pages': str(max_pages),
        'search_window_months': str(search_window_months),
        'quota_precheck': 'true' if quota_precheck else 'false',
    })
    cp['regions'] = {
        row['province_kw']: f"{row['multicast']} | {'true' if row.get('enabled', True) else 'false'}"
        for row in normalized_regions
    }
    if normalized_sources:
        def _fmt_source(stype, squery, sapi, senabled):
            # 查询/接口里的 | 转义为 \|，保存后重新解析不损坏
            return ' | '.join([
                stype, _escape_source_field(squery),
                _escape_source_field(sapi),
                'true' if senabled else 'false',
            ])
        cp['sources'] = {
            name: _fmt_source(stype, squery, sapi, senabled)
            for (name, stype, squery, sapi, senabled) in normalized_sources
        }
    import io
    buf = io.StringIO()
    cp.write(buf, space_around_delimiters=True)
    atomic_write_text(CONFIG_PATH, buf.getvalue())
    return cp


def request_source_lists(settings):
    """从表单配置里取出来源的多值字段（页面用 source_name[] 等提交）。"""
    def lst(key):
        v = settings.get(key, [])
        if isinstance(v, str):
            return [v]
        return list(v)
    return {
        'name': lst('source_name[]'),
        'type': lst('source_type[]'),
        'query': lst('source_query[]'),
        'api': lst('source_api[]'),
        'enabled': lst('source_enabled[]'),
    }

