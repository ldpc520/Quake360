"""Flask 主应用：登录、有效地址列表、配置编辑、历史、手动采集/验证、日志。"""
import logging
import os
import random
import re
import secrets
import threading
import time

# 时区校准为中国时区：Docker 镜像已设 ENV TZ=Asia/Shanghai；本地直接运行
# （run.sh/run.bat）时若环境没设 TZ 也默认北京时间，日志/面板时间/日期统计
# 不再差 8 小时。用户显式设了 TZ 则尊重其设置。Windows 无 tzset，容错跳过
# （Windows 本地时间由系统时区决定，一般已是北京时间）。
os.environ.setdefault('TZ', 'Asia/Shanghai')
if hasattr(time, 'tzset'):
    try:
        time.tzset()
    except Exception:
        pass

from datetime import date
from urllib.parse import urlparse

from flask import (
    Flask, Response, render_template, request, redirect, url_for, session, jsonify,
)

from config_manager import (
    atomic_write_text, is_default_password, load_config, verify_password,
    get_bind_host, get_regions, get_quake_config, get_sources,
    save_structured_config, get_token_url, get_log_max_mb,
)
from log_handler import TrimmingFileHandler, apply_log_limit
import token_auth
from db import (
    init_db, get_valid_ips, get_history, get_all_ips, count_live_broken,
    count_live_slow, get_ips_export_valid, get_distinct_regions,
    get_distinct_types, get_hotel_channels, delete_ip,
)
from tasks import (
    TaskBusy, run_scrape, run_scrape_pipeline, run_validate, archive_snapshot, run_stream_check,
    run_cleanup,
)
from quake_scraper import get_user_info, _extract_quota_info, _clean_channel_name
import scheduler_setup
import ipscan_panel
import update_check
import backup as backup_mod

BASE = os.path.dirname(os.path.abspath(__file__))
app = Flask(__name__)

# 节点面板/扫描整合：内部 API 挂 /ipscan，播放重定向 /udp、/hls 保持根路径；
# v1.2.5 导航整合后顶栏一层，旧 /ipscan/* 页面 302 跳新位置
app.register_blueprint(ipscan_panel.bp)
app.register_blueprint(ipscan_panel.play_bp)
# 公开端点：根路径节点面板只公开查看/选节点/测速（整套列表已移后台），
# 播放接口公开（播放器无法带登录态）；其余后台走统一登录/Token/CSRF
_PLAY_ENDPOINTS = ('ipscan_play.proxy_udp', 'ipscan_play.proxy_hls',
                   'ipscan_play.subscription')
_PUBLIC_ENDPOINTS = _PLAY_ENDPOINTS + (
    'public_panel', 'node_panel', 'login', 'login_redirect', 'activate', 'static',
    'ipscan.panel_redirect', 'ipscan.api_select', 'ipscan.api_speedtest',
    'ipscan.api_speedtest_batch', 'ipscan.health',
)


# 版本号真源：VERSION 文件（发版时改它，页面页脚与启动日志同步显示）
try:
    with open(os.path.join(BASE, "VERSION"), encoding="utf-8") as _f:
        APP_VERSION = _f.read().strip() or "dev"
except OSError:
    APP_VERSION = "dev"


@app.context_processor
def _inject_version():
    info = {'has_update': False}
    if session.get('logged_in'):
        try:
            info = update_check.get_update_info()
        except Exception:
            pass
    return {"app_version": APP_VERSION, "update_info": info}


def _load_secret_key():
    """会话签名密钥：优先环境变量 FLASK_SECRET_KEY；否则读写 data/.secret_key
    （data 为持久卷，重建不丢；兼容旧版项目根 .secret_key 已存在时继续用它）。
    密钥文件不进镜像（.dockerignore 已排除）。"""
    env_key = os.environ.get('FLASK_SECRET_KEY')
    if env_key:
        return env_key
    data_key = os.path.join(BASE, 'data', '.secret_key')
    root_key = os.path.join(BASE, '.secret_key')
    key_path = root_key if os.path.exists(root_key) else data_key
    try:
        with open(key_path, 'r', encoding='utf-8') as f:
            key = f.read().strip()
            if key:
                return key
    except FileNotFoundError:
        pass
    key = secrets.token_hex(24)
    atomic_write_text(key_path, key, mode=0o600)
    return key


app.secret_key = _load_secret_key()
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE='Lax',
    # Secure 仅在 HTTPS 时开启（见 _cookie_secure）；也可用环境变量强制
    SESSION_COOKIE_SECURE=os.environ.get('FLASK_COOKIE_SECURE') == '1',
)


@app.before_request
def _cookie_secure():
    if request.is_secure:
        app.config['SESSION_COOKIE_SECURE'] = True


def _ensure_csrf_token():
    """确保每个会话有稳定的 CSRF 令牌（存入 session）。"""
    token = session.get('csrf_token')
    if not token:
        token = secrets.token_hex(16)
        session['csrf_token'] = token
    return token


def _setup_logging():
    """统一日志：写 data/app.log 并同步输出到控制台。
    各业务模块统一用 logging.getLogger(__name__) 打点；页面 /logs 读取同一份
    app.log。日志大小上限由配置 general.log_max_mb 控制（默认 10MB）：
    达到上限自动删除旧日志、保留最新一半，不生成轮转备份（见 log_handler）。"""
    log_dir = os.path.join(BASE, 'data')
    os.makedirs(log_dir, exist_ok=True)
    log_path = os.path.join(log_dir, 'app.log')

    logger = logging.getLogger()  # root logger，子 logger 自动继承
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter(
        '%(asctime)s [%(levelname)s] %(name)s: %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S',
    )
    apply_log_limit(logger, log_path, get_log_max_mb() * 1024 * 1024, fmt)
    has_console = any(
        isinstance(h, logging.StreamHandler)
        and not isinstance(h, logging.FileHandler)
        for h in logger.handlers
    )
    if not has_console:
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(fmt)
        logger.addHandler(stream_handler)


def _apply_log_limits():
    """配置保存/恢复后立即应用日志上限（运行+扫描日志，无需重启）。"""
    max_bytes = get_log_max_mb(load_config()) * 1024 * 1024
    fmt = logging.Formatter(
        '%(asctime)s [%(levelname)s] %(name)s: %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S',
    )
    apply_log_limit(logging.getLogger(),
                    os.path.join(BASE, 'data', 'app.log'), max_bytes, fmt)
    try:
        ipscan_panel.apply_scanner_log_limit(max_bytes)
    except Exception:
        pass


_setup_logging()

# 后台任务状态（供页面轮询）
task_state = {'running': False, 'msg': ''}
_task_state_lock = threading.Lock()

# 登录限流：同 IP 连续失败 5 次锁定 5 分钟（服务端内存存储，不用 session，
# 换浏览器/清 cookie 无法绕过；进程重启后清零，可接受）
_LOGIN_MAX_FAILS = 5
_LOGIN_LOCK_SECONDS = 300
_login_fails = {}  # ip -> {'count': int, 'locked_until': float}
_login_lock = threading.Lock()


def _login_locked_seconds(ip):
    with _login_lock:
        rec = _login_fails.get(ip)
        if rec and rec['locked_until'] > time.time():
            return int(rec['locked_until'] - time.time()) + 1
        return 0


def _login_record_fail(ip):
    with _login_lock:
        rec = _login_fails.setdefault(ip, {'count': 0, 'locked_until': 0})
        rec['count'] += 1
        if rec['count'] >= _LOGIN_MAX_FAILS:
            rec['locked_until'] = time.time() + _LOGIN_LOCK_SECONDS
            rec['count'] = 0


def _login_record_success(ip):
    with _login_lock:
        _login_fails.pop(ip, None)


@app.before_request
def require_token():
    """服务器级 Token 认证闸门：未激活时，除 /activate 与静态资源外全部跳转激活页。"""
    # 公开面板与播放接口未激活也可看/选（与播放接口一致），后台仍先激活
    if request.endpoint in _PUBLIC_ENDPOINTS and request.endpoint not in ('login', 'login_redirect'):
        return
    if not token_auth.is_activated():
        return redirect(url_for('activate'))


@app.before_request
def require_login():
    if request.endpoint in _PUBLIC_ENDPOINTS:
        return
    # auth_epoch 与当前纪元不一致（Token 变化导致会话全局失效）时，视为未登录
    if not session.get('logged_in') or session.get('auth_epoch') != token_auth.current_epoch():
        return redirect(url_for('login'))


@app.before_request
def must_change_password():
    """仍是初始密码 123456 时，登录后只能进配置页改密（或登出），
    改成至少 8 位新密码前限制访问其它页面，避免默认口令长期裸奔。"""
    if request.endpoint in _PUBLIC_ENDPOINTS + ('config', 'logout'):
        return
    if session.get('logged_in') and is_default_password():
        return redirect(url_for('config', must_change='1'))


@app.before_request
def csrf_protect():
    """对所有非安全方法（POST/PUT/DELETE…）校验 CSRF 令牌。

    令牌来源：表单隐藏字段 csrf_token，或请求头 X-CSRFToken（fetch 调用）。
    登录页校验失败会渲染错误提示；JSON 接口返回 400。
    """
    if request.method in ('GET', 'HEAD', 'OPTIONS', 'TRACE'):
        return
    expected = session.get('csrf_token')
    provided = (
        request.form.get('csrf_token')
        or request.headers.get('X-CSRFToken')
        or request.headers.get('X-CSRF-Token')
    )
    if not expected or not provided or not secrets.compare_digest(expected, provided):
        if request.endpoint == 'login':
            return render_template('login.html', error='登录校验失败，请刷新页面后重试')
        if request.endpoint in ('action',):
            return jsonify({'ok': False, 'msg': 'CSRF 校验失败'}), 400
        # 配置保存 / 删除等：直接拒绝
        return 'CSRF 校验失败', 400


@app.route('/login')
def login_redirect():
    """旧登录路径跳转到新后台登录页。"""
    return redirect(url_for('login'))


@app.route('/admin.php', methods=['GET', 'POST'])
def login():
    error = None
    if request.method == 'POST':
        ip = request.remote_addr or 'unknown'
        locked = _login_locked_seconds(ip)
        if locked:
            error = f'登录失败次数过多，请 {locked} 秒后再试'
            return render_template('login.html', error=error), 429
        pw = request.form.get('password', '')
        if verify_password(pw):
            _login_record_success(ip)
            # 轮换会话：清掉登录前的一切状态（含旧 CSRF），防会话固定
            session.clear()
            session['logged_in'] = True
            session['auth_epoch'] = token_auth.current_epoch()
            _ensure_csrf_token()
            if is_default_password():
                return redirect(url_for('config', must_change='1'))
            return redirect(url_for('index'))
        _login_record_fail(ip)
        locked = _login_locked_seconds(ip)
        error = (f'登录失败次数过多，请 {locked} 秒后再试' if locked
                 else '密码错误，请重试')
    return render_template('login.html', error=error)


@app.route('/activate', methods=['GET', 'POST'])
def activate():
    """服务器级 Token 激活页：未激活时所有页面会跳转至此；已激活则直接进入。"""
    if token_auth.is_activated():
        return redirect(url_for('index'))
    error = None
    if request.method == 'POST':
        ok, msg = token_auth.activate(request.form.get('token', ''))
        if ok:
            return redirect(url_for('login'))
        error = msg
    return render_template('activate.html', error=error, token_url=get_token_url())


@app.route('/logout', methods=['POST'])
def logout():
    session.clear()
    return redirect(url_for('login'))


@app.after_request
def _inject_public_csrf(resp):
    # 公开/节点面板、配置页（嵌入扫描任务/工具箱）、日志页（嵌入扫描日志）
    # 是主应用路由，蓝图的 after_request 覆盖不到，这里补注入 CSRF
    # （fetch 自动带头、POST 表单自动补隐藏字段）。
    if request.endpoint in ('public_panel', 'node_panel', 'config', 'logs'):
        return ipscan_panel._inject_csrf(resp)
    return resp


@app.route('/')
def public_panel():
    """根路径公开节点面板：查看/选节点/测速无需登录，其它后台仍需登录。"""
    _ensure_csrf_token()
    return ipscan_panel.panel()


@app.route('/panel')
def node_panel():
    """顶栏「节点面板」新址：登录后完整面板；未登录与根路径一致只公开查看/选节点。"""
    _ensure_csrf_token()
    return ipscan_panel.panel()


@app.route('/admin')
def index():
    try:
        page = int(request.args.get('page', 1))
    except ValueError:
        page = 1
    if page < 1:
        page = 1
    try:
        per_page = int(request.args.get('per_page', 10))
    except ValueError:
        per_page = 10
    if per_page not in (10, 20, 30, 40, 50):
        per_page = 10
    region = request.args.get('region', '')
    type_filter = request.args.get('type', '')
    sort_col = request.args.get('sort', 'speed_ms')
    sort_order = request.args.get('sort_order', 'asc')
    rows, total = get_valid_ips(page, per_page, region, type_filter, sort_col, sort_order)

    # 酒店设备根记录：随机抽取一条有效频道作为展示地址
    for row in rows:
        if row.get('type') == '酒店' and not row.get('channel'):
            channels = get_hotel_channels(row['ip'], row['port'], valid_only=True)
            if channels:
                ch = random.choice(channels)
                row['play_url'] = ch['play_url']
                row['channel'] = ch['channel']
                row['live_status'] = ch.get('live_status')

    total_pages = max(1, (total + per_page - 1) // per_page)
    regions = get_distinct_regions()
    types = get_distinct_types()
    broken = count_live_broken()
    slow = count_live_slow()
    return render_template(
        'index.html', rows=rows, page=page, total_pages=total_pages,
        total=total, region=region, regions=regions, types=types, type_filter=type_filter,
        task=task_state, broken=broken, slow=slow, per_page=per_page,
        sort_col=sort_col, sort_order=sort_order,
    )


def _config_context(cp=None):
    cp = cp or load_config()
    quake = get_quake_config(cp)
    settings = {
        # 密码不回显到表单（可能是哈希）；留空表示不修改。
        'password': '',
        'bind_host': get_bind_host(cp),
        'scrape_times_per_day': cp.get('general', 'scrape_times_per_day', fallback='3'),
        'auto_scrape': cp.get('general', 'auto_scrape', fallback='true').strip().lower()
                      in ('1', 'true', 'yes', 'on', '是'),
        'auto_pipeline': cp.get('general', 'auto_pipeline', fallback='true').strip().lower()
                      in ('1', 'true', 'yes', 'on', '是'),
        'validate_hours': cp.get('general', 'validate_hours', fallback='3'),
        'validate_timeout': cp.get('general', 'validate_timeout', fallback='8'),
        'measure_seconds': cp.get('general', 'measure_seconds', fallback='30'),
        'slow_kbps': cp.get('general', 'slow_kbps', fallback='800'),
        'stall_seconds': cp.get('general', 'stall_seconds', fallback='3'),
        'auto_failover': cp.get('general', 'auto_failover', fallback='true').strip().lower()
                      in ('1', 'true', 'yes', 'on', '是'),
        'failover_interval_min': cp.get('general', 'failover_interval_min', fallback='5'),
        'task_auto_disable': cp.get('general', 'task_auto_disable', fallback='true').strip().lower()
                      in ('1', 'true', 'yes', 'on', '是'),
        'task_fail_threshold': cp.get('general', 'task_fail_threshold', fallback='3'),
        'remove_timeout_nodes': cp.get('general', 'remove_timeout_nodes', fallback='true').strip().lower()
                      in ('1', 'true', 'yes', 'on', '是'),
        'log_max_mb': str(get_log_max_mb(cp)),
        **quake,
    }
    region_rows = [
        {'province_kw': info['province_kw'], 'multicast': info['multicast'], 'enabled': info.get('enabled', True)}
        for info in get_regions(cp).values()
    ]
    source_rows = get_sources(cp)
    return settings, region_rows, source_rows


def _source_rows_from_settings(settings):
    """校验失败时从表单 settings 还原来源行（与 config_manager 的解析保持一致）。"""
    names = settings.get('source_name[]', []) or []
    types = settings.get('source_type[]', []) or []
    queries = settings.get('source_query[]', []) or []
    apis = settings.get('source_api[]', []) or []
    enabled = settings.get('source_enabled[]', []) or []
    out = []
    for i, name in enumerate(names):
        out.append({
            'name': name,
            'type': types[i] if i < len(types) else '组播',
            'query': queries[i] if i < len(queries) else '',
            'channel_api': apis[i] if i < len(apis) else '',
            'enabled': str(enabled[i] if i < len(enabled) else 'true').lower() not in ('0', 'false', 'no', 'off', '否'),
        })
    return out



CONFIG_TABS = ('general', 'quake', 'sources', 'regions', 'tasks', 'tools',
               'overview', 'backup')


def _valid_config_tab(tab, default='general'):
    return tab if tab in CONFIG_TABS else default


def _render_config(settings, region_rows, source_rows, error=None, saved=False,
                   backup_ok=None, must_change=False, active_tab='general',
                   task_flash=None, status=200):
    """渲染配置页（TAB 整合）：通用/Quake/来源/地区走主表单，扫描任务/工具箱/
    系统概览嵌入原页面 body，备份/恢复独立 TAB。仍是初始密码时不嵌入
    任务/工具箱/概览，避免绕过强制改密。"""
    if task_flash is None:
        task_flash = session.pop('flash_task', None) or {}
    config_flash = session.pop('flash_config', None) or {}
    if config_flash.get('msg') and not error:
        backup_ok = backup_ok or config_flash['msg']
        saved = True
    if must_change:
        overview_html = tasks_html = tools_html = ''
    else:
        overview_html = ipscan_panel.render_overview_body()
        tasks_html = ipscan_panel.render_tasks_body(
            msg=task_flash.get('msg', ''), msg_type=task_flash.get('msg_type', ''),
            task_form=task_flash.get('task_form'),
            task_open=bool(task_flash.get('task_open')))
        tools_html = ipscan_panel.render_tools_body(
            request.args.get('server', ''), request.args.get('ids_group', ''))
    html = render_template(
        'config.html', settings=settings, region_rows=region_rows,
        source_rows=source_rows, error=error, saved=saved, backup_ok=backup_ok,
        must_change=must_change, active_tab=_valid_config_tab(active_tab),
        scan_interval_min=ipscan_panel.get_scan_interval_min(),
        overview_html=overview_html, tasks_html=tasks_html, tools_html=tools_html)
    return (html, status) if status != 200 else html


@app.route('/config', methods=['GET', 'POST'])
def config():
    if request.method == 'POST':
        # 扫描任务 TAB 的新增/编辑/删除表单（原 /ipscan/tasks）也提交到这里
        if request.form.get('action') in ('save_task', 'delete_task'):
            if is_default_password():
                return redirect(url_for('config', tab='general', must_change='1'))
            msg, msg_type, task_form, task_open = ipscan_panel.handle_tasks_post()
            settings, region_rows, source_rows = _config_context()
            return _render_config(
                settings, region_rows, source_rows, active_tab='tasks',
                task_flash={'msg': msg, 'msg_type': msg_type,
                            'task_form': task_form, 'task_open': task_open})
        active_tab = _valid_config_tab(request.form.get('_tab'))
        settings = {
            'password': request.form.get('password', ''),
            'bind_host': request.form.get('bind_host', '127.0.0.1'),
            'scrape_times_per_day': request.form.get('scrape_times_per_day', ''),
            'validate_hours': request.form.get('validate_hours', ''),
            'validate_timeout': request.form.get('validate_timeout', ''),
            'measure_seconds': request.form.get('measure_seconds', ''),
            'slow_kbps': request.form.get('slow_kbps', ''),
            'stall_seconds': request.form.get('stall_seconds', ''),
            'auto_scrape': request.form.get('auto_scrape', ''),
            'auto_pipeline': request.form.get('auto_pipeline', ''),
            'auto_failover': request.form.get('auto_failover', ''),
            'failover_interval_min': request.form.get('failover_interval_min', ''),
            'task_auto_disable': request.form.get('task_auto_disable', ''),
            'task_fail_threshold': request.form.get('task_fail_threshold', ''),
            'remove_timeout_nodes': request.form.get('remove_timeout_nodes', ''),
            'log_max_mb': request.form.get('log_max_mb', ''),
            'api_key': request.form.get('api_key', ''),
            'geo_field': request.form.get('geo_field', ''),
            'page_size': request.form.get('page_size', ''),
            'max_pages': request.form.get('max_pages', ''),
            'search_window_months': request.form.get('search_window_months', ''),
            'quota_precheck': request.form.get('quota_precheck', ''),
            'source_name[]': request.form.getlist('source_name[]'),
            'source_type[]': request.form.getlist('source_type[]'),
            'source_query[]': request.form.getlist('source_query[]'),
            'source_api[]': request.form.getlist('source_api[]'),
            'source_enabled[]': request.form.getlist('source_enabled[]'),
        }
        province_values = request.form.getlist('province_kw[]')
        multicast_values = request.form.getlist('multicast[]')
        region_enabled_values = request.form.getlist('region_enabled[]')
        region_rows = [
            {'province_kw': province, 'multicast': multicast,
             'enabled': region_enabled_values[i] if i < len(region_enabled_values) else '1'}
            for i, (province, multicast) in enumerate(zip(province_values, multicast_values))
        ]
        if is_default_password() and not settings['password'].strip():
            settings['quota_precheck'] = bool(settings['quota_precheck'])
            return _render_config(
                settings, region_rows, _source_rows_from_settings(settings),
                error='当前仍是初始密码，请先设置至少 8 位的新密码再保存',
                saved=False, must_change=True, active_tab='general', status=400)
        try:
            # 通用设置里的扫描间隔（原系统配置页）先校验，避免主配置已保存才报错
            scan_interval_raw = request.form.get('scan_interval_min', '').strip()
            scan_interval_min = None
            if scan_interval_raw:
                try:
                    scan_interval_min = int(scan_interval_raw)
                except ValueError:
                    raise ValueError('扫描间隔必须是 1-1440 的整数分钟')
                if not 1 <= scan_interval_min <= 1440:
                    raise ValueError('扫描间隔必须是 1-1440 的整数分钟')
            save_structured_config(settings, region_rows)
            _apply_log_limits()
            if scan_interval_min is not None:
                ipscan_panel.set_scan_interval_min(scan_interval_min)
            scheduler_setup.setup_scheduler()
            return redirect(url_for('config', saved='1', tab=active_tab))
        except ValueError as e:
            settings['quota_precheck'] = bool(settings['quota_precheck'])
            source_rows = _source_rows_from_settings(settings)
            return _render_config(
                settings, region_rows, source_rows, error=str(e), saved=False,
                must_change=is_default_password(), active_tab=active_tab, status=400)

    settings, region_rows, source_rows = _config_context()
    default_tab = 'backup' if (request.args.get('backup_ok')
                               or request.args.get('backup_error')) else 'general'
    if request.args.get('server') and not request.args.get('tab'):
        default_tab = 'tools'
    return _render_config(
        settings, region_rows, source_rows,
        error=request.args.get('backup_error'),
        saved=request.args.get('saved') == '1' or bool(request.args.get('backup_ok')),
        backup_ok=request.args.get('backup_ok'),
        must_change=is_default_password(),
        active_tab=_valid_config_tab(request.args.get('tab'), default_tab))



@app.route('/backup/export')
def backup_export():
    """导出配置备份 zip（含 api_key 与密码哈希，需登录，妥善保管）。"""
    from datetime import datetime as _dt
    data = backup_mod.build_backup_zip()
    filename = f"quake360-backup-{_dt.now().strftime('%Y%m%d-%H%M%S')}.zip"
    return Response(data, mimetype='application/zip', headers={
        'Content-Disposition': f'attachment; filename="{filename}"'})


@app.route('/backup/import', methods=['POST'])
def backup_import():
    """导入恢复配置备份；恢复前自动备份当前，完成后重新排程。"""
    f = request.files.get('backup_file')
    if not f or not f.filename:
        return redirect(url_for('config', tab='backup', backup_error='请选择备份 zip 文件'))
    try:
        count, auto_path = backup_mod.restore_backup_zip(f.read())
    except ValueError as e:
        return redirect(url_for('config', tab='backup', backup_error=str(e)))
    try:
        _apply_log_limits()
        scheduler_setup.setup_scheduler()
    except Exception:
        pass
    return redirect(url_for('config', tab='backup', backup_ok=f'已恢复 {count} 个文件，恢复前自动备份在 {auto_path}'))


@app.route('/history')
def history():
    try:
        page = int(request.args.get('page', 1))
    except ValueError:
        page = 1
    if page < 1:
        page = 1
    rows, total = get_history(page, 20)
    total_pages = max(1, (total + 20 - 1) // 20)
    return render_template(
        'history.html', rows=rows, page=page, total_pages=total_pages, total=total,
    )


@app.route('/action/<name>', methods=['POST'])
def action(name):
    if name not in ('scrape', 'validate', 'streamcheck', 'cleanup'):
        return jsonify({'ok': False, 'msg': '未知操作'})
    # 同步占用运行标记（锁内检查+置位），快速双击不会双开；
    # 与定时任务的互斥由 tasks 全局任务锁兜底（TaskBusy）。
    with _task_state_lock:
        if task_state['running']:
            return jsonify({'ok': False, 'msg': '已有任务在运行，请稍候'})
        task_state['running'] = True
        task_state['msg'] = '任务进行中…'

    def worker():
        try:
            if name == 'scrape':
                result = run_scrape_pipeline(
                    progress=lambda m: task_state.__setitem__('msg', m))
                task_state['msg'] = result.get('msg') or (
                    f'采集完成，本次新增/更新有效地址 {result["scraped"]} 条')
            elif name == 'validate':
                run_validate()
                task_state['msg'] = '全量验证完成'
            elif name == 'streamcheck':
                valid_n, broken_n, slow_n = run_stream_check()
                task_state['msg'] = f'断流/卡顿检测完成：{valid_n} 条正常，{broken_n} 条断流，{slow_n} 条卡顿'
            elif name == 'cleanup':
                n = run_cleanup()
                task_state['msg'] = f'清理完成，共删除 {n} 条（卡顿 + 断流）'
            archive_snapshot()
        except TaskBusy:
            task_state['msg'] = '已有任务在运行（可能是定时任务），本次已跳过'
        except Exception as e:
            task_state['msg'] = f'出错: {e}'
        finally:
            with _task_state_lock:
                task_state['running'] = False

    threading.Thread(target=worker, daemon=True).start()
    return jsonify({'ok': True, 'msg': '任务已启动，请刷新查看进度'})


@app.route('/clear_log', methods=['POST'])
def clear_log():
    """清空运行日志文件 data/app.log。"""
    log_path = os.path.join(BASE, 'data', 'app.log')
    try:
        if os.path.exists(log_path):
            open(log_path, 'w', encoding='utf-8').close()
        return jsonify({'ok': True, 'msg': '日志已清空'})
    except Exception as e:
        return jsonify({'ok': False, 'msg': f'清空失败: {e}'}), 500


@app.route('/clear_history', methods=['POST'])
def clear_history():
    """清空每日验证历史记录（daily_log 表）。"""
    from db import _conn
    with _conn() as conn:
        c = conn.cursor()
        c.execute('DELETE FROM daily_log')
        conn.commit()
        n = c.rowcount
    # 同步清理存档目录（可选：保留 archive 不动，只清 DB）
    return jsonify({'ok': True, 'msg': f'历史记录已清空，共删除 {n} 条'})


@app.route('/status')
def status():
    return jsonify(task_state)


def _safe_next(target):
    """只允许站内相对路径跳转，防开放重定向到外部站。"""
    if not target or not isinstance(target, str):
        return None
    target = target.strip()
    if not target.startswith('/') or target.startswith('//') or '\\' in target:
        return None
    parsed = urlparse(target)
    if parsed.scheme or parsed.netloc:
        return None
    return target


def _import_row_to_task(row):
    play_url = row['play_url']
    if row.get('type') == '酒店' and not row.get('channel'):
        channels = get_hotel_channels(row['ip'], row['port'], valid_only=True)
        if channels:
            play_url = channels[0]['play_url']
    name = ' '.join(x for x in [row.get('geo') or row.get('region') or '',
                                 row.get('isp') or ''] if x).strip()
    return ipscan_panel.import_task_from_play_url(play_url, name)


@app.route('/import_task/<int:id_>', methods=['POST'])
def import_task(id_):
    """把地址列表的一条完整播放地址导入扫描任务。"""
    row = next((r for r in get_all_ips() if r['id'] == id_), None)
    if not row:
        return jsonify({'ok': False, 'msg': '地址不存在'}), 404
    ok, msg = _import_row_to_task(row)
    return jsonify({'ok': ok, 'msg': msg})


@app.route('/import_tasks', methods=['POST'])
def import_tasks():
    """批量把勾选的播放地址导入扫描任务，重复的自动跳过。"""
    data = request.get_json(silent=True) or {}
    ids = data.get('ids') or []
    if not isinstance(ids, list) or not ids:
        return jsonify({'ok': False, 'msg': '请先勾选要导入的地址'}), 400
    rows = {r['id']: r for r in get_all_ips()}
    imported, skipped, failed = 0, 0, 0
    details = []
    for id_ in ids[:200]:
        row = rows.get(id_)
        if not row:
            failed += 1
            continue
        ok, msg = _import_row_to_task(row)
        if ok:
            imported += 1
        elif '已在扫描任务中' in msg:
            skipped += 1
        else:
            failed += 1
        details.append(msg)
    msg = f'批量导入完成：新增 {imported} 个任务'
    if skipped:
        msg += f'，跳过已存在 {skipped} 个'
    if failed:
        msg += f'，失败 {failed} 个'
    return jsonify({'ok': imported > 0 or skipped > 0, 'msg': msg,
                    'imported': imported, 'skipped': skipped, 'failed': failed,
                    'details': details})


@app.route('/delete/<int:id_>', methods=['POST'])
def delete_single(id_):
    """手动删除单条地址，删除后回到原列表页（保留筛选/排序/分页参数）。"""
    delete_ip(id_)
    return redirect(_safe_next(request.args.get('next')) or url_for('index'))


@app.route('/quota')
def quota():
    """查询 Quake 账号额度/积分。返回 JSON：{ok, msg, quota}（不返回原始响应）。"""
    cp = load_config()
    qk = get_quake_config(cp).get('api_key', '')
    ok, msg, info = get_user_info(qk)
    if not ok:
        return jsonify({'ok': False, 'msg': msg, 'quota': {}})
    extracted = _extract_quota_info(info)
    return jsonify({'ok': True, 'msg': msg, 'quota': extracted})


@app.template_filter('cn_isp')
def cn_isp_filter(isp):
    """安全兜底：若 ISP 仍含英文字母（未映射的英文组织名），在列表中隐藏。"""
    if not isp:
        return ''
    if re.search(r'[a-zA-Z]', str(isp)):
        return ''
    return isp


@app.template_filter('clean_ch')
def clean_channel_filter(name):
    """频道名展示时清洗：去除 s 前缀、mojibake 等已入库的脏数据。"""
    if not name:
        return name
    return _clean_channel_name(str(name))


@app.template_filter('ip_port')
def ip_port_filter(url):
    """从播放地址提取 host:port，默认显示用。"""
    if not url:
        return ''
    try:
        parsed = urlparse(str(url))
        host = parsed.hostname or ''
        port = parsed.port
        if port and port != 80 and port != 443:
            return f'{host}:{port}'
        return host
    except Exception:
        return url


@app.context_processor
def inject_globals():
    """分页窗口计算：当前页前后各 2 页，尽量保持 5 个页码可见。"""
    def pager_window(page, total_pages, window=2, min_visible=5):
        page = max(1, min(page, total_pages))
        start = max(1, page - window)
        end = min(total_pages, page + window)
        if end - start + 1 < min_visible:
            if start == 1:
                end = min(total_pages, start + min_visible - 1)
            else:
                start = max(1, end - min_visible + 1)
        return start, end
    return dict(pager_window=pager_window, csrf_token=_ensure_csrf_token)


@app.route('/logs')
def logs():
    """日志页 TAB：运行日志（data/app.log 倒序分页）| 扫描日志（scanner.log）。"""
    try:
        page = int(request.args.get('page', 1))
    except ValueError:
        page = 1
    if page < 1:
        page = 1
    per_page = 50
    log_path = os.path.join(BASE, 'data', 'app.log')

    if os.path.exists(log_path):
        with open(log_path, 'r', encoding='utf-8', errors='replace') as f:
            all_lines = f.readlines()
    else:
        all_lines = []

    total = len(all_lines)
    total_pages = max(1, (total + per_page - 1) // per_page)
    page = min(page, total_pages)

    start = (page - 1) * per_page
    end = start + per_page
    lines = list(reversed(all_lines))[start:end]

    return render_template(
        'logs.html', lines=lines, page=page, total_pages=total_pages,
        total=total, per_page=per_page,
        active_log_tab='scan' if request.args.get('tab') == 'scan' else 'run',
        scan_log_html=ipscan_panel.render_scan_log_body(),
    )


def _loc_label(r):
    """归属地 + 运营商；缺失时回退到配置地区。"""
    geo = r.get('geo') or ''
    isp = r.get('isp') or ''
    loc = f"{geo} {isp}".strip()
    return loc or r.get('region') or r.get('ip') or ''


def _clean_export_field(text):
    """清洗导出字段：去掉换行/引号/逗号等会破坏 M3U/TXT 结构的字符。"""
    return re.sub(r'[\r\n"\t,]+', ' ', str(text or '')).strip()


def _clean_export_url(url):
    return re.sub(r'[\s\r\n]+', '', str(url or ''))


def _build_m3u(rows, title):
    lines = ['#EXTM3U', f'#PLAYLIST:{_clean_export_field(title)}']
    for r in rows:
        name = _clean_export_field(_loc_label(r))
        url = _clean_export_url(r['play_url'])
        if not url:
            continue
        lines.append(f'#EXTINF:-1 tvg-name="{name}",{name}')
        lines.append(url)
    return '\n'.join(lines) + '\n'


def _build_txt(rows):
    out = []
    for r in rows:
        loc = _clean_export_field(_loc_label(r))
        url = _clean_export_url(r['play_url'])
        if not url:
            continue
        out.append(f"{url}\t{loc}\t{r.get('speed_ms') or '-'}\t{r.get('status','valid')}")
    return '\n'.join(out) + '\n'


@app.route('/export/<fmt>')
def export(fmt):
    if fmt not in ('m3u', 'txt'):
        return Response('not supported', status=400)
    scope = request.args.get('scope', 'valid')
    if scope == 'all':
        rows = get_all_ips()
    else:
        rows = get_ips_export_valid()  # 仅有效：排除卡顿与断流（live_status 非 valid/未检测）
    today = date.today().isoformat()
    if fmt == 'm3u':
        body = _build_m3u(rows, f'组播IP {today}')
        filename = f'iptv-valid-{today}.m3u' if scope == 'valid' else f'iptv-all-{today}.m3u'
        return Response(
            body, mimetype='audio/x-mpegurl',
            headers={'Content-Disposition': f'attachment; filename="{filename}"'},
        )
    body = _build_txt(rows)
    filename = f'iptv-valid-{today}.txt' if scope == 'valid' else f'iptv-all-{today}.txt'
    return Response(
        body, mimetype='text/plain; charset=utf-8',
        headers={'Content-Disposition': f'attachment; filename="{filename}"'},
    )


_init_lock = threading.Lock()
_initialized = False


def init_app():
    """初始化数据库/令牌/调度器/扫描线程，只执行一次。

    gunicorn 以 workers=1 导入 app 时在此初始化（见 entrypoint.sh）；
    本地 python app.py 同样走这里。QUAKE360_NO_INIT=1 可跳过（测试/工具导入）。
    """
    global _initialized
    with _init_lock:
        if _initialized:
            return
        _initialized = True
    init_db()
    token_auth.refresh_on_startup()
    scheduler_setup.setup_scheduler()
    ipscan_panel.init_ipscan()
    ipscan_panel.start_scanner()


if os.environ.get('QUAKE360_NO_INIT') != '1':
    init_app()


if __name__ == '__main__':
    app.run(host=get_bind_host(), port=6605, debug=False)
