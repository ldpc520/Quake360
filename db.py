"""SQLite 数据库：管理采集到的有效 IP、每日验证日志、连续失效删除与历史存档。"""
import os
import sqlite3
import threading

BASE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE, 'data')
DB_PATH = os.path.join(DATA_DIR, 'iptv.db')

_lock = threading.Lock()


def _conn():
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with _lock, _conn() as conn:
        c = conn.cursor()
        # 迁移中断恢复：ips 不存在但 ips_new 存在 = 上次重建在 DROP 后、RENAME 前中断，
        # 先把 ips_new 恢复为 ips，避免下面 CREATE 空表后误删数据。
        tables = {r['name'] for r in c.execute(
            "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if 'ips' not in tables and 'ips_new' in tables:
            c.execute('ALTER TABLE ips_new RENAME TO ips')
        c.execute('''CREATE TABLE IF NOT EXISTS ips (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ip TEXT NOT NULL,
            port INTEGER NOT NULL,
            region TEXT NOT NULL,
            multicast TEXT NOT NULL,
            play_url TEXT NOT NULL,
            status TEXT DEFAULT 'valid',
            speed_ms REAL,
            consecutive_fails INTEGER DEFAULT 0,
            first_seen TEXT,
            last_seen TEXT,
            last_checked TEXT,
            live_status TEXT,
            live_checked TEXT,
            live_kbps REAL,
            geo TEXT,
            isp TEXT,
            type TEXT DEFAULT '组播',
            channel TEXT,
            source_ip TEXT,
            source_port INTEGER,
            source_name TEXT,
            last_fail_date TEXT,
            UNIQUE(ip, port, region, channel)
        )''')
        # 旧库兼容：补充新增列（重复执行忽略报错）
        for col in ('live_status TEXT', 'live_checked TEXT', 'live_kbps REAL',
                    'geo TEXT', 'isp TEXT', 'type TEXT', 'channel TEXT',
                    'source_ip TEXT', 'source_port INTEGER', 'source_name TEXT',
                    'last_fail_date TEXT'):
            try:
                c.execute(f'ALTER TABLE ips ADD COLUMN {col}')
            except sqlite3.OperationalError:
                pass
        # 迁移：把旧 UNIQUE(ip,port,region) 升级为 UNIQUE(ip,port,region,channel)
        _migrate_ips_unique(c)
        # channel 为 NULL 时普通 UNIQUE 不生效（NULL 互不相等），
        # 先去重（同 ip/port/region/channel 保留最早一条），再建表达式唯一索引兜底。
        c.execute('''DELETE FROM ips WHERE id NOT IN (
            SELECT MIN(id) FROM ips
            GROUP BY ip, port, region, COALESCE(channel, ''))''')
        c.execute('''CREATE UNIQUE INDEX IF NOT EXISTS idx_ips_unique_channel
                     ON ips(ip, port, region, COALESCE(channel, ''))''')
        c.execute('''CREATE TABLE IF NOT EXISTS daily_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            log_date TEXT,
            ip TEXT,
            port INTEGER,
            region TEXT,
            status TEXT,
            speed_ms REAL
        )''')
        conn.commit()


def health_score(row):
    """节点健康分 0-100，简单可解释：

    基础 100 分；
    延迟：≤100ms 不扣，≤300 扣10，≤800 扣25，>800 扣40，未知扣15；
    直播状态：valid 不扣，未检测扣10，slow 扣30，broken 扣60；
    连续失效：每次扣10，最多扣40。
    """
    score = 100
    speed = row.get('speed_ms') if isinstance(row, dict) else None
    if not speed:
        score -= 15
    elif speed <= 100:
        pass
    elif speed <= 300:
        score -= 10
    elif speed <= 800:
        score -= 25
    else:
        score -= 40
    live = row.get('live_status') if isinstance(row, dict) else None
    score -= {'valid': 0, 'slow': 30, 'broken': 60}.get(live, 10)
    fails = 0
    try:
        fails = int(row.get('consecutive_fails') or 0)
    except (TypeError, ValueError):
        fails = 0
    score -= min(40, max(0, fails) * 10)
    return max(0, min(100, score))


# 与 health_score 一致的 SQL 表达式（供列表按健康分排序）
_HEALTH_SQL = """MAX(0, MIN(100, 100
    - CASE WHEN speed_ms IS NULL OR speed_ms = 0 THEN 15
           WHEN speed_ms <= 100 THEN 0
           WHEN speed_ms <= 300 THEN 10
           WHEN speed_ms <= 800 THEN 25 ELSE 40 END
    - CASE live_status WHEN 'valid' THEN 0 WHEN 'slow' THEN 30
           WHEN 'broken' THEN 60 ELSE 10 END
    - MIN(40, MAX(0, COALESCE(consecutive_fails, 0)) * 10)))"""


def _migrate_ips_unique(c):
    """若 ips 的唯一索引未包含 channel 列，则重建表以加入 channel，避免酒店频道同 ip:port 冲突。"""
    idxs = c.execute("PRAGMA index_list(ips)").fetchall()
    for idx in idxs:
        if idx['unique']:
            cols = [r['name'] for r in c.execute(f"PRAGMA index_info({idx['name']})").fetchall()]
            if set(cols) >= {'ip', 'port', 'region', 'channel'}:
                return  # 已是新约束
    # 需要重建；ips 与 ips_new 同时存在说明上次迁移中途中断，
    # ips 仍是数据源，残留的 ips_new 直接清理后重跑。
    c.execute('DROP TABLE IF EXISTS ips_new')
    c.execute('''CREATE TABLE ips_new (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ip TEXT NOT NULL, port INTEGER NOT NULL, region TEXT NOT NULL,
        multicast TEXT NOT NULL, play_url TEXT NOT NULL, status TEXT DEFAULT 'valid',
        speed_ms REAL, consecutive_fails INTEGER DEFAULT 0,
        first_seen TEXT, last_seen TEXT, last_checked TEXT,
        live_status TEXT, live_checked TEXT, live_kbps REAL,
        geo TEXT, isp TEXT, type TEXT DEFAULT '组播',
        channel TEXT, source_ip TEXT, source_port INTEGER, source_name TEXT,
        last_fail_date TEXT,
        UNIQUE(ip, port, region, channel)
    )''')
    c.execute('''INSERT OR IGNORE INTO ips_new
        (id, ip, port, region, multicast, play_url, status, speed_ms, consecutive_fails,
         first_seen, last_seen, last_checked, live_status, live_checked, live_kbps,
         geo, isp, type, channel, source_ip, source_port, source_name, last_fail_date)
        SELECT id, ip, port, region, multicast, play_url, status, speed_ms, consecutive_fails,
         first_seen, last_seen, last_checked, live_status, live_checked, live_kbps,
         geo, isp, COALESCE(type, '组播'), channel, source_ip, source_port, source_name,
         last_fail_date
        FROM ips''')
    c.execute('DROP TABLE ips')
    c.execute('ALTER TABLE ips_new RENAME TO ips')


def add_or_update_ip(ip, port, region, multicast, play_url, speed, today, geo='', isp='',
                      type='组播', channel=None, source_ip=None, source_port=None, source_name=None):
    """新增或更新一条有效 IP。若此前失效，恢复为有效并清零连续失效计数。
    geo/isp 为该 IP 的归属地与运营商（采集时从 Quake 资产提取）。
    type 为来源类型（组播/酒店/直播代理/代理）；
    channel/source_ip/source_port/source_name 用于酒店频道归属与接口匹配。"""
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute('SELECT id, consecutive_fails FROM ips WHERE ip=? AND port=? AND region=? AND COALESCE(channel,\'\')=COALESCE(?,\'\')',
                  (ip, port, region, channel))
        row = c.fetchone()
        if row:
            c.execute('''UPDATE ips SET status='valid', speed_ms=?, consecutive_fails=0, last_fail_date=NULL,
                        last_seen=?, last_checked=?, geo=?, isp=?, type=?, channel=?, source_ip=?, source_port=?, source_name=?
                        WHERE id=?''',
                      (speed, today, today, geo, isp, type, channel, source_ip, source_port, source_name, row['id']))
        else:
            c.execute('''INSERT INTO ips
                (ip,port,region,multicast,play_url,status,speed_ms,consecutive_fails,first_seen,last_seen,last_checked,geo,isp,type,channel,source_ip,source_port,source_name)
                VALUES (?,?,?,?,?,'valid',?,0,?,?,?,?,?,?,?,?,?,?)''',
                      (ip, port, region, multicast, play_url, speed, today, today, today,
                       geo, isp, type, channel, source_ip, source_port, source_name))
        conn.commit()


def update_validation(id_, status, speed, fails, today):
    with _lock, _conn() as conn:
        c = conn.cursor()
        live = 'valid' if status == 'valid' else 'broken'
        if status == 'valid':
            c.execute('''UPDATE ips SET status='valid', speed_ms=?, consecutive_fails=0, last_fail_date=NULL,
                        last_checked=?, last_seen=?, live_status=?, live_kbps=NULL WHERE id=?''',
                      (speed, today, today, live, id_))
        else:
            c.execute('''UPDATE ips SET status='invalid', speed_ms=?, consecutive_fails=?,
                        last_fail_date=?,
                        last_checked=?, live_status=?, live_kbps=NULL WHERE id=?''',
                      (speed, fails, today, today, live, id_))
        conn.commit()


def update_live_status(id_, live_status, speed, kbps, today):
    """断流/卡顿检测：仅更新即时直播状态，不计入连续失效、不影响删除逻辑。
    live_status: 'valid' 有效 | 'broken' 断流 | 'slow' 卡顿（持续码率不足）。"""
    with _lock, _conn() as conn:
        c = conn.cursor()
        if live_status == 'valid':
            c.execute('''UPDATE ips SET live_status='valid', speed_ms=?, live_kbps=?,
                        live_checked=? WHERE id=?''', (speed, kbps, today, id_))
        else:
            c.execute('''UPDATE ips SET live_status=?, live_kbps=?, live_checked=?
                        WHERE id=?''', (live_status, kbps, today, id_))
        conn.commit()


def count_live_broken():
    """当前有效地址中断流（live_status='broken'）的数量。"""
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*) AS n FROM ips WHERE status='valid' AND live_status='broken'")
        return c.fetchone()['n']


def count_live_slow():
    """当前有效地址中卡顿（live_status='slow'）的数量。"""
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute("SELECT COUNT(*) AS n FROM ips WHERE status='valid' AND live_status='slow'")
        return c.fetchone()['n']


def get_ips_export_valid():
    """导出「仅有效」语义：排除卡顿与断流，只保留 有效 / 未检测。

    额外排除酒店设备根记录（type='酒店' 且 channel IS NULL）：其 play_url 是设备首页
    http://ip:port/，并非可播放的电视流，混入 M3U/TXT 会让播放器报错。酒店频道明细
    （channel IS NOT NULL）是真正可播放的地址，予以保留。
    """
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute("""SELECT * FROM ips
                     WHERE status='valid'
                       AND (live_status IS NULL OR live_status='valid')
                       AND (type != '酒店' OR channel IS NOT NULL)
                     ORDER BY speed_ms ASC""")
        return [dict(r) for r in c.fetchall()]


def delete_live_bad():
    """批量删除当前有效地址中的卡顿与断流（live_status IN 'broken','slow'）。
    返回删除条数；不影响 daily 失效删除逻辑。"""
    with _lock, _conn() as conn:
        c = conn.cursor()
        # 先删将被清理的酒店根记录名下的频道，避免频道成孤儿
        c.execute("""DELETE FROM ips
                     WHERE type='酒店' AND channel IS NOT NULL
                       AND EXISTS (
                           SELECT 1 FROM ips AS root
                           WHERE root.ip = ips.ip AND root.port = ips.port
                             AND root.type='酒店' AND root.channel IS NULL
                             AND root.status='valid'
                             AND root.live_status IN ('broken', 'slow'))""")
        c.execute("""DELETE FROM ips
                     WHERE status='valid'
                       AND live_status IN ('broken', 'slow')""")
        n = c.rowcount
        conn.commit()
        return n


def delete_ip(id_):
    """删除一条记录；若是酒店设备根记录，连同其频道明细一并删除防孤儿。"""
    with _lock, _conn() as conn:
        c = conn.cursor()
        row = c.execute('SELECT ip, port, type, channel FROM ips WHERE id=?',
                        (id_,)).fetchone()
        if row and row['type'] == '酒店' and not row['channel']:
            c.execute("""DELETE FROM ips WHERE ip=? AND port=?
                         AND type='酒店' AND channel IS NOT NULL""",
                      (row['ip'], row['port']))
        c.execute('DELETE FROM ips WHERE id=?', (id_,))
        conn.commit()


def get_all_ips():
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute('SELECT * FROM ips ORDER BY speed_ms ASC')
        return [dict(r) for r in c.fetchall()]


def get_all_valid():
    """当前所有 status='valid' 的记录（供每日验证使用）。"""
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute("SELECT * FROM ips WHERE status='valid' ORDER BY speed_ms ASC")
        return [dict(r) for r in c.fetchall()]


def get_stream_check_ips():
    """返回首页地址列表中展示的有效记录（不做分页），用于断流/卡顿检测。

    过滤条件与 get_valid_ips 保持一致：酒店类型只保留设备根记录（channel IS NULL），
    不对每个频道明细重复拉流，从而将检测量与页面可见列表对齐。
    """
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute("""SELECT * FROM ips
                     WHERE status='valid'
                       AND (type != '酒店' OR channel IS NULL)
                     ORDER BY speed_ms ASC""")
        return [dict(r) for r in c.fetchall()]


def get_distinct_regions():
    """返回当前库中出现的全部不同 region（供列表筛选下拉使用，独立于配置）。"""
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute("SELECT DISTINCT region FROM ips WHERE region IS NOT NULL AND region != '' ORDER BY region")
        return [r['region'] for r in c.fetchall()]


def get_valid_ips(page, per_page, region='', type='', sort_col='speed_ms', sort_order='asc'):
    """返回 (rows, total)。可按 region 与 type 过滤，支持点击表头排序。"""
    allowed_cols = {
        'play_url': 'play_url',
        'geo': "COALESCE(geo, region)",
        'type': "COALESCE(source_name, type)",
        'speed_ms': 'speed_ms',
        'live_status': "COALESCE(live_status, '')",
        'health': _HEALTH_SQL,
    }
    col_sql = allowed_cols.get(sort_col, 'speed_ms')
    order = 'ASC' if str(sort_order).lower() == 'asc' else 'DESC'

    with _lock, _conn() as conn:
        c = conn.cursor()
        wheres = ["status='valid'"]
        # 酒店类型在列表中只展示设备根记录（channel IS NULL），频道明细折叠在随机抽取里
        wheres.append("(type != '酒店' OR channel IS NULL)")
        params = []
        if region:
            wheres.append('region=?')
            params.append(region)
        if type:
            wheres.append('type=?')
            params.append(type)
        where_sql = ' AND '.join(wheres)
        c.execute(f"SELECT COUNT(*) AS n FROM ips WHERE {where_sql}", params)
        total = c.fetchone()['n']

        if sort_col == 'live_status':
            # 状态语义排序：有效 < 卡顿 < 断流 < 未检测；DESC 时反向
            if order == 'ASC':
                order_sql = """CASE live_status
                    WHEN 'valid' THEN 1
                    WHEN 'slow' THEN 2
                    WHEN 'broken' THEN 3
                    ELSE 4
                END ASC"""
            else:
                order_sql = """CASE live_status
                    WHEN 'broken' THEN 1
                    WHEN 'slow' THEN 2
                    WHEN 'valid' THEN 3
                    ELSE 4
                END ASC"""
        else:
            order_sql = f'{col_sql} {order}'
        c.execute(f"""SELECT * FROM ips WHERE {where_sql}
                     ORDER BY {order_sql} LIMIT ? OFFSET ?""",
                  params + [per_page, (page - 1) * per_page])
        rows = [dict(r) for r in c.fetchall()]
        for r in rows:
            r['health'] = health_score(r)
        return rows, total


def get_distinct_types():
    """返回当前库中出现的全部不同 type（供筛选下拉使用）。"""
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute("SELECT DISTINCT type FROM ips WHERE type IS NOT NULL AND type != '' ORDER BY type")
        return [r['type'] for r in c.fetchall()]


def delete_hotel_roots_without_channels():
    """清理没有频道明细的酒店设备根记录（channel IS NULL 且该 ip:port 下无频道）。"""
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute('''DELETE FROM ips
                     WHERE type='酒店' AND channel IS NULL
                       AND NOT EXISTS (
                           SELECT 1 FROM ips AS ch
                           WHERE ch.ip = ips.ip AND ch.port = ips.port
                             AND ch.type='酒店' AND ch.channel IS NOT NULL
                       )''')
        n = c.rowcount
        conn.commit()
        return n


def get_hotel_channels(ip, port, valid_only=True):
    """返回某酒店设备下的所有频道记录 [(row_dict), ...]，用于列表随机抽取展示。"""
    with _lock, _conn() as conn:
        c = conn.cursor()
        wheres = ["ip=?", "port=?", "type='酒店'", "channel IS NOT NULL"]
        params = [ip, port]
        if valid_only:
            wheres.append("status='valid'")
            wheres.append("(live_status IS NULL OR live_status='valid')")
        sql = 'SELECT * FROM ips WHERE ' + ' AND '.join(wheres)
        c.execute(sql, params)
        return [dict(r) for r in c.fetchall()]


def log_daily(log_date, ip, port, region, status, speed):
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute('''INSERT INTO daily_log (log_date,ip,port,region,status,speed_ms)
                     VALUES (?,?,?,?,?,?)''',
                  (log_date, ip, port, region, status, speed))
        conn.commit()


def get_history(page, per_page):
    with _lock, _conn() as conn:
        c = conn.cursor()
        c.execute('SELECT COUNT(*) AS n FROM daily_log')
        total = c.fetchone()['n']
        c.execute('''SELECT * FROM daily_log ORDER BY id DESC LIMIT ? OFFSET ?''',
                  (per_page, (page - 1) * per_page))
        rows = [dict(r) for r in c.fetchall()]
        for r in rows:
            r['health'] = health_score(r)
        return rows, total
