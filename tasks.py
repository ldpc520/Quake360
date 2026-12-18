"""采集 / 验证 编排任务

采集流程：
  1. 遍历 config 中每个地区
  2. 用 Quake 360 API 搜索 udpxy 服务器，提取 ip:port（免费账户每页最多 50 条）
  3. 用该地区对应的组播ID 构造播放地址并 aiohttp 拉流验证
  4. 有效者入库；全部记录每日日志；生成当日历史存档

验证流程（每天一次）：
  对所有已存档 IP 重新拉流验证；连续 3 天失效则删除。
"""
import asyncio
import logging
import threading
import os
import random
from datetime import date

from config_manager import (
    atomic_write_text, get_regions, get_quake_config, load_config, get_sources,
)
from quake_scraper import (
    scrape_query, fill_query, make_session, get_user_info,
    _extract_quota_info, _norm_channel_url, check_reachable,
    probe_hotel_channels,
)
from validator import (
    validate_batch, validate_batch_detailed, measure_batch,
    check_m3u8_batch_detailed,
)
from db import (
    init_db, add_or_update_ip, update_validation, delete_ip,
    get_all_ips, log_daily, update_live_status, delete_live_bad,
    delete_hotel_roots_without_channels, get_hotel_channels, get_ips_export_valid,
    get_stream_check_ips, health_score, channel_fingerprint, get_live_bad_ips,
    set_hotel_fingerprint, replace_hotel_channels, hotel_group_name,
    get_hotel_root, mark_hotel_unverified,
)

logger = logging.getLogger(__name__)

# 全局任务互斥锁：手动/定时触发的采集、验证、断流检测、清理互斥，
# 重复触发直接跳过（抛 TaskBusy），避免并发写库与重复计数。
_task_lock = threading.Lock()


class TaskBusy(Exception):
    """已有任务在运行，本次触发被跳过。"""


def _guarded(fn):
    def wrapper(*args, **kwargs):
        if not _task_lock.acquire(blocking=False):
            raise TaskBusy('已有任务在运行，本次已跳过')
        try:
            return fn(*args, **kwargs)
        finally:
            _task_lock.release()
    wrapper.__name__ = fn.__name__
    return wrapper

# 线程局部事件循环：复用 loop，避免每次 asyncio.run 反复 new/close 的开销；
# 每个线程持有独立 loop，规避同一 loop 跨线程 run_until_complete 的冲突。
_loop_local = threading.local()


def run_async(coro):
    loop = getattr(_loop_local, 'loop', None)
    if loop is None or loop.is_closed():
        loop = asyncio.new_event_loop()
        _loop_local.loop = loop
    return loop.run_until_complete(coro)


BASE = os.path.dirname(os.path.abspath(__file__))
# 存档放 data/ 下：Docker 部署时 data 是持久卷，容器重建不丢存档
ARCHIVE_DIR = os.path.join(BASE, 'data', 'archive')


def _today():
    return date.today().isoformat()


def _check_quota_budget(quake, required_calls):
    """采集前检查 Quake 本月剩余查询额度。返回 (ok, reason)。
    注意：Quake 发起搜索消耗的是『月度查询额度』(quota_remain)，
    credits 是查看结果详情的深度积分，不影响能否发起查询，故不再据此拦截。"""
    if not quake.get('quota_precheck'):
        return True, 'precheck disabled'
    if required_calls <= 0:
        return True, 'no work'
    ok, msg, info = get_user_info(quake.get('api_key', ''))
    if not ok:
        return False, f'额度检查失败：{msg}（将跳过本次采集）'
    extracted = _extract_quota_info(info or {})
    reasons = []
    qr = extracted.get('quota_remain')
    if qr is not None:
        try:
            if int(qr) < required_calls:
                reasons.append(
                    f'本月剩余查询额度 {qr} < 本次需要 {required_calls} 次'
                )
        except (TypeError, ValueError):
            pass
    if reasons:
        return False, '；'.join(reasons) + '，跳过本次采集以免无效请求'
    return True, msg


def _run_scrape():
    init_db()
    cleaned = delete_hotel_roots_without_channels()
    if cleaned:
        logger.info(f'[scrape] 清理 {cleaned} 条无频道明细的酒店设备记录')
    cp = load_config()
    quake = get_quake_config(cp)
    timeout = cp.getint('general', 'validate_timeout', fallback=8)
    api_key = quake['api_key']
    page_size = quake['page_size']
    max_pages = quake['max_pages']
    geo_field = quake['geo_field']
    regions = get_regions(cp)
    sources = [s for s in get_sources(cp) if s.get('enabled', True)]
    disabled_names = [s['name'] for s in get_sources(cp) if not s.get('enabled', True)]
    today = _today()
    found_valid = []

    if not api_key:
        logger.warning('[scrape] 未配置 api_key，请先在「配置」页填写 Quake API Key')
        return found_valid
    if not regions:
        logger.warning('[scrape] 未配置任何地区，跳过采集')
        return found_valid
    if not sources:
        if disabled_names:
            logger.warning(f'[scrape] 全部来源已禁用（{", ".join(disabled_names)}），跳过采集')
        else:
            logger.warning('[scrape] 未配置任何搜索来源，跳过采集')
        return found_valid

    valid_regions = [info for info in regions.values() if info.get('multicast') and info.get('enabled', True)]

    # 额度预算：每个（启用来源×地区）一次搜索 × max_pages
    queries_count = 0
    for src in sources:
        if '{province}' in src['query']:
            queries_count += len(valid_regions) * max_pages
        else:
            queries_count += max_pages
    budget_ok, reason = _check_quota_budget(quake, queries_count)
    if not budget_ok:
        logger.info(f'[scrape] {reason}')
        return found_valid

    session = make_session(api_key)
    try:
        return _run_scrape_sources(
            sources, valid_regions, quake, api_key, page_size, max_pages,
            geo_field, timeout, today, found_valid, session)
    finally:
        session.close()


def _run_scrape_sources(sources, valid_regions, quake, api_key, page_size,
                        max_pages, geo_field, timeout, today, found_valid, session):
    # 酒店接口候选列表（按配置顺序，用于自动匹配）
    hotel_sources = [s for s in sources if s['type'] == '酒店']

    for src in sources:
        stype = src['type']
        has_ph = '{province}' in src['query']
        region_list = valid_regions if has_ph else [None]
        for rinfo in region_list:
            try:
                province_kw = rinfo['province_kw'] if rinfo else ''
                multicast = rinfo['multicast'] if rinfo else ''
                query = fill_query(src['query'], province=province_kw)
                pairs = scrape_query(
                    query, api_key=api_key, page_size=page_size, max_pages=max_pages,
                    session=session, timeout=timeout,
                    window_months=quake.get('search_window_months', 6),
                )
                logger.info(f'[scrape][{src["name"]}] {province_kw or "全局"} 抓到 {len(pairs)} 条')
                if not pairs:
                    continue

                if stype == '组播':
                    _scrape_multicast(pairs, province_kw, multicast, geo_field, timeout, today, found_valid)
                else:
                    _scrape_nonmulticast(src, pairs, province_kw, timeout, today, found_valid, hotel_sources)
            except Exception as e:
                # 单个来源/地区异常不拖垮整轮：记录后继续下一个
                logger.exception(f'[scrape][{src["name"]}] 处理失败，跳过: {e}')
                continue
    archive_snapshot()
    logger.info(f'[scrape] 本次新增/更新有效地址 {len(found_valid)} 条')
    return found_valid


def _scrape_multicast(pairs, province_kw, multicast, geo_field, timeout, today, found_valid):
    meta = []
    urls = []
    for ip, port, geo, isp in pairs:
        play_url = f'http://{ip}:{port}/udp/{multicast}'
        meta.append((ip, port, province_kw, multicast, play_url, geo, isp))
        urls.append(play_url)
    results = run_async(validate_batch(urls, timeout=timeout))
    for (ip, port, province_kw, multicast, play_url, geo, isp), (ok, speed) in zip(meta, results):
        if ok:
            add_or_update_ip(ip, port, province_kw, multicast, play_url, speed, today,
                             geo, isp, type='组播')
            log_daily(today, ip, port, province_kw, 'valid', speed)
            found_valid.append(play_url)
        else:
            log_daily(today, ip, port, province_kw, 'invalid', None)


def _scrape_nonmulticast(src, pairs, province_kw, timeout, today, found_valid, hotel_sources):
    """酒店/直播代理/代理：酒店类直接探测频道接口，只有匹配到有效频道才保留；
    直播代理/代理仍只做根路径可达性检查。"""
    stype = src['type']
    source_name = src.get('name')
    for ip, port, geo, isp in pairs:
        # 酒店类型：跳过根路径检查，直接探测智能桌面/智慧光迅等接口
        if stype == '酒店':
            matched_src, channels = probe_hotel_channels(ip, port, hotel_sources, timeout)
            if not matched_src or not channels:
                logger.warning(f'[scrape][{src["name"]}] {ip}:{port} 未匹配到酒店频道接口，跳过')
                log_daily(today, ip, port, province_kw, 'invalid', None)
                continue

            # 规范化并筛选真正可访问的 m3u8 频道（最多校验前 20 条）。
            # 同酒店限并发+失败串行重试：酒店服务器常限连接，并发打满
            # 会整批被拒误判全不可访问（单请求却能播）。
            norm_items = [(ch_name, _norm_channel_url(ch_url, ip, port))
                          for ch_name, ch_url in channels[:20]]
            if norm_items:
                checks = run_async(check_m3u8_batch_detailed(
                    [final_url for _, final_url in norm_items], timeout=5))
            else:
                checks = []
            valid_channels = []
            fail_reasons = []
            for (ch_name, final_url), (ok, reason) in zip(norm_items, checks):
                if ok:
                    valid_channels.append((ch_name, final_url))
                else:
                    fail_reasons.append(reason or '未知原因')
                    logger.warning(
                        f'[scrape][{matched_src}] {final_url} '
                        f'频道地址不可访问（{reason or "未知原因"}）')

            # 指纹用完整频道表算（明细只存前20条，指纹不受截断影响）：
            # 频道表完全相同的酒店同指纹，面板按指纹归组、切换不跨指纹
            fp, ch_count = channel_fingerprint(
                [(ch_name, _norm_channel_url(ch_url, ip, port))
                 for ch_name, ch_url in channels])
            dev_url = f'http://{ip}:{port}/'

            if not valid_channels:
                # 接口可达但频道全失败：不整家丢弃，保留根记录+频道明细
                # 待下轮验证（列表可见可排查）；按天记连续失效，
                # 连续 3 天仍全失败删除，真死的酒店不长期留。
                existing = get_hotel_root(ip, port)
                fails = 1
                if existing:
                    fails = existing.get('consecutive_fails') or 0
                    if existing.get('last_fail_date') != today:
                        fails += 1
                    fails = max(fails, 1)
                add_or_update_ip(ip, port, province_kw, '', dev_url, 0, today,
                                 geo, isp, type=stype, source_name=matched_src,
                                 fingerprint=fp, channel_count=ch_count)
                for ch_name, final_url in norm_items:
                    if final_url:
                        add_or_update_ip(ip, port, province_kw, '', final_url,
                                         0, today, geo, isp, type=stype,
                                         channel=ch_name, source_ip=ip,
                                         source_port=port,
                                         source_name=matched_src)
                root_id = mark_hotel_unverified(ip, port, fails, today)
                from collections import Counter
                top_reason = (Counter(fail_reasons).most_common(1)[0][0]
                              if fail_reasons else '无可校验频道地址')
                log_daily(today, ip, port, province_kw, 'invalid', None)
                if fails >= 3 and root_id:
                    delete_ip(root_id)
                    logger.warning(
                        f'[scrape][{src["name"]}] {ip}:{port} 接口可达但频道'
                        f'连续 {fails} 天全不可访问（主因：{top_reason}），删除')
                else:
                    logger.warning(
                        f'[scrape][{src["name"]}] {ip}:{port} 接口返回 '
                        f'{len(channels)} 个频道但校验全失败（主因：{top_reason}），'
                        f'保留根记录待下轮验证（连续失效 {fails} 天，满 3 天删除）')
                    found_valid.append(dev_url)
                continue

            logger.info(f'[scrape][{src["name"]}] {ip}:{port} 通过 {matched_src} 匹配到 {len(valid_channels)} 个有效频道')
            add_or_update_ip(ip, port, province_kw, '', dev_url, 0, today, geo, isp,
                             type=stype, source_name=matched_src,
                             fingerprint=fp, channel_count=ch_count)
            log_daily(today, ip, port, province_kw, 'valid', None)
            found_valid.append(dev_url)

            for ch_name, final_url in valid_channels:
                add_or_update_ip(ip, port, province_kw, '', final_url, 0, today, geo, isp,
                                 type=stype, channel=ch_name, source_ip=ip, source_port=port,
                                 source_name=matched_src)
                log_daily(today, ip, port, province_kw, 'valid', None)
                found_valid.append(final_url)
            continue

        # 非酒店类型：根路径可达即保留
        if not check_reachable(ip, port, timeout):
            log_daily(today, ip, port, province_kw, 'invalid', None)
            continue
        dev_url = f'http://{ip}:{port}/'
        add_or_update_ip(ip, port, province_kw, '', dev_url, 0, today, geo, isp,
                         type=stype, source_name=source_name)
        log_daily(today, ip, port, province_kw, 'valid', None)
        found_valid.append(dev_url)


def _resolve_validate_urls(r, sample=3):
    """酒店根记录抽最多 sample 条频道验证（取多数判定，单条挂不误判整家）。

    优先抽有效频道；若设备当前所有频道都已失效，退而抽任意频道
    （含曾失效）去探测，确保整台设备仍被检测。非酒店返回自身一条。
    返回 [(url, channel_id), ...]。
    """
    if r.get('type') == '酒店' and not r.get('channel'):
        channels = get_hotel_channels(r['ip'], r['port'], valid_only=True)
        if not channels:
            channels = get_hotel_channels(r['ip'], r['port'], valid_only=False)
        if channels:
            picked = random.sample(channels, min(sample, len(channels)))
            return [(ch['play_url'], ch['id']) for ch in picked]
        return []
    return [(r['play_url'], r['id'])]


def _resolve_validate_url(r):
    """兼容旧调用：返回抽样第一条 (url, id)，无则 (None, None)。"""
    urls = _resolve_validate_urls(r, sample=1)
    return urls[0] if urls else (None, None)


def _majority_ok(results):
    """抽样多数判定：results=[(ok, speed), ...] -> (ok, speed)。
    1/3 挂判坏、2/3 好判好；1/2 平局有存活证据判好。speed 取好样本最快。"""
    oks = [speed for ok, speed in results if ok]
    if not oks:
        return False, None
    speeds = [s for s in oks if s]
    ok = len(oks) * 2 >= len(results)
    return ok, (min(speeds) if ok and speeds else None)


def _aggregate_measure(results):
    """断流检测抽样聚合：状态取严重程度中位数（valid<slow<broken）。"""
    if not results:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None}
    sev = {'valid': 0, 'slow': 1, 'broken': 2}
    ordered = sorted(results, key=lambda m: sev.get(m.get('status'), 2))
    status = ordered[len(ordered) // 2].get('status', 'broken')
    speeds = [m['speed_ms'] for m in results
              if m.get('status') == 'valid' and m.get('speed_ms')]
    kbps = sorted(m['kbps'] for m in results if m.get('kbps'))
    return {'status': status,
            'speed_ms': min(speeds) if speeds else None,
            'kbps': kbps[len(kbps) // 2] if kbps else None}


def _refresh_hotel_lineups(ips, timeout):
    """验证时顺带刷新酒店频道表与指纹：接口可达才更新，失败无副作用。

    指纹变了 = 频道表换了：同步频道明细（上限50条）、日志记录换组，
    面板分组随新指纹走，已选按已选 ip 的新指纹自动迁移到新组。
    返回成功刷新的酒店数。
    """
    roots = [r for r in ips if r.get('type') == '酒店' and not r.get('channel')]
    if not roots:
        return 0
    try:
        cp = load_config()
        hotel_sources = [s for s in get_sources(cp)
                         if s.get('enabled', True) and s['type'] == '酒店']
    except Exception as e:
        logger.warning(f'[hotel] 读取酒店来源配置失败，跳过频道表刷新: {e}')
        return 0
    if not hotel_sources:
        return 0
    today = _today()
    refreshed = 0
    for r in roots:
        ip, port = r['ip'], r['port']
        try:
            matched_src, channels = probe_hotel_channels(
                ip, port, hotel_sources, min(timeout, 5))
        except Exception as e:
            logger.warning(f'[hotel] {ip}:{port} 频道表刷新探测异常，保留旧表: {e}')
            continue
        if not matched_src or not channels:
            continue  # 接口不可达/无频道：保留旧频道表与指纹，不误判
        norm = [(name, _norm_channel_url(url, ip, port))
                for name, url in channels]
        fp, count = channel_fingerprint(norm)
        if not fp:
            continue
        old = set_hotel_fingerprint(ip, port, fp, count, matched_src)
        refreshed += 1
        if old and old != fp:
            n = replace_hotel_channels(
                ip, port, r.get('region') or '', r.get('geo') or '',
                r.get('isp') or '', matched_src,
                [(name, url) for name, url in norm if url], today)
            logger.warning(
                f'[hotel] {ip}:{port} 频道表已变化，指纹 {old[:8]}→{fp[:8]}，'
                f'分组 {hotel_group_name(old)}→{hotel_group_name(fp)}，'
                f'同步频道明细 {n} 条（共 {count} 个频道）')
        elif not old:
            logger.info(f'[hotel] {ip}:{port} 补算频道表指纹 {fp[:8]}'
                        f'（{count} 个频道，分组 {hotel_group_name(fp)}）')
    return refreshed


def _run_validate():
    init_db()
    cp = load_config()
    timeout = cp.getint('general', 'validate_timeout', fallback=8)
    today = _today()
    ips = get_all_ips()
    if not ips:
        logger.warning('[validate] 无存档 IP，跳过')
        return

    # 顺带刷新酒店频道表/指纹（接口可达才更新），刷新后重读存档
    if _refresh_hotel_lineups(ips, timeout):
        ips = get_all_ips()

    # 酒店根记录抽最多3条频道验证取多数；其它记录验自身
    validate_items = []  # [(r, [(url, ch_id), ...]), ...]
    for r in ips:
        urls = _resolve_validate_urls(r)
        if urls:
            validate_items.append((r, urls))

    flat = [(i, url) for i, (r, urls) in enumerate(validate_items)
            for url, _ in urls]
    # 同主机限并发+酒店频道失败串行重试，避免限连接酒店被整批误判
    results = run_async(validate_batch_detailed(
        [url for _, url in flat], timeout=timeout))
    by_item = {}
    for (i, _url), res in zip(flat, results):
        by_item.setdefault(i, []).append(res)

    to_delete = []
    for i, (r, urls) in enumerate(validate_items):
        detailed = by_item.get(i, [])
        item_results = [(ok, speed) for ok, speed, _reason in detailed]
        if r.get('type') == '酒店' and not r.get('channel'):
            for (url, _ch_id), (ch_ok, _s, reason) in zip(urls, detailed):
                if not ch_ok:
                    logger.warning(
                        f'[validate] 酒店 {r["ip"]}:{r["port"]} 频道 {url} '
                        f'验证失败（{reason or "未知原因"}）')
        # 抽到的频道明细各自更新状态
        for (url, ch_id), (ch_ok, ch_speed) in zip(urls, item_results):
            if ch_id and ch_id != r['id']:
                update_validation(ch_id, 'valid' if ch_ok else 'invalid',
                                  ch_speed if ch_ok else None,
                                  0 if ch_ok else r['consecutive_fails'], today)
        ok, speed = _majority_ok(item_results)
        url = urls[0][0]
        if ok:
            update_validation(r['id'], 'valid', speed, 0, today)
            log_daily(today, r['ip'], r['port'], r['region'], 'valid', speed)
        else:
            # 连续失效按天计数：同一天多轮验证只计一次，
            # 避免 validate_hours 一天多个时段时一天内就删掉。
            if r.get('last_fail_date') == today:
                fails = r['consecutive_fails']
            else:
                fails = r['consecutive_fails'] + 1
            if fails >= 3:
                to_delete.append(r['id'])
                log_daily(today, r['ip'], r['port'], r['region'], 'deleted', None)
                logger.warning(f'[validate] {url} 连续 {fails} 天失效，删除')
            else:
                update_validation(r['id'], 'invalid', None, fails, today)
                log_daily(today, r['ip'], r['port'], r['region'], 'invalid', None)

    for id_ in to_delete:
        delete_ip(id_)
    archive_snapshot()



def _run_stream_check():
    """断流/卡顿检测：对首页当前地址列表中的有效地址持续拉流测速，标注 有效/断流/卡顿。
    酒店设备根记录抽最多3条有效频道实测取中位状态；不逐条检测频道明细，避免膨胀。"""
    init_db()
    cp = load_config()
    timeout = cp.getint('general', 'validate_timeout', fallback=8)
    window = cp.getint('general', 'measure_seconds', fallback=5)
    slow_kbps = cp.getint('general', 'slow_kbps', fallback=800)
    stall_seconds = cp.getfloat('general', 'stall_seconds', fallback=3)
    today = _today()
    ips = get_stream_check_ips()
    if not ips:
        logger.warning('[streamcheck] 无有效地址，跳过')
        return 0, 0, 0

    check_items = []  # [(r, [(url, ch_id), ...]), ...]
    for r in ips:
        urls = _resolve_validate_urls(r)
        if urls:
            check_items.append((r, urls))

    flat = [(i, url) for i, (r, urls) in enumerate(check_items)
            for url, _ in urls]
    results = run_async(
        measure_batch([url for _, url in flat], timeout=timeout, window=window,
                      slow_kbps=slow_kbps, stall_seconds=stall_seconds)
    )
    by_item = {}
    for (i, _url), res in zip(flat, results):
        by_item.setdefault(i, []).append(res)

    valid_n = broken_n = slow_n = 0
    for i, (r, urls) in enumerate(check_items):
        item_results = by_item.get(i, [])
        for (url, ch_id), m in zip(urls, item_results):
            if ch_id and ch_id != r['id']:
                update_live_status(ch_id, m['status'], m['speed_ms'],
                                   m['kbps'], today)
        agg = _aggregate_measure(item_results)
        if agg['status'] != 'valid' and r.get('type') == '酒店':
            reasons = [m.get('reason') for m in item_results if m.get('reason')]
            if reasons:
                logger.warning(
                    f'[streamcheck] 酒店 {r["ip"]}:{r["port"]} 判定 '
                    f'{agg["status"]}（{"；".join(reasons)}）')
        # 酒店根记录也更新聚合状态，否则设备列表一直显示「未检测」
        update_live_status(r['id'], agg['status'], agg['speed_ms'],
                           agg['kbps'], today)
        if agg['status'] == 'valid':
            valid_n += 1
        elif agg['status'] == 'slow':
            slow_n += 1
        else:
            broken_n += 1
    logger.info(f'[streamcheck] 完成：{valid_n} 条正常，{broken_n} 条断流，{slow_n} 条卡顿')
    return valid_n, broken_n, slow_n



def _run_cleanup():
    """清理：批量删除当前有效地址中的卡顿与断流，并连带移除对应
    节点、禁用对应扫描任务（与面板超时移除一致口径，保留任务可
    重新启用；已选被移除自动切同组可用/无可用清除）。"""
    init_db()
    bad = get_live_bad_ips()
    n = delete_live_bad()
    if bad:
        try:
            import ipscan_panel
            reasons = {f"{r['ip']}:{r['port']}": r.get('live_status') or 'slow'
                       for r in bad}
            removal = ipscan_panel.remove_nodes(
                set(reasons), {}, reasons=reasons)
            logger.warning(
                f'[cleanup] 卡顿/断流连带移除节点 {len(removal["removed"])} 个、'
                f'禁用对应扫描任务（自动切换 {len(removal["switched"])} 个、'
                f'清除已选 {len(removal["cleared"])} 个）')
        except Exception as e:
            logger.exception(f'[cleanup] 连带禁用扫描任务失败: {e}')
    archive_snapshot()
    logger.warning(f'[cleanup] 删除 {n} 条卡顿/断流地址')
    return n



# 带互斥锁的公开入口（手动按钮/定时任务单步触发，行为不变）
run_scrape = _guarded(_run_scrape)
run_validate = _guarded(_run_validate)
run_stream_check = _guarded(_run_stream_check)
run_cleanup = _guarded(_run_cleanup)


def _auto_pipeline_enabled():
    cp = load_config()
    return cp.get('general', 'auto_pipeline', fallback='true').strip().lower() in (
        '1', 'true', 'yes', 'on', '是',
    )


def _pipeline_group(row):
    """流水线导入分组：组播按省份+运营商，酒店按频道表指纹组
    （无指纹的酒店按归属地+运营商/来源名，不与其它酒店乱合并）。"""
    import ipscan_panel
    if row.get('type') == '酒店' and row.get('fingerprint'):
        return hotel_group_name(row['fingerprint'])
    name = ''.join(x for x in [row.get('geo') or row.get('region') or '',
                                row.get('isp') or ''] if x)
    name = ''.join(name.split())
    if not name:
        name = ''.join(str(row.get('source_name') or row.get('region')
                           or '未分组').split())
    return ipscan_panel.group_key(name)


def _import_top_per_group(per_group=5):
    """清理后每分组取最快稳定不卡顿的 per_group 个导入扫描任务。

    口径：live_status='valid'（断流检测判正常，未检测/卡顿/断流
    都不导入）；组播按省份+运营商分组、酒店按指纹组，每组按
    健康分降序、延迟升序取最优；已在扫描任务中的不占名额，
    继续往后取凑满 per_group 个新导入（组内有效不足则有多少导
    多少），新增地区自动拥有 per_group 个，不再被老地区快节点
    挤掉全局名额。酒店只算根记录、用其有效频道地址导入。
    返回 (新增, 跳过已存在, 失败)，日志写明每组导入数。
    """
    import ipscan_panel
    rows = [r for r in get_stream_check_ips()
            if r.get('live_status') == 'valid']
    def _rank_key(r):
        v = r.get('speed_ms')
        return (-health_score(r), 1 if not v else 0, v or 0)
    groups = {}
    for row in rows:
        groups.setdefault(_pipeline_group(row), []).append(row)
    imported = skipped = failed = 0
    for group in sorted(groups):
        members = sorted(groups[group], key=_rank_key)
        g_imported = g_skipped = g_failed = 0
        for row in members:
            if g_imported >= per_group:
                break
            play_url = row['play_url']
            if row.get('type') == '酒店' and not row.get('channel'):
                channels = get_hotel_channels(row['ip'], row['port'],
                                              valid_only=True)
                if not channels:
                    g_failed += 1
                    logger.warning(
                        f'[pipeline] 酒店 {row["ip"]}:{row["port"]} '
                        f'无有效频道，跳过导入')
                    continue
                play_url = channels[0]['play_url']
            name = ''.join(x for x in [row.get('geo') or row.get('region') or '',
                                        row.get('isp') or ''] if x)
            name = ''.join(name.split()) or group
            try:
                ok, msg = ipscan_panel.import_task_from_play_url(play_url, name)
            except Exception as e:
                g_failed += 1
                logger.exception(f'[pipeline] 导入 {play_url} 失败: {e}')
                continue
            if ok:
                g_imported += 1
            elif '已在扫描任务中' in msg:
                g_skipped += 1  # 已存在不占名额，继续往后取
            else:
                g_failed += 1
            logger.info(f'[pipeline] 分组「{group}」导入地址 {play_url}：{msg}')
        imported += g_imported
        skipped += g_skipped
        failed += g_failed
        logger.info(
            f'[pipeline] 分组「{group}」有效 {len(members)} 条，'
            f'新导入扫描任务 {g_imported} 个、跳过已存在 {g_skipped} 个'
            + (f'、失败 {g_failed} 个' if g_failed else ''))
    logger.info(f'[pipeline] 每分组导入完成：共 {len(groups)} 个分组，'
                f'新增 {imported} 个、跳过已存在 {skipped} 个、失败 {failed} 个')
    return imported, skipped, failed


# 旧名兼容（口径已改为每分组 per_group 个）
_import_top_fastest = _import_top_per_group

def _run_scrape_pipeline(progress=None):
    """采集后自动流水线：采集→验证→断流检测→清理卡顿/断流（含扫描任务）→每分组导入最快稳定5个。

    持全局任务锁一次，内部调用无锁版本避免自抢锁。开关
    general.auto_pipeline 关闭时只采集（旧行为）。某步失败记录后
    继续后续能做的步骤；采集无新增时跳过后续。返回结果 dict。
    """
    def _progress(msg):
        logger.info(f'[pipeline] {msg}')
        if progress:
            try:
                progress(msg)
            except Exception:
                pass

    result = {'scraped': 0, 'cleaned': 0, 'imported': 0, 'skipped': 0,
              'failed': 0, 'pipeline': _auto_pipeline_enabled(), 'errors': []}
    _progress('采集中…')
    scrape_done = False
    try:
        found = _run_scrape() or []
        result['scraped'] = len(found)
        scrape_done = True
    except Exception as e:
        result['errors'].append(f'采集失败: {e}')
        logger.exception(f'[pipeline] 采集失败，继续后续步骤: {e}')

    if not result['pipeline']:
        _progress(f'采集完成，本次新增/更新有效地址 {result["scraped"]} 条（自动流水线已关闭）')
        return result
    if scrape_done and result['scraped'] == 0:
        _progress('采集完成，无新增有效地址，跳过验证/检测/清理/导入')
        return result

    steps = [
        ('全量验证中…', _run_validate, None),
        ('断流检测中…', _run_stream_check, None),
        ('清理卡顿/断流中…', _run_cleanup, 'cleaned'),
    ]
    for label, fn, key in steps:
        _progress(label)
        try:
            out = fn()
            if key:
                result[key] = out or 0
        except Exception as e:
            result['errors'].append(f'{label}失败: {e}')
            logger.exception(f'[pipeline] {label}失败，继续后续步骤: {e}')

    _progress('每分组导入最快稳定不卡顿的 5 个到扫描任务中…')
    try:
        imported, skipped, failed = _import_top_per_group(5)
        result.update(imported=imported, skipped=skipped, failed=failed)
    except Exception as e:
        result['errors'].append(f'导入失败: {e}')
        logger.exception(f'[pipeline] 每分组导入失败: {e}')

    msg = (f'流水线完成：采集 {result["scraped"]} 条，清理卡顿/断流 {result["cleaned"]} 条，'
           f'导入扫描任务新增 {result["imported"]} 个、跳过已存在 {result["skipped"]} 个')
    if result['failed']:
        msg += f'、失败 {result["failed"]} 个'
    if result['errors']:
        msg += '；' + '；'.join(result['errors'])
    result['msg'] = msg
    _progress(msg)
    return result


run_scrape_pipeline = _guarded(_run_scrape_pipeline)


def archive_snapshot():
    """把当日有效地址快照写入 archive/YYYY-MM-DD.json（历史存档）。"""
    os.makedirs(ARCHIVE_DIR, exist_ok=True)
    today = _today()
    # 用与导出一致的「可播放有效地址」集合：排除卡顿/断流，以及酒店设备根记录（非播放流）
    rows = get_ips_export_valid()
    payload = {
        'date': today,
        'count': len(rows),
        'items': [
            {
                'ip': r['ip'],
                'port': r['port'],
                'region': r['region'],
                'multicast': r['multicast'],
                'play_url': r['play_url'],
                'speed_ms': r['speed_ms'],
                'type': r.get('type') or '组播',
                'channel': r.get('channel'),
                'source_ip': r.get('source_ip'),
                'source_port': r.get('source_port'),
                'first_seen': r['first_seen'],
                'last_seen': r['last_seen'],
            }
            for r in rows
        ],
    }
    path = os.path.join(ARCHIVE_DIR, f'{today}.json')
    import json
    atomic_write_text(path, json.dumps(payload, ensure_ascii=False, indent=2),
                      mode=0o644)
    logger.info(f'[archive] 已写入 {path}（{len(rows)} 条）')
    return path
