"""使用 aiohttp 对已采集的 udpxy 地址进行拉流验证并测速。

播放地址格式： http://{udpxy_ip}:{udpxy_port}/udp/{组播ID:端口}
例： http://1.2.3.4:8080/udp/239.77.0.129:5146

提供两种检测：
  - validate_batch：快速首包检测（采样几 KB 即停），用于采集与每日验证。
  - measure_batch ：持续拉流测速，用于「断流/卡顿检测」，能识别
                    「连得上但持续码率跟不上」的卡顿源。
"""
import asyncio
import time
import aiohttp

from netguard import safe_aiohttp_get


async def validate_one(session, play_url, timeout):
    start = time.monotonic()
    try:
        async with safe_aiohttp_get(session, play_url, timeout) as resp:
            if resp is None or resp.status != 200:
                return False, None
            got = 0
            async for chunk in resp.content.iter_chunked(4096):
                got += len(chunk)
                if got >= 4096:   # 收到足够数据即判定为有效流
                    break
            if got < 4096:
                # 空响应/短流立刻结束：200 也不算有效
                return False, None
            elapsed = (time.monotonic() - start) * 1000
            return True, round(elapsed, 1)
    except Exception:
        return False, None


async def validate_batch(play_urls, timeout=8, concurrency=30):
    """并发验证一批播放地址，返回与输入等长的 [(ok, speed_ms), ...]。"""
    connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [validate_one(session, url, timeout) for url in play_urls]
        return await asyncio.gather(*tasks)


def run_validation(play_urls, timeout=8):
    """同步入口：在独立事件循环中运行批量验证。"""
    if not play_urls:
        return []
    return asyncio.run(validate_batch(play_urls, timeout=timeout))


def _is_playlist_url(play_url, ctype):
    """判断地址是否为 m3u8 播放列表（酒店频道常见）：
    Content-Type 含 mpegurl/m3u8，或 URL 以 .m3u8 结尾。"""
    if 'mpegurl' in ctype or 'm3u8' in ctype:
        return True
    # 带查询串的 .m3u8?key=... 也算
    path = play_url.lower().split('?', 1)[0]
    return path.endswith('.m3u8')


def _ts_sync_ratio(sample):
    """样本中 TS 同步字节 0x47 按 188 字节包对齐的最佳比例。

    在 0..187 每个偏移上统计 sample[offset::188] 中 0x47 的占比，取最大值。
    真 TS 流该比例接近 1；样本太短（不足 4 个包）返回 None 不判定。
    """
    if not sample or len(sample) < 188 * 4:
        return None
    best = 0.0
    for offset in range(188):
        positions = range(offset, len(sample), 188)
        total = (len(sample) - 1 - offset) // 188 + 1
        if total < 4:
            continue
        hits = sum(1 for i in positions if sample[i] == 0x47)
        ratio = hits / total
        if ratio > best:
            best = ratio
            if best >= 0.99:
                break
    return best


def _looks_like_text(sample):
    """样本是否像文本/HTML/JSON 错误页（可打印字符占比高）。"""
    if not sample:
        return False
    head = sample[:4096]
    stripped = head.lstrip()[:64].lower()
    if stripped.startswith((b'<!doctype', b'<html', b'<?xml', b'{', b'[')):
        return True
    printable = sum(1 for b in head if b in (9, 10, 13) or 32 <= b < 127)
    return printable / len(head) > 0.92


def _content_is_fake(sample, ctype, kbps, slow_kbps):
    """保守判定假流（错误页/垃圾数据），返回 True 才判 broken。

    - FLV 头、TS 对齐比例 >=0.8：真流，放行；
    - 像文本/HTML（或 Content-Type 为 text/html、json、xml 且内容像文本）
      且 TS 对齐差：错误页，判坏；
    - 完全无 TS 对齐（比例 <0.1）且码率低于卡顿阈值（异常）：垃圾数据，判坏；
    - 其余未知二进制（fMP4/其它封装）即使无 TS 对齐、只要码率正常就放行，
      避免误杀非 TS 格式的源。
    """
    if not sample:
        return True
    if sample[:3] == b'FLV':
        return False
    ratio = _ts_sync_ratio(sample)
    if ratio is not None and ratio >= 0.8:
        return False
    texty = _looks_like_text(sample)
    ctype_texty = any(t in ctype for t in ('text/html', 'application/json',
                                           'text/plain', 'xml'))
    if texty and (ratio is None or ratio < 0.5):
        return True
    if ctype_texty and texty:
        return True
    if ratio is not None and ratio < 0.1 and kbps is not None and kbps < slow_kbps:
        return True
    return False


async def _measure_stream(session, url, timeout, window, slow_kbps,
                          stall_seconds=3, cap_bytes=8 * 1024 * 1024,
                          finite=False):
    """拉一条连续流（或有限分片）测首包/吞吐/停顿，返回结果字典。

    - 首包等待单独计时，不计入停顿；首包超过 timeout 判 broken。
    - 相邻数据块间隔 > stall_seconds：之后恢复数据判 slow，
      到窗口结束/流结束仍无数据判 broken。
    - finite=True（m3u8 分片）：流正常结束即下载完成，码率按实际时长算；
      连续流提前结束按目标窗口算码率（短流不冒充高速）。
    """
    req_timeout = max(timeout, (window or 0) + timeout + 5)
    start = time.monotonic()
    first_byte_ms = None
    last_chunk_at = None
    max_gap = 0.0
    got = 0
    sample = bytearray()
    ended = False          # 服务端正常关闭流
    hit_cap = False
    try:
        async with safe_aiohttp_get(session, url, req_timeout) as resp:
            if resp is None or resp.status != 200:
                return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                        'max_gap': None}
            ctype = (resp.headers.get('Content-Type') or '').lower()
            iterator = resp.content.iter_any().__aiter__()
            while True:
                now = time.monotonic()
                if first_byte_ms is None:
                    wait = timeout - (now - start)
                else:
                    wait = (start + window) - now if window else timeout
                if wait <= 0:
                    break
                try:
                    chunk = await asyncio.wait_for(iterator.__anext__(), wait)
                except StopAsyncIteration:
                    ended = True
                    break
                except asyncio.TimeoutError:
                    break
                if not chunk:
                    continue
                now = time.monotonic()
                if first_byte_ms is None:
                    first_byte_ms = (now - start) * 1000
                else:
                    max_gap = max(max_gap, now - last_chunk_at)
                last_chunk_at = now
                got += len(chunk)
                if len(sample) < 65536:
                    sample += chunk[:65536 - len(sample)]
                if got >= cap_bytes:
                    hit_cap = True
                    break
                if window and now - start >= window:
                    break
    except Exception:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                'max_gap': round(max_gap, 2) if last_chunk_at else None}
    elapsed = time.monotonic() - start
    if got == 0 or first_byte_ms is None:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                'max_gap': None}
    # 尾部停顿：最后一块之后到检测结束仍无数据
    tail_gap = elapsed - (last_chunk_at - start)
    stalled_then_dead = False
    if not hit_cap and tail_gap > stall_seconds:
        # 窗口内长时间无数据且未恢复（流已结束或窗口耗尽）→ 断流
        # 但有限分片正常下载完成（ended 且已拿到完整分片）不算停顿
        if not (finite and ended):
            max_gap = max(max_gap, tail_gap)
            stalled_then_dead = True
    if hit_cap or (finite and ended):
        denom = elapsed
    else:
        denom = max(elapsed, window or elapsed)
    kbps = got * 8 / denom / 1000.0 if denom > 0 else 0.0
    result = {
        'status': 'valid',
        'speed_ms': round(first_byte_ms, 1),
        'kbps': round(kbps, 1),
        'max_gap': round(max_gap, 2),
    }
    if _content_is_fake(bytes(sample), ctype, kbps, slow_kbps):
        result['status'] = 'broken'
    elif stalled_then_dead:
        result['status'] = 'broken'
    elif max_gap > stall_seconds:
        result['status'] = 'slow'
    elif kbps < slow_kbps:
        result['status'] = 'slow'
    return result


def _first_segment_url(playlist_text, base_url):
    """从 m3u8 文本取第一个分片/子列表 URI，相对路径按 base_url 拼接。"""
    from urllib.parse import urljoin
    for line in playlist_text.splitlines():
        line = line.strip()
        if line and not line.startswith('#'):
            return urljoin(base_url, line)
    return None


async def _measure_playlist(session, play_url, timeout, window, slow_kbps,
                            stall_seconds, depth=0):
    """m3u8：解析播放列表 → 拉第一个分片实测（子列表最多再跟一层）。"""
    start = time.monotonic()
    try:
        async with safe_aiohttp_get(session, play_url, timeout) as resp:
            if resp is None or resp.status != 200:
                return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                        'max_gap': None}
            data = await resp.content.read(256 * 1024)
            final_url = str(resp.url)
    except Exception:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                'max_gap': None}
    if b'#EXTM3U' not in data:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                'max_gap': None}
    seg_url = _first_segment_url(data.decode('utf-8', 'ignore'), final_url)
    if not seg_url:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                'max_gap': None}
    if depth < 1 and _is_playlist_url(seg_url, ''):
        return await _measure_playlist(session, seg_url, timeout, window,
                                       slow_kbps, stall_seconds, depth + 1)
    # 分片走同一套 netguard 安全校验（safe_aiohttp_get 内逐跳校验）
    result = await _measure_stream(
        session, seg_url, timeout, window, slow_kbps,
        stall_seconds=stall_seconds, finite=True)
    return result


async def measure_one(session, play_url, timeout, window, slow_kbps,
                      stall_seconds=3, cap_bytes=8 * 1024 * 1024):
    """持续拉流 window 秒判定 有效/断流/卡顿（单次尝试，不含复测）。

    判定综合：首包超时、平均码率 < slow_kbps、相邻数据块停顿
    > stall_seconds、TS/内容假流校验；m3u8 则拉第一个分片实测。
    返回 {'status','speed_ms','kbps','max_gap'}。
    """
    # 按 URL 后缀分流：.m3u8 走播放列表+分片实测，其余按连续流测。
    # 无后缀却返回播放列表的极少见，会被内容校验判为假流（保守取舍）。
    if _is_playlist_url(play_url, ''):
        return await _measure_playlist(session, play_url, timeout, window,
                                       slow_kbps, stall_seconds)
    result = await _measure_stream(session, play_url, timeout, window,
                                   slow_kbps, stall_seconds=stall_seconds,
                                   cap_bytes=cap_bytes)
    return result


_RANK = {'broken': 0, 'slow': 1, 'valid': 2}


async def measure_batch(play_urls, timeout=8, window=5, slow_kbps=800,
                        concurrency=20, stall_seconds=3,
                        retry_bad=True, retry_delay=2.0):
    """并发持续拉流测速，返回与输入等长的结果列表。

    并发默认 20（原 50 易互相抢带宽把好源测成卡顿）。
    判 broken/slow 的间隔 retry_delay 秒复测一次，取较好结果：
    复测转好按好算，两次都坏才定性坏，减少网络抖动误删。
    """
    connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:
        results = await asyncio.gather(*[
            measure_one(session, url, timeout, window, slow_kbps,
                        stall_seconds=stall_seconds)
            for url in play_urls
        ])
        results = list(results)
        if retry_bad:
            bad_idx = [i for i, r in enumerate(results)
                       if r['status'] != 'valid']
            if bad_idx:
                if retry_delay:
                    await asyncio.sleep(retry_delay)
                retries = await asyncio.gather(*[
                    measure_one(session, play_urls[i], timeout, window,
                                slow_kbps, stall_seconds=stall_seconds)
                    for i in bad_idx
                ])
                for i, retry in zip(bad_idx, retries):
                    if _RANK[retry['status']] >= _RANK[results[i]['status']]:
                        results[i] = retry
        return results


def run_measure(play_urls, timeout=8, window=5, slow_kbps=800,
                concurrency=20, stall_seconds=3):
    """同步入口：在独立事件循环中运行批量测速。"""
    if not play_urls:
        return []
    return asyncio.run(
        measure_batch(play_urls, timeout=timeout, window=window,
                      slow_kbps=slow_kbps, concurrency=concurrency,
                      stall_seconds=stall_seconds)
    )


async def check_m3u8_one(session, url, timeout):
    """异步校验单个 m3u8 频道播放地址：HTTP 200 且响应体含 #EXTM3U 才有效。

    不再仅凭 Content-Type 或 URL 后缀放行（错误页也可能带 .m3u8 后缀返回 200）。
    """
    try:
        async with safe_aiohttp_get(session, url, timeout) as resp:
            if resp is None or resp.status != 200:
                return False
            data = await resp.content.read(64 * 1024)
            return b'#EXTM3U' in data
    except Exception:
        return False


async def check_m3u8_batch(urls, timeout=5, concurrency=30):
    """并发校验一批 m3u8 频道地址（与 validate_batch 同一套 asyncio 机制）。

    返回与输入等长的 [bool, ...]，顺序与输入一致。
    """
    connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks_l = [check_m3u8_one(session, url, timeout) for url in urls]
        return await asyncio.gather(*tasks_l)


def run_check_m3u8(urls, timeout=5, concurrency=30):
    """同步入口：在独立事件循环中并发校验 m3u8 频道地址。"""
    if not urls:
        return []
    return asyncio.run(check_m3u8_batch(urls, timeout=timeout, concurrency=concurrency))
