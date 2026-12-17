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
from collections import Counter, defaultdict
from contextlib import asynccontextmanager
from urllib.parse import urlparse

import aiohttp

from netguard import safe_aiohttp_get

# 同一主机（酒店服务器）并发上限：酒店设备常限并发/限连接，一次打 20 条
# 会被整批拒绝、误判全不可访问（单请求却能播）。整体并发不变，只限同主机。
PER_HOST_CONCURRENCY = 3


def _host_key(url):
    try:
        p = urlparse(url or '')
        if p.hostname:
            return f'{p.hostname}:{p.port or (443 if p.scheme == "https" else 80)}'
    except ValueError:
        pass
    return str(url)


class _HostLimiter:
    """按 host:port 分组限流的信号量集合（同一批检测内共用）。"""

    def __init__(self, per_host=PER_HOST_CONCURRENCY):
        self.per_host = max(1, per_host)
        self._sems = {}

    @asynccontextmanager
    async def slot(self, url):
        key = _host_key(url)
        sem = self._sems.get(key)
        if sem is None:
            sem = self._sems[key] = asyncio.Semaphore(self.per_host)
        async with sem:
            yield


def _exc_reason(e):
    if isinstance(e, (asyncio.TimeoutError, TimeoutError)):
        return '请求超时'
    text = str(e).strip()
    return f'{type(e).__name__}: {text}'[:160] if text else type(e).__name__


async def _retry_failed_by_host(session, urls, indices, run_one, delay=0.3):
    """失败项按主机分组串行重试一次（不同主机仍并行）。

    run_one(session, url) -> 结果；返回 {index: 结果}。
    同酒店串行重试避开限并发，间隔 delay 秒让服务器缓口气。
    """
    by_host = defaultdict(list)
    for i in indices:
        by_host[_host_key(urls[i])].append(i)

    async def _host_serial(idxs):
        out = {}
        for pos, i in enumerate(idxs):
            if pos and delay:
                await asyncio.sleep(delay)
            out[i] = await run_one(session, urls[i])
        return out

    merged = {}
    for out in await asyncio.gather(
            *[_host_serial(idxs) for idxs in by_host.values()]):
        merged.update(out)
    return merged


async def validate_one_detailed(session, play_url, timeout):
    """快速首包检测，返回 (ok, speed_ms, reason)；reason 供日志定位。

    m3u8 播放列表常不足 4KB：含 #EXTM3U 即有效，不按连续流的
    4096 字节门槛误判（酒店频道正是这种）。
    """
    start = time.monotonic()
    try:
        async with safe_aiohttp_get(session, play_url, timeout) as resp:
            if resp is None:
                return False, None, '安全校验未通过或重定向过多'
            if resp.status != 200:
                return False, None, f'HTTP {resp.status}'
            ctype = (resp.headers.get('Content-Type') or '').lower()
            playlist = _is_playlist_url(play_url, ctype)
            got = 0
            sample = bytearray()
            async for chunk in resp.content.iter_chunked(4096):
                got += len(chunk)
                if len(sample) < 65536:
                    sample += chunk[:65536 - len(sample)]
                if playlist:
                    if b'#EXTM3U' in sample:
                        break
                    if got >= 65536:
                        break
                elif got >= 4096:   # 收到足够数据即判定为有效流
                    break
            elapsed = round((time.monotonic() - start) * 1000, 1)
            if b'#EXTM3U' in sample:
                return True, elapsed, ''
            if playlist:
                return False, None, f'响应无 #EXTM3U（{got} 字节）'
            if got < 4096:
                # 空响应/短流立刻结束：200 也不算有效
                return False, None, f'数据不足（{got} 字节）'
            return True, elapsed, ''
    except Exception as e:
        return False, None, _exc_reason(e)


async def validate_one(session, play_url, timeout):
    ok, speed, _reason = await validate_one_detailed(session, play_url, timeout)
    return ok, speed


async def validate_batch_detailed(play_urls, timeout=8, concurrency=30,
                                  per_host=PER_HOST_CONCURRENCY,
                                  retry_delay=0.3):
    """并发验证一批播放地址，返回 [(ok, speed_ms, reason), ...]。

    同主机限并发 per_host；失败的 m3u8/同主机多条（酒店频道特征）
    按主机串行重试一次，重试成功算有效。
    """
    limiter = _HostLimiter(per_host)

    async def _one(session, url):
        async with limiter.slot(url):
            return await validate_one_detailed(session, url, timeout)

    connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:
        results = list(await asyncio.gather(
            *[_one(session, url) for url in play_urls]))
        host_counts = Counter(_host_key(u) for u in play_urls)
        retry_idx = [i for i, (ok, _s, _r) in enumerate(results)
                     if not ok and (_is_playlist_url(play_urls[i], '')
                                    or host_counts[_host_key(play_urls[i])] > 1)]
        if retry_idx:
            if retry_delay:
                await asyncio.sleep(retry_delay)
            retries = await _retry_failed_by_host(
                session, play_urls, retry_idx,
                lambda s, u: validate_one_detailed(s, u, timeout),
                delay=retry_delay)
            for i, retry in retries.items():
                if retry[0]:
                    results[i] = retry
                elif retry[2] and retry[2] != results[i][2]:
                    results[i] = (False, None,
                                  f'{results[i][2]}；串行重试仍失败：{retry[2]}')
        return results


async def validate_batch(play_urls, timeout=8, concurrency=30):
    """并发验证一批播放地址，返回与输入等长的 [(ok, speed_ms), ...]。"""
    detailed = await validate_batch_detailed(
        play_urls, timeout=timeout, concurrency=concurrency)
    return [(ok, speed) for ok, speed, _r in detailed]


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
            if resp is None:
                return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                        'max_gap': None, 'reason': '安全校验未通过或重定向过多'}
            if resp.status != 200:
                return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                        'max_gap': None, 'reason': f'HTTP {resp.status}'}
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
    except Exception as e:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                'max_gap': round(max_gap, 2) if last_chunk_at else None,
                'reason': _exc_reason(e)}
    elapsed = time.monotonic() - start
    if got == 0 or first_byte_ms is None:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                'max_gap': None, 'reason': '无数据（首包超时或空响应）'}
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
    result['reason'] = ''
    if _content_is_fake(bytes(sample), ctype, kbps, slow_kbps):
        result['status'] = 'broken'
        result['reason'] = '内容校验为假流（错误页/非流数据）'
    elif stalled_then_dead:
        result['status'] = 'broken'
        result['reason'] = f'停顿 {max_gap:.1f} 秒后无数据'
    elif max_gap > stall_seconds:
        result['status'] = 'slow'
        result['reason'] = f'停顿 {max_gap:.1f} 秒'
    elif kbps < slow_kbps:
        result['status'] = 'slow'
        result['reason'] = f'码率 {kbps:.0f}kbps 低于阈值 {slow_kbps}kbps'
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
            if resp is None:
                return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                        'max_gap': None, 'reason': '安全校验未通过或重定向过多'}
            if resp.status != 200:
                return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                        'max_gap': None, 'reason': f'HTTP {resp.status}'}
            data = await resp.content.read(256 * 1024)
            final_url = str(resp.url)
    except Exception as e:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                'max_gap': None, 'reason': _exc_reason(e)}
    if b'#EXTM3U' not in data:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                'max_gap': None,
                'reason': f'响应无 #EXTM3U（{len(data)} 字节）'}
    seg_url = _first_segment_url(data.decode('utf-8', 'ignore'), final_url)
    if not seg_url:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None,
                'max_gap': None, 'reason': '播放列表无分片'}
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
                        retry_bad=True, retry_delay=2.0,
                        per_host=PER_HOST_CONCURRENCY):
    """并发持续拉流测速，返回与输入等长的结果列表（含 reason）。

    并发默认 20（原 50 易互相抢带宽把好源测成卡顿），同主机另限
    per_host（酒店限并发时同酒店多频道不互相挤死）。
    判 broken/slow 的间隔 retry_delay 秒复测一次，复测按主机串行，
    取较好结果：复测转好按好算，两次都坏才定性坏。
    """
    limiter = _HostLimiter(per_host)

    async def _one(session, url):
        async with limiter.slot(url):
            return await measure_one(session, url, timeout, window,
                                     slow_kbps, stall_seconds=stall_seconds)

    connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:
        results = list(await asyncio.gather(
            *[_one(session, url) for url in play_urls]))
        if retry_bad:
            bad_idx = [i for i, r in enumerate(results)
                       if r['status'] != 'valid']
            if bad_idx:
                if retry_delay:
                    await asyncio.sleep(retry_delay)
                retries = await _retry_failed_by_host(
                    session, play_urls, bad_idx,
                    lambda s, u: measure_one(
                        s, u, timeout, window, slow_kbps,
                        stall_seconds=stall_seconds),
                    delay=0.3)
                for i, retry in retries.items():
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


async def check_m3u8_one_detailed(session, url, timeout):
    """校验单个 m3u8 频道：HTTP 200 且含 #EXTM3U 才有效，返回 (ok, reason)。

    不再仅凭 Content-Type 或 URL 后缀放行（错误页也可能带 .m3u8 后缀返回 200）。
    """
    if not url:
        return False, '地址为空或非 http(s)'
    try:
        async with safe_aiohttp_get(session, url, timeout) as resp:
            if resp is None:
                return False, '安全校验未通过或重定向过多'
            if resp.status != 200:
                return False, f'HTTP {resp.status}'
            data = await resp.content.read(64 * 1024)
            if b'#EXTM3U' in data:
                return True, ''
            return False, f'响应无 #EXTM3U（{len(data)} 字节）'
    except Exception as e:
        return False, _exc_reason(e)


async def check_m3u8_one(session, url, timeout):
    ok, _reason = await check_m3u8_one_detailed(session, url, timeout)
    return ok


async def check_m3u8_batch_detailed(urls, timeout=5, concurrency=30,
                                    per_host=PER_HOST_CONCURRENCY,
                                    retry_delay=0.3):
    """校验一批 m3u8 频道地址，返回 [(ok, reason), ...]，顺序与输入一致。

    同一酒店同主机限并发 per_host（原并发 30 打同一酒店会被限连接
    整批拒绝、误判全不可访问）；失败的按主机串行重试一次，
    重试成功算有效，仍失败 reason 含两次原因供日志定位。
    """
    limiter = _HostLimiter(per_host)

    async def _one(session, url):
        async with limiter.slot(url):
            return await check_m3u8_one_detailed(session, url, timeout)

    connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:
        results = list(await asyncio.gather(
            *[_one(session, url) for url in urls]))
        failed = [i for i, (ok, _r) in enumerate(results) if not ok and urls[i]]
        if failed:
            if retry_delay:
                await asyncio.sleep(retry_delay)
            retries = await _retry_failed_by_host(
                session, urls, failed,
                lambda s, u: check_m3u8_one_detailed(s, u, timeout),
                delay=retry_delay)
            for i, retry in retries.items():
                if retry[0]:
                    results[i] = retry
                elif retry[1] and retry[1] != results[i][1]:
                    results[i] = (False,
                                  f'{results[i][1]}；串行重试仍失败：{retry[1]}')
        return results


async def check_m3u8_batch(urls, timeout=5, concurrency=30):
    """并发校验一批 m3u8 频道地址，返回与输入等长的 [bool, ...]。"""
    detailed = await check_m3u8_batch_detailed(
        urls, timeout=timeout, concurrency=concurrency)
    return [ok for ok, _r in detailed]


def run_check_m3u8(urls, timeout=5, concurrency=30):
    """同步入口：在独立事件循环中并发校验 m3u8 频道地址。"""
    if not urls:
        return []
    return asyncio.run(check_m3u8_batch(urls, timeout=timeout, concurrency=concurrency))
