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
    if play_url.lower().endswith('.m3u8'):
        return True
    return False


async def measure_one(session, play_url, timeout, window, slow_kbps, cap_bytes=8 * 1024 * 1024):
    """持续拉流 window 秒，测首包延迟与持续吞吐，判定 有效/断流/卡顿。
    对 m3u8 播放列表类地址（酒店频道常见）只做有效性确认，不按文件大小算吞吐——
    播放列表本身只有几百字节，按吞吐会把它误判成「卡顿」。
    返回 {'status': 'valid'|'broken'|'slow', 'speed_ms': float|None, 'kbps': float|None}

    注意：测速窗口（window 秒）必须长于 HTTP 总超时，否则超时会在窗口到达前中断拉流，
    导致配置的 measure_seconds 不生效。这里强制 req_timeout = max(timeout, window + 5)。
    """
    # 测速总超时必须覆盖整个 window 窗口，避免 aiohttp 在窗口到达前就切断连接
    req_timeout = max(timeout, (window or 0) + 5)
    start = time.monotonic()
    first_byte_ms = None
    try:
        async with safe_aiohttp_get(session, play_url, req_timeout) as resp:
            if resp is None or resp.status != 200:
                return {'status': 'broken', 'speed_ms': None, 'kbps': None}
            ctype = (resp.headers.get('Content-Type') or '').lower()
            if _is_playlist_url(play_url, ctype):
                # 播放列表：只确认是有效 m3u8，不评估持续码率
                data = await resp.content.read(64 * 1024)
                if b'#EXTM3U' in data:
                    if first_byte_ms is None:
                        first_byte_ms = (time.monotonic() - start) * 1000
                    return {'status': 'valid', 'speed_ms': round(first_byte_ms, 1), 'kbps': None}
                return {'status': 'broken', 'speed_ms': None, 'kbps': None}
            # 连续流（如组播 udpxy）：测首包延迟 + 持续吞吐
            got = 0
            async for chunk in resp.content.iter_chunked(65536):
                if first_byte_ms is None:
                    first_byte_ms = (time.monotonic() - start) * 1000
                got += len(chunk)
                elapsed = time.monotonic() - start
                if elapsed >= window or got >= cap_bytes:
                    break
            elapsed = time.monotonic() - start
            if got == 0:
                return {'status': 'broken', 'speed_ms': None, 'kbps': None}
            # 流提前结束（未达测量窗口且未触顶）时按目标窗口算码率，
            # 避免短流分母变小把慢源误判为有效；触顶说明吞吐已足够，按实际时长算。
            denom = elapsed if got >= cap_bytes else max(elapsed, window or elapsed)
            kbps = got * 8 / denom / 1000.0
            status = 'slow' if kbps < slow_kbps else 'valid'
            return {
                'status': status,
                'speed_ms': round(first_byte_ms, 1) if first_byte_ms is not None else None,
                'kbps': round(kbps, 1),
            }
    except Exception:
        return {'status': 'broken', 'speed_ms': None, 'kbps': None}


async def measure_batch(play_urls, timeout=8, window=5, slow_kbps=800, concurrency=50):
    """并发持续拉流测速，返回与输入等长的检测结果字典列表。
    concurrency 控制同时拉流的连接数，越大整体越快（受 udpxy/带宽限制）。"""
    connector = aiohttp.TCPConnector(limit=concurrency, ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [
            measure_one(session, url, timeout, window, slow_kbps)
            for url in play_urls
        ]
        return await asyncio.gather(*tasks)


def run_measure(play_urls, timeout=8, window=5, slow_kbps=800, concurrency=50):
    """同步入口：在独立事件循环中运行持续拉流测速。"""
    if not play_urls:
        return []
    return asyncio.run(
        measure_batch(play_urls, timeout=timeout, window=window,
                      slow_kbps=slow_kbps, concurrency=concurrency)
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
