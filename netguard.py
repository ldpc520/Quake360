"""出网请求安全护栏（SSRF 防护）与响应体上限。

采集/验证的目标地址来自 Quake 资产与酒店设备返回的频道 URL，属于不可信输入：
- 只允许 http/https；
- 目标主机解析出的每个 IP 都必须是公网地址（拦私网/回环/保留/链路本地/组播）；
- 重定向手动跟随（最多 5 跳），每一跳都重新校验；
- 响应体流式读取并设上限，超限截断并标记。

注：DNS 解析与实际连接之间仍有理论上的重绑定窗口（TOCTOU），
这里的校验 + 重定向逐跳校验已挡住绝大多数内网探测；如需彻底消除，
需把连接钉到已校验 IP 并处理 Host/TLS SNI，复杂度与收益不成正比。
"""
import asyncio
import ipaddress
import socket
from contextlib import asynccontextmanager
from types import SimpleNamespace
from urllib.parse import urljoin, urlparse

import requests

MAX_REDIRECTS = 5
_REDIRECT_STATUS = (301, 302, 303, 307, 308)
_UA = {'User-Agent': 'Mozilla/5.0 (compatible; iptv-collector/1.0)'}


def is_public_ip(ip_text):
    """IP 是否为可路由的公网地址（私网/回环/保留/链路本地/组播/未指定均否）。"""
    try:
        ip = ipaddress.ip_address(str(ip_text).strip())
    except ValueError:
        return False
    return bool(ip.is_global) and not ip.is_multicast


def _parse_http_url(url):
    """解析并做静态校验，返回 (parsed, host, port) 或 None。"""
    if not url or not isinstance(url, str):
        return None
    url = url.strip()
    if any(ord(c) < 0x20 for c in url):
        return None
    try:
        parsed = urlparse(url)
        port = parsed.port  # 非法端口在此抛 ValueError
    except ValueError:
        return None
    if parsed.scheme not in ('http', 'https'):
        return None
    host = parsed.hostname
    if not host:
        return None
    if port is None:
        port = 443 if parsed.scheme == 'https' else 80
    if not 1 <= port <= 65535:
        return None
    return parsed, host, port


def validate_url_sync(url):
    """同步校验 URL 可安全出网请求：协议合法且解析出的全部 IP 均为公网。"""
    parsed = _parse_http_url(url)
    if not parsed:
        return False
    _, host, port = parsed
    try:
        ipaddress.ip_address(host)
        return is_public_ip(host)
    except ValueError:
        pass
    try:
        infos = socket.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)
    except (socket.gaierror, UnicodeError, OSError):
        return False
    if not infos:
        return False
    return all(is_public_ip(info[4][0]) for info in infos)


async def validate_url_async(url):
    """异步版 validate_url_sync（DNS 解析走事件循环，不阻塞）。"""
    parsed = _parse_http_url(url)
    if not parsed:
        return False
    _, host, port = parsed
    try:
        ipaddress.ip_address(host)
        return is_public_ip(host)
    except ValueError:
        pass
    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)
    except (socket.gaierror, UnicodeError, OSError):
        return False
    if not infos:
        return False
    return all(is_public_ip(info[4][0]) for info in infos)


def read_capped(resp, max_bytes):
    """流式读取 requests 响应体，上限 max_bytes；返回 (bytes, truncated)。"""
    chunks = []
    got = 0
    for chunk in resp.iter_content(65536):
        if not chunk:
            continue
        got += len(chunk)
        if got > max_bytes:
            chunks.append(chunk[:max_bytes - (got - len(chunk))])
            return b''.join(chunks), True
        chunks.append(chunk)
    return b''.join(chunks), False


def safe_requests_get(url, timeout=15, headers=None, max_bytes=5 * 1024 * 1024,
                      session=None, validate=True):
    """带 SSRF 校验、手动重定向与响应体上限的 GET。

    返回 SimpleNamespace(status_code, headers, content, truncated, url)；
    校验失败/网络异常返回 None。validate=False 仅用于配置里写死的
    可信地址（如 Token 文件），仍保留重定向次数与大小上限。
    """
    hdrs = dict(_UA)
    if headers:
        hdrs.update(headers)
    getter = session.get if session is not None else requests.get
    current = url
    for _ in range(MAX_REDIRECTS + 1):
        if validate and not validate_url_sync(current):
            return None
        try:
            resp = getter(current, timeout=timeout, headers=hdrs,
                          stream=True, allow_redirects=False)
        except Exception:
            return None
        try:
            if resp.status_code in _REDIRECT_STATUS:
                location = resp.headers.get('Location')
                if not location:
                    return SimpleNamespace(
                        status_code=resp.status_code, headers=resp.headers,
                        content=b'', truncated=False, url=current)
                current = urljoin(current, location)
                continue
            content, truncated = read_capped(resp, max_bytes)
            return SimpleNamespace(
                status_code=resp.status_code, headers=resp.headers,
                content=content, truncated=truncated, url=current)
        except Exception:
            return None
        finally:
            resp.close()
    return None  # 重定向过多


@asynccontextmanager
async def safe_aiohttp_get(session, url, timeout, headers=None):
    """带 SSRF 校验与手动重定向的 aiohttp GET 上下文管理器。

    校验失败或重定向过多时 yield None；否则 yield 最终响应对象
    （调用方在 with 块内读 body，退出时自动释放连接）。
    """
    import aiohttp

    hdrs = dict(_UA)
    if headers:
        hdrs.update(headers)
    current = url
    resp = None
    try:
        for _ in range(MAX_REDIRECTS + 1):
            if not await validate_url_async(current):
                yield None
                return
            resp = await session.get(
                current,
                timeout=aiohttp.ClientTimeout(total=timeout),
                allow_redirects=False,
                headers=hdrs,
            )
            if resp.status in _REDIRECT_STATUS:
                location = resp.headers.get('Location')
                resp.release()
                resp = None
                if not location:
                    yield None
                    return
                current = urljoin(current, location)
                continue
            yield resp
            return
        yield None
    finally:
        if resp is not None:
            resp.release()
