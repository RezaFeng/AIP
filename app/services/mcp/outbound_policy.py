# -*- coding: utf-8 -*-

"""出站网络地址与 DNS 解析策略，供 MCP 连接管理与运行期客户端共用。"""

import asyncio
import socket
from ipaddress import ip_address
from urllib.parse import urlsplit

from app.core.settings import McpSettings


class McpEndpointDenied(ValueError):
    """部署出站策略拒绝 MCP 目标。"""


def resolve_mcp_endpoint(url: str, *, settings: McpSettings | None = None) -> str:
    """解析实际端口并固定到公网地址，内网端点必须匹配管理员登记的 URL 和 IP。"""
    try:
        parts = urlsplit(url)
        port = parts.port
        valid = (
            parts.scheme in ("http", "https")
            and parts.hostname
            and parts.username is None
            and parts.password is None
            and not parts.fragment
            and (port is None or 1 <= port <= 65535)
            and not any(char.isspace() or ord(char) < 32 for char in url)
        )
    except ValueError:
        valid = False
    if not valid:
        raise ValueError("MCP 地址必须是无内嵌凭据的 HTTP 或 HTTPS 地址，端口范围为 1–65535")
    try:
        addresses = socket.getaddrinfo(parts.hostname, port or (80 if parts.scheme == "http" else 443), type=socket.SOCK_STREAM)
    except OSError as exc:
        raise ValueError("MCP 域名无法解析") from exc
    if not addresses:
        raise ValueError("MCP 域名无法解析")
    approved = {ip_address(value) for value in (settings or McpSettings()).private_endpoints.get(url, [])}
    resolved = [ip_address(entry[4][0].split("%", 1)[0]) for entry in addresses]
    resolved = [getattr(address, "ipv4_mapped", None) or address for address in resolved]
    for address in resolved:
        if address.is_link_local or address.is_unspecified or address.is_multicast or (address.is_reserved and not address.is_loopback):
            raise McpEndpointDenied("MCP 地址解析到禁止访问的网络目标")
        if not address.is_global and address not in approved:
            raise McpEndpointDenied("MCP 内网端点须由管理员批准")
        if approved and address not in approved:
            raise McpEndpointDenied("MCP 端点解析地址与管理员登记不一致")
    return str(resolved[0])


async def async_resolve_mcp_endpoint(url: str, *, settings: McpSettings | None = None) -> str:
    """将同步 DNS 解析放入线程池执行，避免阻塞异步事件循环。"""
    return await asyncio.to_thread(resolve_mcp_endpoint, url, settings=settings)
