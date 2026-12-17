from __future__ import annotations

from typing import Any

from httpx import AsyncClient


async def publish_to_tenant(
    client: AsyncClient,
    headers: dict[str, str],
    resource_type: str,
    resource_id: int | str,
    *,
    tenant_id: int = 1,
    grants: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """通过统一资产发布接口将资产免审直发至指定租户（需使用具备发布/治理权限的 headers）。"""
    resp = await client.post(
        "/api/v2/governance/publications/submit",
        headers=headers,
        json={
            "resource_type": resource_type,
            "resource_id": int(resource_id),
            "publish_layer": "tenant",
            "grants": (
                grants
                if grants is not None
                else [{"grantee_type": "tenant", "grantee_id": str(tenant_id)}]
            ),
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["status"] == "published", body
    return body
