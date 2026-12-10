"""重构供应商与模型目录为内网多模态推理网关（移除公有云字段与 DB 冷却表，引入节点副本池与细粒度计量）。

Revision ID: 110
Revises: 109
Create Date: 2026-12-10 17:20:00
"""

from datetime import datetime, timezone
import json

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.mysql import DATETIME

revision = "110"
down_revision = "109"
branch_labels = None
depends_on = None

_INTRANET_KINDS = ("openai_compatible", "vllm", "sglang", "mindie", "tei", "paddleocr")


def _clean_capabilities(raw: object) -> list[str]:
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = []
    elif isinstance(raw, list):
        parsed = raw
    else:
        parsed = []
    return [str(item) for item in parsed if isinstance(item, str) and item != "reasoning_summary"]


def upgrade() -> None:
    bind = op.get_bind()
    dialect = bind.dialect.name
    inspector = sa.inspect(bind)
    existing_tables = set(inspector.get_table_names())

    # 1. 删除 DB 冷却表（已迁至内存 + 可选 Redis 无锁状态机）
    if "yp_provider_retry_cooldown" in existing_tables:
        op.drop_table("yp_provider_retry_cooldown")

    # 2. 升级 yp_provider_connection：新增内网认证、三段超时、TLS 与并发上限，回填后移除旧列
    with op.batch_alter_table("yp_provider_connection") as batch_op:
        batch_op.add_column(
            sa.Column(
                "auth_type",
                sa.String(length=32),
                nullable=False,
                server_default="bearer",
                comment="认证方式：none、bearer、api_key_header、static_headers、oauth2_client_credentials、hmac_ak_sk",
            )
        )
        batch_op.add_column(
            sa.Column(
                "auth_config",
                sa.JSON(),
                nullable=False,
                server_default=sa.text("'{}'"),
                comment="非敏感认证配置与动态透传头映射",
            )
        )
        batch_op.add_column(
            sa.Column(
                "connect_timeout_seconds",
                sa.Integer(),
                nullable=False,
                server_default="5",
                comment="TCP/TLS 建连超时秒数",
            )
        )
        batch_op.add_column(
            sa.Column(
                "first_token_timeout_seconds",
                sa.Integer(),
                nullable=False,
                server_default="120",
                comment="首字节/Prefill 响应超时秒数",
            )
        )
        batch_op.add_column(
            sa.Column(
                "stream_idle_timeout_seconds",
                sa.Integer(),
                nullable=False,
                server_default="30",
                comment="流式相邻分片空闲超时秒数",
            )
        )
        batch_op.add_column(
            sa.Column(
                "verify_ssl",
                sa.Boolean(),
                nullable=False,
                server_default=sa.true(),
                comment="是否校验证书链",
            )
        )
        batch_op.add_column(
            sa.Column(
                "ca_bundle_path",
                sa.String(length=512),
                nullable=True,
                comment="内网私有 CA 证书路径",
            )
        )
        batch_op.add_column(
            sa.Column(
                "max_concurrency",
                sa.Integer(),
                nullable=True,
                comment="单通道在途请求并发上限",
            )
        )

    rows = bind.execute(
        sa.text(
            "SELECT id, kind, has_api_key, has_custom_headers, timeout_seconds FROM yp_provider_connection"
        )
    ).fetchall()
    for row in rows:
        pid, kind, has_api_key, has_custom_headers, timeout_seconds = row
        normalized_kind = kind if kind in _INTRANET_KINDS else "openai_compatible"
        if has_api_key:
            auth_type = "bearer"
        elif has_custom_headers:
            auth_type = "static_headers"
        else:
            auth_type = "none"
        first_token_timeout = max(int(timeout_seconds or 120), 30)
        bind.execute(
            sa.text(
                "UPDATE yp_provider_connection "
                "SET kind = :kind, auth_type = :auth_type, first_token_timeout_seconds = :ft_timeout "
                "WHERE id = :id"
            ),
            {"kind": normalized_kind, "auth_type": auth_type, "ft_timeout": first_token_timeout, "id": pid},
        )

    with op.batch_alter_table("yp_provider_connection") as batch_op:
        batch_op.drop_column("api_version")
        batch_op.drop_column("region")
        batch_op.drop_column("timeout_seconds")

    # 3. 升级 yp_model_catalog：增加模态、模型族、最大输出、向量维度、方言覆盖，并放宽 default_slot
    with op.batch_alter_table("yp_model_catalog") as batch_op:
        batch_op.add_column(
            sa.Column(
                "model_kind",
                sa.String(length=24),
                nullable=False,
                server_default="chat",
                comment="模型模态类别：chat、embedding、rerank、ocr",
            )
        )
        batch_op.add_column(
            sa.Column(
                "model_family",
                sa.String(length=32),
                nullable=False,
                server_default="general",
                comment="模型族标识：general、qwen、deepseek、minimax、paddleocr",
            )
        )
        batch_op.add_column(
            sa.Column(
                "max_output_tokens",
                sa.Integer(),
                nullable=True,
                comment="模型物理最大输出 Token 数",
            )
        )
        batch_op.add_column(
            sa.Column(
                "embedding_dimensions",
                sa.Integer(),
                nullable=True,
                comment="向量模型输出维度",
            )
        )
        batch_op.add_column(
            sa.Column(
                "dialect_config",
                sa.JSON(),
                nullable=False,
                server_default=sa.text("'{}'"),
                comment="引擎与模型族方言覆盖配置",
            )
        )
        batch_op.alter_column(
            "default_slot",
            existing_type=sa.String(length=16),
            type_=sa.String(length=32),
            existing_nullable=True,
            comment="按角色分配的全局唯一默认槽位键",
        )
        batch_op.create_index("ix_yp_model_catalog_model_kind", ["model_kind"], unique=False)

    # 清理旧槽位名与废弃能力标签
    bind.execute(sa.text("UPDATE yp_model_catalog SET default_slot = 'chat_default' WHERE default_slot = 'global'"))
    model_rows = bind.execute(
        sa.text(
            "SELECT id, provider_id, external_id, capabilities, verified_capabilities, is_deleted, status "
            "FROM yp_model_catalog"
        )
    ).fetchall()
    for mid, _pid, _ext, caps, vcaps, _is_del, _status in model_rows:
        cleaned_caps = _clean_capabilities(caps)
        cleaned_vcaps = _clean_capabilities(vcaps)
        verified = bool(cleaned_caps) and set(cleaned_caps).issubset(set(cleaned_vcaps))
        bind.execute(
            sa.text(
                "UPDATE yp_model_catalog "
                "SET capabilities = :caps, verified_capabilities = :vcaps, capabilities_verified = :verified "
                "WHERE id = :id"
            ),
            {
                "caps": json.dumps(cleaned_caps, ensure_ascii=False),
                "vcaps": json.dumps(cleaned_vcaps, ensure_ascii=False),
                "verified": verified,
                "id": mid,
            },
        )

    # 4. 新建 yp_model_endpoint 并为现有未删除模型回填默认主节点
    op.create_table(
        "yp_model_endpoint",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("model_id", sa.Integer(), nullable=False, comment="所属逻辑模型 ID"),
        sa.Column("provider_id", sa.Integer(), nullable=False, comment="所属推理通道连接 ID"),
        sa.Column("external_id", sa.String(length=255), nullable=False, comment="该节点对应的上游模型 ID"),
        sa.Column("weight", sa.Integer(), nullable=False, server_default="100", comment="同优先级内一致性哈希权重"),
        sa.Column("priority", sa.Integer(), nullable=False, server_default="0", comment="节点优先级（数值越小越优先，大于 0 用作备层）"),
        sa.Column("max_concurrency", sa.Integer(), nullable=True, comment="该副本节点的最大在途并发上限"),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.true(), comment="该副本节点是否参与调度"),
        sa.Column("remark", sa.String(length=255), nullable=True, comment="副本节点备注"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("model_id", "provider_id", "external_id", name="uq_yp_model_endpoint_model_provider_ext"),
        comment="逻辑模型绑定的物理推理节点副本池",
    )
    op.create_index("ix_yp_model_endpoint_model_id", "yp_model_endpoint", ["model_id"], unique=False)
    op.create_index("ix_yp_model_endpoint_provider_id", "yp_model_endpoint", ["provider_id"], unique=False)

    now = datetime.now(timezone.utc).replace(tzinfo=None) if dialect != "postgresql" else datetime.now(timezone.utc)
    now_ts = int(datetime.now(timezone.utc).timestamp())
    for mid, pid, ext, _caps, _vcaps, is_del, status in model_rows:
        if is_del != 0:
            continue
        bind.execute(
            sa.text(
                "INSERT INTO yp_model_endpoint ("
                "model_id, provider_id, external_id, weight, priority, max_concurrency, enabled, remark, "
                "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                ") VALUES ("
                ":model_id, :provider_id, :external_id, 100, 0, NULL, :enabled, :remark, "
                ":now, :now, :now_ts, :now_ts, 0, 1"
                ")"
            ),
            {
                "model_id": mid,
                "provider_id": pid,
                "external_id": ext,
                "enabled": bool(status == 1),
                "remark": "主节点",
                "now": now,
                "now_ts": now_ts,
            },
        )

    # 5. 升级 yp_model_call_record：新增单步节点、TTFT、缓存命中与推理 Token 字段
    with op.batch_alter_table("yp_model_call_record") as batch_op:
        batch_op.add_column(sa.Column("endpoint_id", sa.Integer(), nullable=True, comment="命中的物理推理节点 ID"))
        batch_op.add_column(sa.Column("ttft_ms", sa.Integer(), nullable=True, comment="首字节响应耗时毫秒数"))
        batch_op.add_column(sa.Column("cached_input_tokens", sa.Integer(), nullable=True, comment="上游报告的 KV-Cache 命中输入 Token 数"))
        batch_op.add_column(sa.Column("reasoning_tokens", sa.Integer(), nullable=True, comment="上游报告的思考推理 Token 数"))
        batch_op.create_index("ix_yp_model_call_record_endpoint_id", ["endpoint_id"], unique=False)


def downgrade() -> None:
    bind = op.get_bind()

    with op.batch_alter_table("yp_model_call_record") as batch_op:
        batch_op.drop_index("ix_yp_model_call_record_endpoint_id")
        batch_op.drop_column("reasoning_tokens")
        batch_op.drop_column("cached_input_tokens")
        batch_op.drop_column("ttft_ms")
        batch_op.drop_column("endpoint_id")

    op.drop_index("ix_yp_model_endpoint_provider_id", table_name="yp_model_endpoint")
    op.drop_index("ix_yp_model_endpoint_model_id", table_name="yp_model_endpoint")
    op.drop_table("yp_model_endpoint")

    bind.execute(sa.text("UPDATE yp_model_catalog SET default_slot = 'global' WHERE default_slot = 'chat_default'"))
    bind.execute(
        sa.text("UPDATE yp_model_catalog SET default_slot = NULL WHERE default_slot IS NOT NULL AND default_slot != 'global'")
    )

    with op.batch_alter_table("yp_model_catalog") as batch_op:
        batch_op.drop_index("ix_yp_model_catalog_model_kind")
        batch_op.alter_column(
            "default_slot",
            existing_type=sa.String(length=32),
            type_=sa.String(length=16),
            existing_nullable=True,
            comment="全局默认模型占位键",
        )
        batch_op.drop_column("dialect_config")
        batch_op.drop_column("embedding_dimensions")
        batch_op.drop_column("max_output_tokens")
        batch_op.drop_column("model_family")
        batch_op.drop_column("model_kind")

    with op.batch_alter_table("yp_provider_connection") as batch_op:
        batch_op.add_column(sa.Column("api_version", sa.String(length=64), nullable=True, comment="供应商接口版本"))
        batch_op.add_column(sa.Column("region", sa.String(length=64), nullable=True, comment="供应商区域"))
        batch_op.add_column(sa.Column("timeout_seconds", sa.Integer(), nullable=False, server_default="15", comment="请求超时秒数"))

    bind.execute(sa.text("UPDATE yp_provider_connection SET timeout_seconds = first_token_timeout_seconds"))

    with op.batch_alter_table("yp_provider_connection") as batch_op:
        batch_op.drop_column("max_concurrency")
        batch_op.drop_column("ca_bundle_path")
        batch_op.drop_column("verify_ssl")
        batch_op.drop_column("stream_idle_timeout_seconds")
        batch_op.drop_column("first_token_timeout_seconds")
        batch_op.drop_column("connect_timeout_seconds")
        batch_op.drop_column("auth_config")
        batch_op.drop_column("auth_type")

    op.create_table(
        "yp_provider_retry_cooldown",
        sa.Column("provider_id", sa.Integer(), nullable=False, comment="供应商连接 ID"),
        sa.Column("operation", sa.String(length=24), nullable=False, comment="独立的模型请求操作"),
        sa.Column(
            "blocked_until",
            sa.DateTime(timezone=True).with_variant(DATETIME(fsp=6), "mysql"),
            nullable=False,
            comment="冷却或探测窗口到期时间",
        ),
        sa.Column("upstream_status", sa.Integer(), nullable=False, comment="最近的脱敏瞬时失败状态"),
        sa.PrimaryKeyConstraint("provider_id", "operation"),
        comment="供应商操作故障冷却和探测窗口",
    )
