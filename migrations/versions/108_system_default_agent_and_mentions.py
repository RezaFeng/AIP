"""引入平台系统默认主控 Agent 与每轮结构化 @mention 指定子代理字段。

Revision ID: 108
Revises: 107
Create Date: 2026-12-10 14:00:00
"""

from datetime import datetime, timezone
from hashlib import sha256
import json

from alembic import op
import sqlalchemy as sa

revision = "108"
down_revision = "107"
branch_labels = None
depends_on = None

_DEFAULT_NAME = "Y-Point 主控助手"
_DEFAULT_DESCRIPTION = "平台默认主控智能体，负责日常对话与多智能体任务编排。"
_DEFAULT_WELCOME = "你好！我是 Y-Point 主控助手，可以直接为你解答问题，或输入 @ 指定专职智能体协作执行。"
_DEFAULT_PROMPT = (
    "你是 Y-Point 企业级智能体平台的默认主控助手，以专业、清晰、务实的风格直接回答用户问题，"
    "并在需要专职领域能力或并行协作时统筹调度合适的子代理完成任务。"
)


def upgrade() -> None:
    bind = op.get_bind()
    dialect = bind.dialect.name

    # 1. yp_agent_config 增加 is_system_default 并放宽 default_model_id 可空
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.add_column(
            sa.Column(
                "is_system_default",
                sa.Boolean(),
                nullable=False,
                server_default=sa.false(),
                comment="是否为平台默认主控智能体（全局唯一、不可删除停用）",
            )
        )
        batch_op.alter_column(
            "default_model_id",
            existing_type=sa.Integer(),
            nullable=True,
            comment="默认模型 ID；系统默认主控留空时自动跟随平台默认可用模型",
        )
        batch_op.create_index("ix_yp_agent_config_is_system_default", ["is_system_default"], unique=False)

    if dialect == "postgresql":
        op.create_index(
            "uq_yp_agent_config_system_default",
            "yp_agent_config",
            ["is_system_default"],
            unique=True,
            postgresql_where=sa.text("is_system_default IS TRUE AND is_deleted = 0"),
        )
    else:
        op.create_index(
            "uq_yp_agent_config_system_default",
            "yp_agent_config",
            ["is_system_default"],
            unique=True,
            sqlite_where=sa.text("is_system_default = 1 AND is_deleted = 0"),
        )

    # 2. yp_agent_run 增加 mentioned_agent_ids
    op.add_column(
        "yp_agent_run",
        sa.Column(
            "mentioned_agent_ids",
            sa.JSON(),
            nullable=False,
            server_default=sa.text("'[]'"),
            comment="用户本轮显式 @ 指定的专职智能体 ID 列表",
        ),
    )

    # 3. 幂等初始化系统默认主控 Agent 及其初始版本记录
    existing_default = bind.execute(
        sa.text("SELECT id FROM yp_agent_config WHERE is_system_default = :flag AND is_deleted = 0 LIMIT 1"),
        {"flag": True},
    ).scalar()
    if existing_default is None:
        owner_id = bind.execute(
            sa.text("SELECT id FROM yp_admin WHERE role = 'admin' AND is_deleted = 0 ORDER BY id ASC LIMIT 1")
        ).scalar()
        if owner_id is None:
            owner_id = bind.execute(
                sa.text("SELECT id FROM yp_admin WHERE is_deleted = 0 ORDER BY id ASC LIMIT 1")
            ).scalar()
        owner_id = int(owner_id) if owner_id is not None else 0

        now = datetime.now(timezone.utc)
        now_ts = int(now.timestamp())
        caps_json = json.dumps(["code_execution", "subagent_delegation"])
        bind.execute(
            sa.text(
                """
                INSERT INTO yp_agent_config (
                    owner_id, name, description, icon, system_prompt, prompt_version,
                    welcome_message, default_model_id, temperature, max_output_tokens,
                    thinking_mode, model_timeout_seconds, tool_timeout_seconds,
                    max_model_calls, max_tool_calls, max_total_tokens,
                    enabled, is_system_default, builtin_capabilities, version,
                    create_time, update_time, create_timestamp, update_timestamp,
                    is_deleted, status
                ) VALUES (
                    :owner_id, :name, :description, :icon, :system_prompt, 1,
                    :welcome_message, NULL, 0.70, NULL,
                    'auto', NULL, 60,
                    48, 64, NULL,
                    :enabled, :is_system_default, :builtin_capabilities, 1,
                    :now, :now, :now_ts, :now_ts,
                    0, 1
                )
                """
            ),
            {
                "owner_id": owner_id,
                "name": _DEFAULT_NAME,
                "description": _DEFAULT_DESCRIPTION,
                "icon": "sparkles",
                "system_prompt": _DEFAULT_PROMPT,
                "welcome_message": _DEFAULT_WELCOME,
                "enabled": True,
                "is_system_default": True,
                "builtin_capabilities": caps_json,
                "now": now,
                "now_ts": now_ts,
            },
        )
        existing_default = bind.execute(
            sa.text("SELECT id FROM yp_agent_config WHERE is_system_default = :flag AND is_deleted = 0 LIMIT 1"),
            {"flag": True},
        ).scalar()
        if existing_default is not None:
            bind.execute(
                sa.text(
                    """
                    INSERT INTO yp_prompt_version (agent_id, version, content, digest, editor_id, saved_at)
                    VALUES (:agent_id, 1, :content, :digest, :editor_id, :saved_at)
                    """
                ),
                {
                    "agent_id": int(existing_default),
                    "content": _DEFAULT_PROMPT,
                    "digest": sha256(_DEFAULT_PROMPT.encode("utf-8")).hexdigest(),
                    "editor_id": owner_id if owner_id > 0 else None,
                    "saved_at": now,
                },
            )

    # 4. 将现有活跃会话统一归属到系统默认主控 Agent
    if existing_default is not None:
        bind.execute(
            sa.text("UPDATE yp_agent_session SET agent_id = :default_id WHERE is_deleted = 0"),
            {"default_id": int(existing_default)},
        )


def downgrade() -> None:
    bind = op.get_bind()

    default_ids = [
        row[0]
        for row in bind.execute(
            sa.text("SELECT id FROM yp_agent_config WHERE is_system_default = :flag"),
            {"flag": True},
        ).fetchall()
    ]
    if default_ids:
        for did in default_ids:
            bind.execute(
                sa.text("UPDATE yp_agent_session SET agent_id = NULL WHERE agent_id = :did"),
                {"did": int(did)},
            )
            bind.execute(sa.text("DELETE FROM yp_prompt_version WHERE agent_id = :did"), {"did": int(did)})
            bind.execute(sa.text("DELETE FROM yp_agent_config WHERE id = :did"), {"did": int(did)})

    bind.execute(sa.text("UPDATE yp_agent_config SET default_model_id = 1 WHERE default_model_id IS NULL"))

    op.drop_column("yp_agent_run", "mentioned_agent_ids")
    op.drop_index("uq_yp_agent_config_system_default", table_name="yp_agent_config")
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.drop_index("ix_yp_agent_config_is_system_default")
        batch_op.alter_column(
            "default_model_id",
            existing_type=sa.Integer(),
            nullable=False,
        )
        batch_op.drop_column("is_system_default")
