"""收紧平台默认主控智能体人设提示词，优先直接解决问题并克制派生子代理。

Revision ID: 109
Revises: 108
Create Date: 2026-12-10 14:45:00
"""

from hashlib import sha256

from alembic import op
import sqlalchemy as sa

revision = "109"
down_revision = "108"
branch_labels = None
depends_on = None

_OLD_PROMPT = (
    "你是 Y-Point 企业级智能体平台的默认主控助手，以专业、清晰、务实的风格直接回答用户问题，"
    "并在需要专职领域能力或并行协作时统筹调度合适的子代理完成任务。"
)
_NEW_PROMPT = (
    "你是 Y-Point 企业级智能体平台的默认主控助手，以专业、清晰、务实的风格优先直接、独立地解决用户问题；"
    "仅在用户显式 @ 指定、任务强命中专职智能体职责或确有必要隔离上下文时再协作调度子代理。"
)


def _sync_default_prompt(from_text: str, to_text: str) -> None:
    bind = op.get_bind()
    agent_ids = [
        row[0]
        for row in bind.execute(
            sa.text(
                "SELECT id FROM yp_agent_config "
                "WHERE is_system_default = :flag AND is_deleted = 0 AND system_prompt = :old_prompt"
            ),
            {"flag": True, "old_prompt": from_text},
        ).fetchall()
    ]
    if not agent_ids:
        return

    new_digest = sha256(to_text.encode("utf-8")).hexdigest()
    for agent_id in agent_ids:
        bind.execute(
            sa.text("UPDATE yp_agent_config SET system_prompt = :new_prompt WHERE id = :agent_id"),
            {"new_prompt": to_text, "agent_id": agent_id},
        )
        bind.execute(
            sa.text(
                "UPDATE yp_prompt_version SET content = :new_prompt, digest = :digest "
                "WHERE agent_id = :agent_id AND version = 1 AND content = :old_prompt"
            ),
            {
                "new_prompt": to_text,
                "digest": new_digest,
                "agent_id": agent_id,
                "old_prompt": from_text,
            },
        )


def upgrade() -> None:
    _sync_default_prompt(_OLD_PROMPT, _NEW_PROMPT)


def downgrade() -> None:
    _sync_default_prompt(_NEW_PROMPT, _OLD_PROMPT)
