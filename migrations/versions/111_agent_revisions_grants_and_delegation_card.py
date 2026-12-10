"""引入智能体不可变全配置修订版本（yp_agent_revision）、企业级多主体授权（yp_agent_grant）与协作委派契约（delegation_card）。

Revision ID: 111
Revises: 110
Create Date: 2026-12-10 18:10:00
"""

from datetime import datetime, timezone
from hashlib import sha256
import json

from alembic import op
import sqlalchemy as sa

revision = "111"
down_revision = "110"
branch_labels = None
depends_on = None


def _load_json(raw: object, default):
    if isinstance(raw, (list, dict)):
        return raw
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except ValueError:
            return default
    return default


def _build_legacy_spec(agent_row: tuple, prompt_content: str) -> tuple[dict, str]:
    (
        _agent_id,
        name,
        description,
        welcome_message,
        default_model_id,
        temperature,
        max_output_tokens,
        thinking_mode,
        model_timeout_seconds,
        tool_timeout_seconds,
        max_model_calls,
        max_tool_calls,
        max_total_tokens,
        builtin_capabilities,
    ) = agent_row
    spec = {
        "name": name or "",
        "description": description,
        "welcome_message": welcome_message,
        "system_prompt": prompt_content or "",
        "default_model_id": default_model_id,
        "summary_model_id": None,
        "fallback_model_ids": [],
        "temperature": str(temperature) if temperature is not None else "1.00",
        "max_output_tokens": max_output_tokens,
        "thinking_mode": thinking_mode or "auto",
        "model_timeout_seconds": model_timeout_seconds,
        "tool_timeout_seconds": tool_timeout_seconds,
        "max_model_calls": max_model_calls,
        "max_tool_calls": max_tool_calls,
        "max_total_tokens": max_total_tokens,
        "builtin_capabilities": _load_json(builtin_capabilities, []),
        "delegation_card": {},
        "prompt_variables": [],
        "skill_bindings": [],
        "tool_bindings": [],
        "mcp_connections": [],
    }
    encoded = json.dumps(spec, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return spec, sha256(encoded.encode("utf-8")).hexdigest()


def upgrade() -> None:
    bind = op.get_bind()
    dialect = bind.dialect.name
    inspector = sa.inspect(bind)
    existing_tables = set(inspector.get_table_names())

    # 1. 升级 yp_agent_config
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.add_column(sa.Column("category", sa.String(length=64), nullable=True, comment="智能体分类标签"))
        batch_op.add_column(
            sa.Column("tags", sa.JSON(), nullable=False, server_default=sa.text("'[]'"), comment="智能体检索标签列表")
        )
        batch_op.add_column(
            sa.Column(
                "visibility",
                sa.String(length=16),
                nullable=False,
                server_default="private",
                comment="可见范围：private 私有，public 企业公开",
            )
        )
        batch_op.add_column(
            sa.Column(
                "published_revision",
                sa.Integer(),
                nullable=False,
                server_default="1",
                comment="当前线上发布的不可变修订号",
            )
        )
        batch_op.add_column(
            sa.Column(
                "summary_model_id",
                sa.Integer(),
                nullable=True,
                comment="上下文摘要专用快模型 ID；留空回退平台摘要默认或主模型",
            )
        )
        batch_op.add_column(
            sa.Column(
                "fallback_model_ids",
                sa.JSON(),
                nullable=False,
                server_default=sa.text("'[]'"),
                comment="主模型不可用时的有序备选模型 ID 列表",
            )
        )
        batch_op.add_column(
            sa.Column(
                "delegation_card",
                sa.JSON(),
                nullable=False,
                server_default=sa.text("'{}'"),
                comment="多智能体协作委派契约（A2A DelegationCard）",
            )
        )
        batch_op.add_column(
            sa.Column(
                "prompt_variables",
                sa.JSON(),
                nullable=False,
                server_default=sa.text("'[]'"),
                comment="允许在系统指令中渲染的安全运行时模板变量名",
            )
        )
        batch_op.add_column(sa.Column("forked_from_agent_id", sa.Integer(), nullable=True, comment="复刻来源智能体 ID"))
        batch_op.create_index("ix_yp_agent_config_category", ["category"], unique=False)
        batch_op.create_index("ix_yp_agent_config_visibility", ["visibility"], unique=False)
        batch_op.create_index("ix_yp_agent_config_forked_from_agent_id", ["forked_from_agent_id"], unique=False)

    bind.execute(sa.text("UPDATE yp_agent_config SET published_revision = COALESCE(prompt_version, 1)"))

    # 2. 新建 yp_agent_grant 并无损迁入 yp_agent_share
    op.create_table(
        "yp_agent_grant",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("agent_id", sa.Integer(), nullable=False, comment="被授权智能体 ID"),
        sa.Column("subject_type", sa.String(length=16), nullable=False, server_default="user", comment="授权主体类型：user 指定用户，role 角色"),
        sa.Column("subject_id", sa.String(length=64), nullable=False, comment="授权主体标识（用户 ID 或角色名）"),
        sa.Column("permission", sa.String(length=16), nullable=False, server_default="use", comment="权限级别：use 使用，fork 复刻，edit 协作编辑"),
        sa.Column("granted_by", sa.Integer(), nullable=True, comment="授权操作人用户 ID"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("agent_id", "subject_type", "subject_id", name="uq_yp_agent_grant_subject"),
        comment="智能体企业级多主体权限授权表",
    )
    op.create_index("ix_yp_agent_grant_agent_id", "yp_agent_grant", ["agent_id"], unique=False)
    op.create_index("ix_yp_agent_grant_subject_id", "yp_agent_grant", ["subject_id"], unique=False)

    if "yp_agent_share" in existing_tables:
        share_rows = bind.execute(
            sa.text(
                "SELECT agent_id, user_id, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status "
                "FROM yp_agent_share"
            )
        ).fetchall()
        for agent_id, user_id, ct, ut, cts, uts, is_del, status in share_rows:
            if is_del not in (None, 0):
                continue
            bind.execute(
                sa.text(
                    "INSERT INTO yp_agent_grant ("
                    "agent_id, subject_type, subject_id, permission, granted_by, "
                    "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                    ") VALUES ("
                    ":agent_id, 'user', :subject_id, 'use', NULL, "
                    ":ct, :ut, :cts, :uts, 0, :status"
                    ")"
                ),
                {
                    "agent_id": agent_id,
                    "subject_id": str(user_id),
                    "ct": ct,
                    "ut": ut,
                    "cts": cts,
                    "uts": uts,
                    "status": 1 if status is None else status,
                },
            )
        op.drop_table("yp_agent_share")

    # 3. 新建 yp_agent_revision 并无损迁入 yp_prompt_version
    op.create_table(
        "yp_agent_revision",
        sa.Column("agent_id", sa.Integer(), autoincrement=False, nullable=False, comment="智能体 ID"),
        sa.Column("revision", sa.Integer(), autoincrement=False, nullable=False, comment="单调递增不可变修订号"),
        sa.Column("spec", sa.JSON(), nullable=False, comment="冻结的完整不可变 AgentSpec 快照"),
        sa.Column("spec_hash", sa.String(length=64), nullable=False, comment="规范化 AgentSpec 的 SHA-256 指纹"),
        sa.Column("prompt_content", sa.Text(), nullable=False, comment="该修订版本的系统指令原文"),
        sa.Column("prompt_digest", sa.String(length=64), nullable=False, comment="系统指令原文 SHA-256 指纹"),
        sa.Column("change_note", sa.String(length=512), nullable=True, comment="本次发布或回滚说明"),
        sa.Column("editor_id", sa.Integer(), nullable=True, comment="发布人用户 ID，迁移基线为空"),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=False, comment="版本发布时间"),
        sa.PrimaryKeyConstraint("agent_id", "revision"),
        comment="智能体全配置不可变修订版本快照表",
    )

    agent_rows = bind.execute(
        sa.text(
            "SELECT id, name, description, welcome_message, default_model_id, temperature, max_output_tokens, "
            "thinking_mode, model_timeout_seconds, tool_timeout_seconds, max_model_calls, max_tool_calls, "
            "max_total_tokens, builtin_capabilities, system_prompt, prompt_version, owner_id, is_deleted "
            "FROM yp_agent_config"
        )
    ).fetchall()
    agent_map = {row[0]: row[:14] for row in agent_rows}

    migrated_agents: set[int] = set()
    if "yp_prompt_version" in existing_tables:
        pv_rows = bind.execute(
            sa.text("SELECT agent_id, version, content, digest, editor_id, saved_at FROM yp_prompt_version")
        ).fetchall()
        for agent_id, version, content, digest, editor_id, saved_at in pv_rows:
            base_row = agent_map.get(agent_id)
            if base_row is None:
                base_row = (agent_id, "", None, None, None, "1.00", None, "auto", None, 60, None, None, None, "[]")
            spec, spec_hash = _build_legacy_spec(base_row, content or "")
            bind.execute(
                sa.text(
                    "INSERT INTO yp_agent_revision ("
                    "agent_id, revision, spec, spec_hash, prompt_content, prompt_digest, change_note, editor_id, published_at"
                    ") VALUES ("
                    ":agent_id, :revision, :spec, :spec_hash, :prompt_content, :prompt_digest, :change_note, :editor_id, :published_at"
                    ")"
                ),
                {
                    "agent_id": agent_id,
                    "revision": version,
                    "spec": json.dumps(spec, ensure_ascii=False),
                    "spec_hash": spec_hash,
                    "prompt_content": content or "",
                    "prompt_digest": digest or sha256((content or "").encode("utf-8")).hexdigest(),
                    "change_note": "迁移历史基线",
                    "editor_id": editor_id,
                    "published_at": saved_at,
                },
            )
            migrated_agents.add(agent_id)
        op.drop_table("yp_prompt_version")

    now = datetime.now(timezone.utc).replace(tzinfo=None) if dialect != "postgresql" else datetime.now(timezone.utc)
    for row in agent_rows:
        agent_id = row[0]
        if agent_id in migrated_agents:
            continue
        prompt_text = row[14] or ""
        rev_num = int(row[15] or 1)
        owner_id = row[16]
        spec, spec_hash = _build_legacy_spec(row[:14], prompt_text)
        bind.execute(
            sa.text(
                "INSERT INTO yp_agent_revision ("
                "agent_id, revision, spec, spec_hash, prompt_content, prompt_digest, change_note, editor_id, published_at"
                ") VALUES ("
                ":agent_id, :revision, :spec, :spec_hash, :prompt_content, :prompt_digest, :change_note, :editor_id, :published_at"
                ")"
            ),
            {
                "agent_id": agent_id,
                "revision": rev_num,
                "spec": json.dumps(spec, ensure_ascii=False),
                "spec_hash": spec_hash,
                "prompt_content": prompt_text,
                "prompt_digest": sha256(prompt_text.encode("utf-8")).hexdigest(),
                "change_note": "初始化基线版本",
                "editor_id": owner_id if owner_id and owner_id > 0 else None,
                "published_at": now,
            },
        )


def downgrade() -> None:
    bind = op.get_bind()

    # 1. 恢复 yp_prompt_version
    op.create_table(
        "yp_prompt_version",
        sa.Column("agent_id", sa.Integer(), autoincrement=False, nullable=False, comment="智能体 ID"),
        sa.Column("version", sa.Integer(), autoincrement=False, nullable=False, comment="系统指令版本"),
        sa.Column("content", sa.Text(), nullable=False, comment="保存时的指令全文"),
        sa.Column("digest", sa.String(length=64), nullable=False, comment="指令全文 SHA-256"),
        sa.Column("editor_id", sa.Integer(), nullable=True, comment="修改人，迁移基线为空"),
        sa.Column("saved_at", sa.DateTime(timezone=True), nullable=False, comment="版本记录时间"),
        sa.PrimaryKeyConstraint("agent_id", "version"),
        comment="智能体系统指令不可变版本",
    )
    rev_rows = bind.execute(
        sa.text("SELECT agent_id, revision, prompt_content, prompt_digest, editor_id, published_at FROM yp_agent_revision")
    ).fetchall()
    for agent_id, revision_num, prompt_content, prompt_digest, editor_id, published_at in rev_rows:
        bind.execute(
            sa.text(
                "INSERT INTO yp_prompt_version (agent_id, version, content, digest, editor_id, saved_at) "
                "VALUES (:agent_id, :version, :content, :digest, :editor_id, :saved_at)"
            ),
            {
                "agent_id": agent_id,
                "version": revision_num,
                "content": prompt_content,
                "digest": prompt_digest,
                "editor_id": editor_id,
                "saved_at": published_at,
            },
        )
    op.drop_table("yp_agent_revision")

    # 2. 恢复 yp_agent_share
    op.create_table(
        "yp_agent_share",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("agent_id", sa.Integer(), nullable=False, comment="被共享智能体 ID"),
        sa.Column("user_id", sa.Integer(), nullable=False, comment="获授权用户 ID"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("agent_id", "user_id", name="uq_yp_agent_share_agent_user"),
        comment="智能体指定用户授权表",
    )
    op.create_index("ix_yp_agent_share_agent_id", "yp_agent_share", ["agent_id"], unique=False)
    op.create_index("ix_yp_agent_share_user_id", "yp_agent_share", ["user_id"], unique=False)

    grant_rows = bind.execute(
        sa.text(
            "SELECT agent_id, subject_id, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status "
            "FROM yp_agent_grant WHERE subject_type = 'user'"
        )
    ).fetchall()
    for agent_id, subject_id, ct, ut, cts, uts, is_del, status in grant_rows:
        if is_del not in (None, 0) or not str(subject_id).isdigit():
            continue
        bind.execute(
            sa.text(
                "INSERT INTO yp_agent_share ("
                "agent_id, user_id, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                ") VALUES (:agent_id, :user_id, :ct, :ut, :cts, :uts, 0, :status)"
            ),
            {
                "agent_id": agent_id,
                "user_id": int(subject_id),
                "ct": ct,
                "ut": ut,
                "cts": cts,
                "uts": uts,
                "status": 1 if status is None else status,
            },
        )
    op.drop_index("ix_yp_agent_grant_subject_id", table_name="yp_agent_grant")
    op.drop_index("ix_yp_agent_grant_agent_id", table_name="yp_agent_grant")
    op.drop_table("yp_agent_grant")

    # 3. 还原 yp_agent_config
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.drop_index("ix_yp_agent_config_forked_from_agent_id")
        batch_op.drop_index("ix_yp_agent_config_visibility")
        batch_op.drop_index("ix_yp_agent_config_category")
        batch_op.drop_column("forked_from_agent_id")
        batch_op.drop_column("prompt_variables")
        batch_op.drop_column("delegation_card")
        batch_op.drop_column("fallback_model_ids")
        batch_op.drop_column("summary_model_id")
        batch_op.drop_column("published_revision")
        batch_op.drop_column("visibility")
        batch_op.drop_column("tags")
        batch_op.drop_column("category")
