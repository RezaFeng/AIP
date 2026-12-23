# -*- coding: utf-8 -*-
"""数据库迁移与模型结构一致性测试：验证全量迁移链（001..026）线性无分叉、升级降级往返与零漂移。"""

from pathlib import Path
import sqlite3

from alembic.config import Config
from alembic.script import ScriptDirectory
import pytest
import sqlalchemy as sa

from tests.support.migrations import run_alembic_cmd, sqlite_alembic_env
from tests.support.paths import REPO_ROOT

pytestmark = pytest.mark.slow


def _run_alembic(db_path: Path, *args: str) -> None:
    run_alembic_cmd(sqlite_alembic_env(db_path), *args)


def test_single_initial_migration_roundtrip_and_zero_drift(tmp_path: Path) -> None:
    """验证完整迁移链在隔离 SQLite 上满足 upgrade head -> check -> downgrade base -> upgrade head -> check 零漂移。"""
    version_files = sorted(p.name for p in (REPO_ROOT / "migrations" / "versions").glob("*.py"))
    assert version_files == [
        "001_initial.py",
        "002_add_model_standard_model.py",
        "003_unify_mcp_and_space_access_tiers.py",
        "004_space_agent_approval_policy_inherit.py",
        "005_multi_tenant_org_rbac_and_governance.py",
        "006_wave1_routing_stream_and_memory.py",
        "007_wave2_chunks_inbox_and_blackboard.py",
        "008_backfill_space_inherit_defaults.py",
        "009_memory_pgvector_hnsw.py",
        "010_add_agent_run_started_at.py",
        "011_pydantic_ai_profiles_skill_auto_and_asset_publications.py",
        "012_long_task_supervision_lease_epoch_and_sandbox_ledger.py",
        "013_normalize_snapshot_pending_interrupt_sql_null.py",
        "014_repair_rls_missed_backfills_and_pg_comments.py",
        "015_add_run_tool_action_ledger.py",
        "016_sandbox_workspace_version_and_affinity.py",
        "017_sandbox_provisioning_identity_and_reclaim.py",
        "018_stage4c_cancel_epoch_and_task_relations.py",
        "019_webhook_payload_digest_and_root_budget.py",
        "020_enterprise_long_task_governance.py",
        "021_replace_json_budget_with_columns.py",
        "022_normalize_ag_ui_seq_and_snapshot_chunks.py",
        "023_merge_memory_projection_into_item.py",
        "024_ponytail_mainstream_simplification.py",
        "025_child_output_schema.py",
        "026_child_output_files.py",
    ], f"迁移文件列表不匹配: {version_files}"

    alembic_cfg = Config(str(REPO_ROOT / "alembic.ini"))
    script_dir = ScriptDirectory.from_config(alembic_cfg)
    heads = script_dir.get_heads()
    assert heads == ["026"], f"迁移链应为单一 head ['026']，实际: {heads}"
    revisions = [rev.revision for rev in reversed(list(script_dir.walk_revisions("base", "heads")))]
    assert revisions == [f"{idx:03d}" for idx in range(1, 27)], f"迁移链存在缺口或分叉: {revisions}"

    db_path = tmp_path / "schema-001-roundtrip.db"

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")

    engine = sa.create_engine(f"sqlite:///{db_path}")
    try:
        inspector = sa.inspect(engine)
        tables = set(inspector.get_table_names())
        expected_business_tables = {
            "yp_admin",
            "yp_agent_config",
            "yp_agent_mcp_connection",
            "yp_agent_message_attachment",
            "yp_agent_run",
            "yp_agent_run_event",
            "yp_agent_run_message",
            "yp_agent_session",
            "yp_agent_skill",
            "yp_approval_ticket",
            "yp_artifact",
            "yp_audit_event",
            "yp_auth_attempt",
            "yp_auth_session",
            "yp_automation",
            "yp_automation_dispatch",
            "yp_collab_file",
            "yp_collab_message",
            "yp_collab_space",
            "yp_collab_space_agent",
            "yp_collab_space_member",
            "yp_distributed_lease",
            "yp_external_identity",
            "yp_mcp_connection",
            "yp_mcp_connection_tool",
            "yp_mcp_user_credential",
            "yp_member_org_affiliation",
            "yp_memory_evidence",
            "yp_memory_item",
            "yp_memory_job",
            "yp_memory_scope",
            "yp_model_catalog",
            "yp_model_default_slot",
            "yp_org_unit",
            "yp_project",
            "yp_project_file",
            "yp_provider_connection",
            "yp_resource_grant",
            "yp_role",
            "yp_role_binding",
            "yp_run_interrupt",
            "yp_run_mcp_tool",
            "yp_run_skill",
            "yp_run_step_snapshot",
            "yp_run_tool_action",
            "yp_run_worker_heartbeat",
            "yp_sandbox_lease",
            "yp_session_inbox_event",
            "yp_skill",
            "yp_skill_version",
            "yp_tenant",
            "yp_tenant_member",
            "yp_thread_message_chunk",
        }
        business_tables = tables - {"alembic_version"}
        assert len(business_tables) == 53, f"业务表应精确收口为 53 张，实际 {len(business_tables)}: {sorted(business_tables)}"
        assert business_tables == expected_business_tables, f"业务表集合漂移: {business_tables ^ expected_business_tables}"

        # 已彻底删除的过渡/过度设计表不得存在
        dropped_tables = {
            "yp_artifact_owner_lock",
            "yp_artifact_source",
            "yp_run_artifact_read",
            "yp_tool_execution_gate",
            "yp_tool_execution_lease",
            "yp_tool_invocation",
            "yp_agent_run_public_history",
            "yp_agent_run_span",
            "yp_user_tool",
            "yp_user_tool_version",
            "yp_agent_tool",
            "yp_run_tool",
            "yp_agent_revision",
            "yp_prompt_evaluation",
            "yp_model_endpoint",
            "yp_aps_tasks",
            "yp_model_call_record",
            "yp_memory_projection",
            "yp_agent_run_event_seq",
            "yp_workspace_merge_intent",
        }
        assert not (dropped_tables & tables), f"不应存在已删除表: {dropped_tables & tables}"
        event_cols = {col["name"] for col in inspector.get_columns("yp_agent_run_event")}
        assert "ag_ui_chunks" not in event_cols
        run_cols = {col["name"] for col in inspector.get_columns("yp_agent_run")}
        for retired in (
            "root_max_pending_unknown_model_ops",
            "root_reserved_model_calls",
            "root_reserved_tokens",
            "root_unknown_actions",
            "root_unknown_model_calls",
            "root_unknown_tokens",
            "root_unknown_model_ops_count",
            "root_written_off_model_calls",
            "root_written_off_tokens",
        ):
            assert retired not in run_cols, f"yp_agent_run 不应残留已退役列 {retired}"

        # 所有表均不得残留冗余整型时间戳列
        for table_name in sorted(business_tables):
            cols = {col["name"] for col in inspector.get_columns(table_name)}
            assert not ({"create_timestamp", "update_timestamp"} & cols), f"{table_name} 仍含已清理时间戳列"

        # 单库事务步骤快照表关键列与索引
        snapshot_cols = {col["name"] for col in inspector.get_columns("yp_run_step_snapshot")}
        assert {
            "id",
            "thread_id",
            "run_id",
            "owner_id",
            "parent_checkpoint_id",
            "node_name",
            "step_index",
            "message_refs_json",
            "state_json",
            "pending_interrupt_json",
            "metadata_json",
        } <= snapshot_cols
        snapshot_idxs = {idx["name"] for idx in inspector.get_indexes("yp_run_step_snapshot")}
        assert {
            "ix_yp_run_step_snapshot_thread_created_id",
            "ix_yp_run_step_snapshot_run_step",
        } <= snapshot_idxs

        # 有副作用工具操作台账关键列与索引
        action_cols = {col["name"] for col in inspector.get_columns("yp_run_tool_action")}
        assert {
            "id",
            "tenant_id",
            "run_id",
            "committed_step_id",
            "step_seq",
            "tool_call_id",
            "tool_name",
            "tool_version",
            "args_digest",
            "auth_ref",
            "effect",
            "recovery",
            "state",
            "failure_disposition",
            "dispatch_epoch",
            "external_receipt",
            "result_ref",
            "version",
        } <= action_cols
        action_idxs = {idx["name"] for idx in inspector.get_indexes("yp_run_tool_action")}
        assert {
            "ix_yp_run_tool_action_run_step",
            "ix_yp_run_tool_action_tenant_state",
            "ix_yp_run_tool_action_run_call",
        } <= action_idxs

        # 已删除列不得存在，只读统计计数列必须保留
        interrupt_cols = {col["name"] for col in inspector.get_columns("yp_run_interrupt")}
        assert "graph_interrupt_id" not in interrupt_cols

        admin_cols = {col["name"] for col in inspector.get_columns("yp_admin")}
        assert not (
            {
                "code",
                "seat",
                "department",
                "position",
                "superior",
                "login_type",
                "is_tourist",
                "creator",
                "creator_id",
                "modifier",
                "modifier_id",
                "remark",
            }
            & admin_cols
        )

        agent_cols = {col["name"] for col in inspector.get_columns("yp_agent_config")}
        assert not ({"max_model_calls", "max_tool_calls", "max_total_tokens", "published_revision", "prompt_version"} & agent_cols)
        assert {"published_version", "published_snapshot"} <= agent_cols

        model_cols = {col["name"] for col in inspector.get_columns("yp_model_catalog")}
        assert {"published_version", "published_snapshot"} <= model_cols
        mcp_cols = {col["name"] for col in inspector.get_columns("yp_mcp_connection")}
        assert {"published_version", "published_snapshot"} <= mcp_cols
        skill_cols = {col["name"] for col in inspector.get_columns("yp_skill")}
        assert "published_version" in skill_cols
        agent_skill_cols = {col["name"]: col for col in inspector.get_columns("yp_agent_skill")}
        assert agent_skill_cols["skill_version"]["nullable"] is True

        run_cols = {col["name"] for col in inspector.get_columns("yp_agent_run")}
        assert not ({"max_model_calls", "max_tool_calls", "max_total_tokens", "prompt_version"} & run_cols)
        assert {
            "model_call_count",
            "tool_call_count",
            "reported_total_tokens",
            "worker_id",
            "lease_epoch",
            "recovery_attempt",
            "cancel_deadline_at",
        } <= run_cols
        run_idxs = {idx["name"] for idx in inspector.get_indexes("yp_agent_run")}
        assert {"ix_yp_agent_run_worker_id", "ix_yp_agent_run_state_worker_id"} <= run_idxs

        session_cols = {col["name"] for col in inspector.get_columns("yp_agent_session")}
        assert {"cancel_epoch", "cancelled_at"} <= session_cols

        sandbox_cols = {col["name"] for col in inspector.get_columns("yp_sandbox_lease")}
        assert {"provisioning_token", "provisioning_started_at"} <= sandbox_cols

        automation_cols = {col["name"] for col in inspector.get_columns("yp_automation")}
        assert not ({"max_model_calls", "max_tool_calls", "max_total_tokens"} & automation_cols)

        artifact_cols = {col["name"] for col in inspector.get_columns("yp_artifact")}
        assert "tool_result" not in artifact_cols
    finally:
        engine.dispose()

    _run_alembic(db_path, "downgrade", "base")
    with sqlite3.connect(db_path) as conn:
        remaining = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name != 'alembic_version'")}
        assert not remaining, f"downgrade base 后仍有残留业务表: {remaining}"

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")
