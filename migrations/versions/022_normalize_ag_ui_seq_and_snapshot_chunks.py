# -*- coding: utf-8 -*-
"""回填历史 AG-UI 连续帧序号与步骤快照消息分块，并移除 yp_run_step_snapshot.messages_json 双写列。

Revision ID: 022
Revises: 021
Create Date: 2026-12-21 00:40:00
"""

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
import hashlib
import json
from typing import Any

from ag_ui.core import EventType
from alembic import op
import sqlalchemy as sa

from migrations.helpers import enable_pg_bypass_rls

revision: str = "022"
down_revision: str | Sequence[str] | None = "021"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_EVENT_TABLE = "yp_agent_run_event"
_SNAPSHOT_TABLE = "yp_run_step_snapshot"
_CHUNK_TABLE = "yp_thread_message_chunk"
_STANDARD_AG_UI_EVENT_TYPES: tuple[str, ...] = tuple(sorted(item.value for item in EventType))


def _has_table(bind: sa.Connection, table_name: str) -> bool:
    return table_name in sa.inspect(bind).get_table_names()


def _has_column(bind: sa.Connection, table_name: str, column_name: str) -> bool:
    if not _has_table(bind, table_name):
        return False
    return any(col["name"] == column_name for col in sa.inspect(bind).get_columns(table_name))


def _parse_json_obj(raw: Any) -> Any:
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return None
        return json.loads(stripped)
    return raw


def _valid_chunk_lens(raw_chunks: Any) -> tuple[int, list[int]] | None:
    parsed = _parse_json_obj(raw_chunks)
    if not isinstance(parsed, Mapping):
        return None
    start = parsed.get("start")
    lens = parsed.get("lens")
    if start is None or not isinstance(lens, list) or not lens:
        return None
    try:
        start_seq = int(start)
        norm_lens = [max(0, int(item)) for item in lens]
    except (TypeError, ValueError):
        return None
    return start_seq, norm_lens


def _compute_run_ag_ui_updates(rows: Sequence[Any]) -> list[tuple[int, int, dict[str, Any] | None]]:
    """计算单个运行内标准 AG-UI 事件行的连续 1-based ag_ui_seq 修复方案，确保不重复不丢帧。"""
    def _plan(*, force_renumber: bool) -> tuple[bool, list[tuple[int, int, dict[str, Any] | None]]]:
        cursor = 0
        updates: list[tuple[int, int, dict[str, Any] | None]] = []
        for row_id, raw_seq, raw_chunks in rows:
            chunk_info = _valid_chunk_lens(raw_chunks)
            if chunk_info is not None:
                start_seq, lens = chunk_info
                if force_renumber:
                    new_start = cursor + 1
                    new_end = cursor + len(lens)
                    new_chunks = {"start": new_start, "lens": lens} if new_start != start_seq else None
                    if raw_seq != new_end or new_chunks is not None:
                        updates.append((int(row_id), new_end, new_chunks))
                    cursor = new_end
                else:
                    end_seq = start_seq + len(lens) - 1
                    if start_seq <= cursor:
                        return False, []
                    if raw_seq is None or int(raw_seq) != end_seq:
                        updates.append((int(row_id), end_seq, None))
                    cursor = end_seq
                continue

            if raw_seq is not None and not force_renumber:
                seq_val = int(raw_seq)
                if seq_val <= cursor:
                    return False, []
                cursor = seq_val
                continue

            cursor += 1
            if raw_seq is None or int(raw_seq) != cursor:
                updates.append((int(row_id), cursor, None))
        return True, updates

    ok, updates = _plan(force_renumber=False)
    if ok:
        return updates
    _, forced = _plan(force_renumber=True)
    return forced


def _backfill_ag_ui_seq(bind: sa.Connection) -> None:
    if not (_has_table(bind, _EVENT_TABLE) and _has_column(bind, _EVENT_TABLE, "ag_ui_seq")):
        return
    in_clause = sa.text(
        f"SELECT DISTINCT run_id FROM {_EVENT_TABLE} "
        "WHERE ag_ui_seq IS NULL AND event_type IN :types"
    ).bindparams(sa.bindparam("types", expanding=True))
    run_ids = [str(r[0]) for r in bind.execute(in_clause, {"types": _STANDARD_AG_UI_EVENT_TYPES}).all() if r[0]]
    if not run_ids:
        return

    select_rows = sa.text(
        f"SELECT id, ag_ui_seq, ag_ui_chunks FROM {_EVENT_TABLE} "
        "WHERE run_id = :run_id AND event_type IN :types "
        "ORDER BY sequence ASC, id ASC"
    ).bindparams(sa.bindparam("types", expanding=True))
    update_seq_only = sa.text(f"UPDATE {_EVENT_TABLE} SET ag_ui_seq = :ag_ui_seq WHERE id = :id")
    update_seq_and_chunks = sa.text(
        f"UPDATE {_EVENT_TABLE} SET ag_ui_seq = :ag_ui_seq, ag_ui_chunks = :ag_ui_chunks WHERE id = :id"
    ).bindparams(sa.bindparam("ag_ui_chunks", type_=sa.JSON()))

    for run_id in run_ids:
        rows = bind.execute(select_rows, {"run_id": run_id, "types": _STANDARD_AG_UI_EVENT_TYPES}).all()
        for row_id, new_seq, new_chunks in _compute_run_ag_ui_updates(rows):
            if new_chunks is not None:
                bind.execute(update_seq_and_chunks, {"id": row_id, "ag_ui_seq": new_seq, "ag_ui_chunks": new_chunks})
            else:
                bind.execute(update_seq_only, {"id": row_id, "ag_ui_seq": new_seq})


def _backfill_snapshot_chunks(bind: sa.Connection) -> None:
    if not (
        _has_table(bind, _SNAPSHOT_TABLE)
        and _has_table(bind, _CHUNK_TABLE)
        and _has_column(bind, _SNAPSHOT_TABLE, "messages_json")
        and _has_column(bind, _SNAPSHOT_TABLE, "message_refs_json")
    ):
        return

    rows = bind.execute(
        sa.text(
            f"SELECT id, tenant_id, thread_id, run_id, messages_json FROM {_SNAPSHOT_TABLE} "
            "WHERE message_refs_json IS NULL "
            "ORDER BY tenant_id ASC, thread_id ASC, step_index ASC, id ASC"
        )
    ).all()
    if not rows:
        return

    thread_cache: dict[tuple[int, str], tuple[dict[str, int], int]] = {}
    update_refs_stmt = sa.text(
        f"UPDATE {_SNAPSHOT_TABLE} SET message_refs_json = :refs WHERE id = :id"
    ).bindparams(sa.bindparam("refs", type_=sa.JSON()))
    insert_chunk_stmt = sa.text(
        f"INSERT INTO {_CHUNK_TABLE} "
        "(tenant_id, thread_id, chunk_seq, run_id, message_json, byte_size, content_sha256, "
        "create_time, update_time, is_deleted, status) "
        "VALUES (:tenant_id, :thread_id, :chunk_seq, :run_id, :message_json, :byte_size, :content_sha256, "
        ":now, :now, 0, 1)"
    )
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    for snap_id, raw_tenant_id, thread_id, run_id, raw_messages_json in rows:
        tenant_id = int(raw_tenant_id if raw_tenant_id is not None else 1)
        raw_text = (raw_messages_json or "").strip() if isinstance(raw_messages_json, str) else ""
        if not raw_text or raw_text == "[]":
            bind.execute(update_refs_stmt, {"id": snap_id, "refs": []})
            continue
        parsed_messages = json.loads(raw_text)
        if not isinstance(parsed_messages, list):
            raise ValueError(f"步骤快照 {snap_id} 的 messages_json 不是 JSON 数组")
        if not parsed_messages:
            bind.execute(update_refs_stmt, {"id": snap_id, "refs": []})
            continue

        key = (tenant_id, str(thread_id))
        if key not in thread_cache:
            existing = bind.execute(
                sa.text(
                    f"SELECT chunk_seq, content_sha256 FROM {_CHUNK_TABLE} "
                    "WHERE tenant_id = :tenant_id AND thread_id = :thread_id "
                    "ORDER BY chunk_seq ASC"
                ),
                {"tenant_id": tenant_id, "thread_id": str(thread_id)},
            ).all()
            sha_to_seq: dict[str, int] = {}
            max_seq = 0
            for c_seq, c_sha in existing:
                seq_int = int(c_seq)
                if seq_int > max_seq:
                    max_seq = seq_int
                if isinstance(c_sha, str) and c_sha and c_sha not in sha_to_seq:
                    sha_to_seq[c_sha] = seq_int
            thread_cache[key] = (sha_to_seq, max_seq)

        sha_to_seq, max_seq = thread_cache[key]
        refs: list[int] = []
        for msg in parsed_messages:
            single_json = json.dumps([msg], ensure_ascii=False, separators=(",", ":"))
            encoded = single_json.encode("utf-8")
            sha = hashlib.sha256(encoded).hexdigest()
            seq = sha_to_seq.get(sha)
            if seq is None:
                max_seq += 1
                seq = max_seq
                bind.execute(
                    insert_chunk_stmt,
                    {
                        "tenant_id": tenant_id,
                        "thread_id": str(thread_id),
                        "chunk_seq": seq,
                        "run_id": run_id,
                        "message_json": single_json,
                        "byte_size": len(encoded),
                        "content_sha256": sha,
                        "now": now,
                    },
                )
                sha_to_seq[sha] = seq
            refs.append(seq)
        thread_cache[key] = (sha_to_seq, max_seq)
        bind.execute(update_refs_stmt, {"id": snap_id, "refs": refs})


def upgrade() -> None:
    bind = op.get_bind()
    enable_pg_bypass_rls(bind)

    _backfill_ag_ui_seq(bind)
    _backfill_snapshot_chunks(bind)

    if _has_column(bind, _SNAPSHOT_TABLE, "messages_json"):
        with op.batch_alter_table(_SNAPSHOT_TABLE) as batch_op:
            batch_op.drop_column("messages_json")

    if bind.dialect.name == "postgresql":
        if _has_column(bind, _SNAPSHOT_TABLE, "message_refs_json"):
            op.execute(f"COMMENT ON COLUMN {_SNAPSHOT_TABLE}.message_refs_json IS '分块消息历史引用序号列表'")
        if _has_column(bind, "yp_model_catalog", "context_window"):
            op.execute("COMMENT ON COLUMN yp_model_catalog.context_window IS '管理员显式配置的上下文窗口 Token 数'")
        if _has_column(bind, "yp_session_inbox_event", "state"):
            op.execute(
                "COMMENT ON COLUMN yp_session_inbox_event.state IS "
                "'收件箱事件状态：pending / claimed / dispatched / consumed / dead_letter / expired'"
            )
        if _has_column(bind, "yp_session_inbox_event", "consumed_by_run_id"):
            op.execute(
                "COMMENT ON COLUMN yp_session_inbox_event.consumed_by_run_id IS "
                "'已投递绑定或最终消费该事件的主运行 ID'"
            )


def downgrade() -> None:
    bind = op.get_bind()
    enable_pg_bypass_rls(bind)

    if bind.dialect.name == "postgresql" and _has_column(bind, _SNAPSHOT_TABLE, "message_refs_json"):
        op.execute(
            f"COMMENT ON COLUMN {_SNAPSHOT_TABLE}.message_refs_json IS "
            "'分块消息历史引用序号列表（空值表示旧全量 messages_json 快照）'"
        )

    if _has_table(bind, _SNAPSHOT_TABLE) and not _has_column(bind, _SNAPSHOT_TABLE, "messages_json"):
        with op.batch_alter_table(_SNAPSHOT_TABLE) as batch_op:
            batch_op.add_column(
                sa.Column(
                    "messages_json",
                    sa.Text(),
                    nullable=False,
                    server_default="",
                    comment="Pydantic AI ModelMessagesTypeAdapter 序列化的完整消息历史 JSON",
                )
            )
