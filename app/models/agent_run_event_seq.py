# -*- coding: utf-8 -*-
# @Time    : 2026-12-04 21:00:00
# @Author  : yangyuexiong
# @File    : agent_run_event_seq.py

"""保存每个运行的单调事件序号，避免事件高频写入竞争 AgentRun 行锁。"""

from sqlalchemy import Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel


class AgentRunEventSequence(CustomBaseModel):
    __table_name__ = "agent_run_event_seq"
    __table_args__ = (
        {
            "comment": "智能体运行事件序号表",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    run_id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="所属运行 ID")
    latest_seq: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="最新已分配事件序号")
