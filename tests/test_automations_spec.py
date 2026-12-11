# -*- coding: utf-8 -*-
"""自动化纯规则叶子单测（零 DB / 零网络）。"""

from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from app.core.enums.automation import AutomationTriggerType
from app.services.automations.spec import (
    AutomationSpecError,
    build_automation_tool_preview,
    compute_hmac_signature,
    describe_trigger_zh,
    format_webhook_payload_excerpt,
    generate_webhook_secret,
    hash_webhook_secret,
    normalize_trigger_spec,
    preview_next_fires,
    render_webhook_prompt,
    verify_bearer_token,
    verify_hmac_signature,
)


def test_cron_min_interval_guard_rejects_every_minute() -> None:
    with pytest.raises(AutomationSpecError, match="间隔不能小于"):
        normalize_trigger_spec(
            AutomationTriggerType.CRON,
            {"expression": "* * * * *"},
            "Asia/Shanghai",
            min_interval_seconds=300,
        )


def test_cron_valid_and_human_descriptions() -> None:
    t_type, cfg, tz = normalize_trigger_spec("cron", {"expression": "0  9  *  *  1-5"}, "Asia/Shanghai")
    assert t_type == AutomationTriggerType.CRON
    assert cfg == {"expression": "0 9 * * 1-5"}
    assert tz == "Asia/Shanghai"
    assert describe_trigger_zh(t_type, cfg, tz) == "每个工作日 09:00"
    assert describe_trigger_zh("cron", {"expression": "30 8 * * *"}) == "每天 08:30"
    assert describe_trigger_zh("cron", {"expression": "0 10 * * 1,3,5"}) == "每周一、周三、周五 10:00"
    assert describe_trigger_zh("cron", {"expression": "0 9 1 * *"}) == "每月 1 日 09:00"

    summary, next_runs = preview_next_fires(
        "cron",
        {"expression": "0 9 * * *"},
        "Asia/Shanghai",
        count=3,
        now=datetime(2026, 12, 11, 8, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")),
    )
    assert summary == "每天 09:00"
    assert next_runs == [
        "2026-12-11 09:00:00",
        "2026-12-12 09:00:00",
        "2026-12-13 09:00:00",
    ]


def test_interval_and_once_triggers() -> None:
    with pytest.raises(AutomationSpecError, match="不能小于 5 分钟"):
        normalize_trigger_spec("interval", {"every_minutes": 2}, "Asia/Shanghai", min_interval_seconds=300)

    t_type, cfg, tz = normalize_trigger_spec("interval", {"every_hours": 2}, "Asia/Shanghai")
    assert t_type == AutomationTriggerType.INTERVAL
    assert cfg == {"every_minutes": 120}
    assert describe_trigger_zh(t_type, cfg, tz) == "每隔 2 小时"

    once_type, once_cfg, _ = normalize_trigger_spec("once", {"run_at": "2026-12-12T09:30:00"}, "Asia/Shanghai")
    assert once_type == AutomationTriggerType.ONCE
    assert "2026-12-12T09:30:00" in once_cfg["run_at"]
    assert "2026-12-12 09:30" in describe_trigger_zh(once_type, once_cfg, "Asia/Shanghai")


def test_webhook_bearer_and_hmac_verification() -> None:
    secret = generate_webhook_secret()
    digest = hash_webhook_secret(secret)
    assert verify_bearer_token(f"Bearer {secret}", digest) is True
    assert verify_bearer_token(secret, digest) is True
    assert verify_bearer_token("Bearer wrong", digest) is False

    body = b'{"event":"deploy","env":"prod"}'
    ts = "1700000000"
    sig = compute_hmac_signature(body, secret, timestamp=ts)
    assert verify_hmac_signature(body, secret, sig, timestamp_header=ts, now_ts=1700000100.0) is True
    assert verify_hmac_signature(body, secret, sig, timestamp_header=ts, now_ts=1700000500.0, replay_window_seconds=300) is False
    assert verify_hmac_signature(body + b"x", secret, sig, timestamp_header=ts, now_ts=1700000100.0) is False


def test_webhook_prompt_render_and_preview_sanitization() -> None:
    rendered = render_webhook_prompt(
        "检查事件 {{payload.event}}，服务={{payload.meta.service}}，缺失={{payload.missing}}",
        {"event": "alert", "meta": {"service": "billing"}},
    )
    assert rendered == "检查事件 alert，服务=billing，缺失="

    excerpt = format_webhook_payload_excerpt({"a": "x" * 200}, max_bytes=80)
    assert "已安全截断" in excerpt

    preview = build_automation_tool_preview(
        "create_automation",
        {
            "name": "每日巡检",
            "trigger_type": "cron",
            "trigger_config": {"expression": "0 9 * * *"},
            "prompt": "检查今日系统状态",
        },
    )
    assert preview["名称"] == "每日巡检"
    assert preview["触发方式"] == "每天 09:00"
    assert "下次运行" in preview
