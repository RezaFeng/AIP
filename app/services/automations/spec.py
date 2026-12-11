# -*- coding: utf-8 -*-
"""自动化纯规则叶子：可插拔 TriggerHandler 注册表、croniter 计算、中文调度描述、Webhook 验签与隔离载荷渲染（零 DB / 零跨服务依赖）。"""

from __future__ import annotations

from datetime import datetime, timedelta
import hashlib
import hmac
import json
import re
import secrets
from typing import Any, Protocol
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import CroniterBadCronError, CroniterBadDateError, croniter

from app.core.enums.automation import AutomationTriggerType, WebhookAuthMode

DEFAULT_TIMEZONE = "Asia/Shanghai"
SHANGHAI_TZ = ZoneInfo(DEFAULT_TIMEZONE)
MAX_WEBHOOK_EXCERPT_BYTES = 32 * 1024

_TEMPLATE_VAR_RE = re.compile(r"\{\{\s*payload\.([a-zA-Z0-9_.-]{1,128})\s*\}\}")
_WEEKDAY_LABELS = {
    0: "周日",
    1: "周一",
    2: "周二",
    3: "周三",
    4: "周四",
    5: "周五",
    6: "周六",
    7: "周日",
}


class AutomationSpecError(ValueError):
    """自动化触发规则或配置校验失败。"""


def validate_timezone(tz_name: str | None) -> str:
    candidate = (tz_name or DEFAULT_TIMEZONE).strip() or DEFAULT_TIMEZONE
    try:
        ZoneInfo(candidate)
    except ZoneInfoNotFoundError:
        raise AutomationSpecError(f"不支持的 IANA 时区：{candidate}") from None
    return candidate


def _now_in_tz(tz_name: str, now: datetime | None = None) -> datetime:
    tz = ZoneInfo(tz_name)
    if now is None:
        return datetime.now(tz)
    if now.tzinfo is None:
        return now.replace(tzinfo=SHANGHAI_TZ).astimezone(tz)
    return now.astimezone(tz)


def to_shanghai_naive(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(SHANGHAI_TZ).replace(tzinfo=None)


def parse_iso_datetime(raw: Any, tz_name: str) -> datetime:
    if isinstance(raw, datetime):
        dt = raw
    elif isinstance(raw, str):
        text = raw.strip()
        if not text:
            raise AutomationSpecError("一次性触发时间不能为空")
        normalized = text.replace("Z", "+00:00") if text.endswith("Z") else text
        try:
            dt = datetime.fromisoformat(normalized)
        except ValueError:
            raise AutomationSpecError(f"无效的时间格式：{raw}，请使用 ISO-8601 格式（如 2026-12-12T09:00:00）") from None
    else:
        raise AutomationSpecError("一次性触发时间必须为字符串")
    tz = ZoneInfo(tz_name)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=tz)
    return dt.astimezone(tz)


class TriggerHandler(Protocol):
    trigger_type: AutomationTriggerType

    def validate_and_normalize(
        self,
        config: dict[str, Any],
        tz_name: str,
        *,
        min_interval_seconds: int = 300,
    ) -> dict[str, Any]: ...

    def compute_next_fire(
        self,
        config: dict[str, Any],
        after_dt: datetime,
        tz_name: str,
    ) -> datetime | None: ...

    def describe_human(self, config: dict[str, Any], tz_name: str) -> str: ...


class OnceTriggerHandler:
    trigger_type = AutomationTriggerType.ONCE

    def validate_and_normalize(
        self,
        config: dict[str, Any],
        tz_name: str,
        *,
        min_interval_seconds: int = 300,
    ) -> dict[str, Any]:
        del min_interval_seconds
        raw_run_at = config.get("run_at") or config.get("at") or config.get("datetime")
        dt = parse_iso_datetime(raw_run_at, tz_name)
        return {"run_at": dt.isoformat(timespec="seconds")}

    def compute_next_fire(
        self,
        config: dict[str, Any],
        after_dt: datetime,
        tz_name: str,
    ) -> datetime | None:
        target = parse_iso_datetime(config.get("run_at"), tz_name)
        base = _now_in_tz(tz_name, after_dt)
        if target <= base:
            return None
        return target

    def describe_human(self, config: dict[str, Any], tz_name: str) -> str:
        try:
            target = parse_iso_datetime(config.get("run_at"), tz_name)
            return f"仅一次 · {target.strftime('%Y-%m-%d %H:%M')}"
        except AutomationSpecError:
            return "仅一次"


class CronTriggerHandler:
    trigger_type = AutomationTriggerType.CRON

    def validate_and_normalize(
        self,
        config: dict[str, Any],
        tz_name: str,
        *,
        min_interval_seconds: int = 300,
    ) -> dict[str, Any]:
        raw = config.get("expression") or config.get("cron") or config.get("schedule")
        if not isinstance(raw, str) or not raw.strip():
            raise AutomationSpecError("Cron 触发器缺少 expression 表达式")
        expr = " ".join(raw.strip().split())
        parts = expr.split(" ")
        if len(parts) != 5:
            raise AutomationSpecError("仅支持标准 5 段 Cron 表达式（分 时 日 月 周），例如 0 9 * * 1-5")
        base = _now_in_tz(tz_name)
        try:
            itr = croniter(expr, base)
            t1 = itr.get_next(datetime)
            t2 = itr.get_next(datetime)
            t3 = itr.get_next(datetime)
        except (CroniterBadCronError, CroniterBadDateError, ValueError, KeyError) as exc:
            raise AutomationSpecError(f"无效的 Cron 表达式「{expr}」：{exc}") from None
        min_gap = min((t2 - t1).total_seconds(), (t3 - t2).total_seconds())
        if min_gap < min_interval_seconds:
            min_minutes = max(1, int(min_interval_seconds // 60))
            raise AutomationSpecError(f"周期触发频率过高：相邻两次运行间隔不能小于 {min_minutes} 分钟")
        return {"expression": expr}

    def compute_next_fire(
        self,
        config: dict[str, Any],
        after_dt: datetime,
        tz_name: str,
    ) -> datetime | None:
        expr = str(config.get("expression") or "").strip()
        if not expr:
            return None
        base = _now_in_tz(tz_name, after_dt)
        itr = croniter(expr, base)
        return itr.get_next(datetime)

    def describe_human(self, config: dict[str, Any], tz_name: str) -> str:
        del tz_name
        expr = str(config.get("expression") or "").strip()
        parts = expr.split()
        if len(parts) != 5:
            return f"Cron ({expr})" if expr else "周期定时"
        minute, hour, dom, month, dow = parts
        if month == "*" and dom == "*" and hour == "*" and minute.startswith("*/"):
            step = minute[2:]
            if step.isdigit():
                return f"每隔 {step} 分钟"
        if month == "*" and dom == "*" and dow == "*" and minute.isdigit() and hour == "*":
            return f"每小时第 {int(minute):02d} 分"
        if month == "*" and dom == "*" and minute.isdigit() and hour.isdigit():
            hhmm = f"{int(hour):02d}:{int(minute):02d}"
            if dow == "*":
                return f"每天 {hhmm}"
            if dow == "1-5":
                return f"每个工作日 {hhmm}"
            if dow in {"0,6", "6,0", "6-7", "0,7"}:
                return f"每周末 {hhmm}"
            if re.fullmatch(r"[0-7](,[0-7])*", dow):
                labels = [_WEEKDAY_LABELS[int(item)] for item in dow.split(",")]
                return f"每{'、'.join(dict.fromkeys(labels))} {hhmm}"
        if month == "*" and dow == "*" and dom.isdigit() and minute.isdigit() and hour.isdigit():
            return f"每月 {int(dom)} 日 {int(hour):02d}:{int(minute):02d}"
        return f"自定义 Cron ({expr})"


class IntervalTriggerHandler:
    trigger_type = AutomationTriggerType.INTERVAL

    def validate_and_normalize(
        self,
        config: dict[str, Any],
        tz_name: str,
        *,
        min_interval_seconds: int = 300,
    ) -> dict[str, Any]:
        del tz_name
        raw_minutes = config.get("every_minutes")
        if raw_minutes is None and config.get("every_hours") is not None:
            raw_minutes = int(config["every_hours"]) * 60
        if raw_minutes is None and config.get("interval_seconds") is not None:
            raw_minutes = int(config["interval_seconds"]) // 60
        try:
            every_minutes = int(raw_minutes)
        except (TypeError, ValueError):
            raise AutomationSpecError("固定间隔触发器缺少有效的 every_minutes 正整数") from None
        min_minutes = max(1, int(min_interval_seconds // 60))
        if every_minutes < min_minutes:
            raise AutomationSpecError(f"固定间隔不能小于 {min_minutes} 分钟")
        if every_minutes > 43200:
            raise AutomationSpecError("固定间隔不能超过 30 天（43200 分钟）")
        return {"every_minutes": every_minutes}

    def compute_next_fire(
        self,
        config: dict[str, Any],
        after_dt: datetime,
        tz_name: str,
    ) -> datetime | None:
        every_minutes = int(config.get("every_minutes") or 0)
        if every_minutes <= 0:
            return None
        base = _now_in_tz(tz_name, after_dt)
        return base + timedelta(minutes=every_minutes)

    def describe_human(self, config: dict[str, Any], tz_name: str) -> str:
        del tz_name
        every_minutes = int(config.get("every_minutes") or 0)
        if every_minutes <= 0:
            return "每隔一段时间"
        if every_minutes % 1440 == 0:
            return f"每隔 {every_minutes // 1440} 天"
        if every_minutes % 60 == 0:
            return f"每隔 {every_minutes // 60} 小时"
        return f"每隔 {every_minutes} 分钟"


class WebhookTriggerHandler:
    trigger_type = AutomationTriggerType.WEBHOOK

    def validate_and_normalize(
        self,
        config: dict[str, Any],
        tz_name: str,
        *,
        min_interval_seconds: int = 300,
    ) -> dict[str, Any]:
        del tz_name, min_interval_seconds
        raw_mode = str(config.get("auth_mode") or WebhookAuthMode.BEARER_TOKEN.value).strip().lower()
        try:
            auth_mode = WebhookAuthMode(raw_mode)
        except ValueError:
            raise AutomationSpecError(f"不支持的 Webhook 鉴权模式：{raw_mode}") from None
        header_name = str(config.get("header_name") or "Authorization").strip()
        if not header_name or len(header_name) > 64 or not re.fullmatch(r"[A-Za-z0-9-]+", header_name):
            raise AutomationSpecError("Webhook 鉴权请求头名称不合法")
        return {
            "auth_mode": auth_mode.value,
            "header_name": header_name,
        }

    def compute_next_fire(
        self,
        config: dict[str, Any],
        after_dt: datetime,
        tz_name: str,
    ) -> datetime | None:
        del config, after_dt, tz_name
        return None

    def describe_human(self, config: dict[str, Any], tz_name: str) -> str:
        del tz_name
        mode = config.get("auth_mode")
        if mode == WebhookAuthMode.HMAC_SHA256.value:
            return "Webhook 触发（HMAC 签名）"
        return "Webhook 触发（Token 鉴权）"


_TRIGGER_HANDLERS: dict[AutomationTriggerType, TriggerHandler] = {}


def register_trigger_handler(handler: TriggerHandler) -> None:
    _TRIGGER_HANDLERS[handler.trigger_type] = handler


def get_trigger_handler(trigger_type: AutomationTriggerType | str) -> TriggerHandler:
    try:
        key = AutomationTriggerType(trigger_type)
    except ValueError:
        raise AutomationSpecError(f"不支持的触发器类型：{trigger_type}") from None
    handler = _TRIGGER_HANDLERS.get(key)
    if handler is None:
        raise AutomationSpecError(f"未注册的触发器插件：{key.value}")
    return handler


register_trigger_handler(OnceTriggerHandler())
register_trigger_handler(CronTriggerHandler())
register_trigger_handler(IntervalTriggerHandler())
register_trigger_handler(WebhookTriggerHandler())


def normalize_trigger_spec(
    trigger_type: AutomationTriggerType | str,
    trigger_config: dict[str, Any] | None,
    timezone_name: str | None = DEFAULT_TIMEZONE,
    *,
    min_interval_seconds: int = 300,
) -> tuple[AutomationTriggerType, dict[str, Any], str]:
    tz = validate_timezone(timezone_name)
    handler = get_trigger_handler(trigger_type)
    normalized = handler.validate_and_normalize(dict(trigger_config or {}), tz, min_interval_seconds=min_interval_seconds)
    return handler.trigger_type, normalized, tz


def compute_next_run_at(
    trigger_type: AutomationTriggerType | str,
    trigger_config: dict[str, Any],
    timezone_name: str,
    *,
    after_dt: datetime | None = None,
) -> datetime | None:
    handler = get_trigger_handler(trigger_type)
    base = _now_in_tz(timezone_name, after_dt)
    nxt = handler.compute_next_fire(trigger_config, base, timezone_name)
    return to_shanghai_naive(nxt)


def describe_trigger_zh(
    trigger_type: AutomationTriggerType | str,
    trigger_config: dict[str, Any],
    timezone_name: str = DEFAULT_TIMEZONE,
) -> str:
    handler = get_trigger_handler(trigger_type)
    return handler.describe_human(trigger_config, timezone_name)


def preview_next_fires(
    trigger_type: AutomationTriggerType | str,
    trigger_config: dict[str, Any] | None,
    timezone_name: str | None = DEFAULT_TIMEZONE,
    *,
    count: int = 3,
    min_interval_seconds: int = 300,
    now: datetime | None = None,
) -> tuple[str, list[str]]:
    resolved_type, normalized, tz = normalize_trigger_spec(
        trigger_type,
        trigger_config,
        timezone_name,
        min_interval_seconds=min_interval_seconds,
    )
    handler = get_trigger_handler(resolved_type)
    summary = handler.describe_human(normalized, tz)
    if resolved_type == AutomationTriggerType.WEBHOOK:
        return summary, []
    cursor = _now_in_tz(tz, now)
    results: list[str] = []
    for _ in range(max(1, min(count, 10))):
        nxt = handler.compute_next_fire(normalized, cursor, tz)
        if nxt is None:
            break
        results.append(nxt.strftime("%Y-%m-%d %H:%M:%S"))
        if resolved_type == AutomationTriggerType.ONCE:
            break
        cursor = nxt
    return summary, results


def generate_webhook_key() -> str:
    return f"wh_{secrets.token_hex(12)}"


def generate_webhook_secret() -> str:
    return f"ypwh_{secrets.token_urlsafe(24)}"


def hash_webhook_secret(secret: str) -> str:
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()


def webhook_secret_hint(secret: str) -> str:
    if len(secret) <= 8:
        return "ypwh_..."
    return f"{secret[:5]}...{secret[-4:]}"


def verify_bearer_token(provided_header_value: str | None, expected_hash: str | None) -> bool:
    if not provided_header_value or not expected_hash:
        return False
    token = provided_header_value.strip()
    if token.lower().startswith("bearer "):
        token = token[7:].strip()
    if not token:
        return False
    return hmac.compare_digest(hash_webhook_secret(token), expected_hash)


def compute_hmac_signature(raw_body: bytes, secret: str, *, timestamp: str | None = None) -> str:
    payload = f"{timestamp}.".encode("utf-8") + raw_body if timestamp else raw_body
    digest = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def verify_hmac_signature(
    raw_body: bytes,
    secret: str | None,
    provided_signature: str | None,
    *,
    timestamp_header: str | None = None,
    replay_window_seconds: int = 300,
    now_ts: float | None = None,
) -> bool:
    if not secret or not provided_signature:
        return False
    sig = provided_signature.strip()
    if not sig.startswith("sha256="):
        sig = f"sha256={sig}"
    ts_str: str | None = None
    if timestamp_header is not None and timestamp_header.strip():
        ts_str = timestamp_header.strip()
        try:
            ts_val = float(ts_str)
        except ValueError:
            return False
        current = now_ts if now_ts is not None else datetime.now(SHANGHAI_TZ).timestamp()
        if abs(current - ts_val) > replay_window_seconds:
            return False
    expected = compute_hmac_signature(raw_body, secret, timestamp=ts_str)
    return hmac.compare_digest(sig.lower(), expected.lower())


def _lookup_payload_path(payload: Any, path: str) -> Any:
    current = payload
    for segment in path.split("."):
        if isinstance(current, dict) and segment in current:
            current = current[segment]
        elif isinstance(current, list) and segment.isdigit():
            idx = int(segment)
            if 0 <= idx < len(current):
                current = current[idx]
            else:
                return None
        else:
            return None
    return current


def render_webhook_prompt(prompt: str, payload: Any) -> str:
    """安全渲染只读路径模板 {{payload.xxx}}，不执行任意表达式。"""

    def _replace(match: re.Match[str]) -> str:
        val = _lookup_payload_path(payload, match.group(1))
        if val is None:
            return ""
        if isinstance(val, (dict, list)):
            return json.dumps(val, ensure_ascii=False, separators=(",", ":"))
        return str(val)

    return _TEMPLATE_VAR_RE.sub(_replace, prompt)


def format_webhook_payload_excerpt(payload: Any, *, max_bytes: int = MAX_WEBHOOK_EXCERPT_BYTES) -> str:
    raw = json.dumps(payload, ensure_ascii=False, indent=2) if not isinstance(payload, str) else payload
    encoded = raw.encode("utf-8")
    if len(encoded) <= max_bytes:
        return raw
    truncated = encoded[:max_bytes].decode("utf-8", errors="ignore")
    return f"{truncated}\n...（载荷过长，已安全截断）"


def build_automation_tool_preview(tool_name: str, arguments: dict[str, Any]) -> dict[str, str]:
    """为对话内自动化写工具生成人类可读的审批确认卡片预览（绝不包含密钥）。"""
    preview: dict[str, str] = {}
    if arguments.get("name"):
        preview["名称"] = str(arguments["name"])[:80]
    if arguments.get("automation_id"):
        preview["自动化 ID"] = str(arguments["automation_id"])[:36]
    if tool_name in {"create_automation", "update_automation"} and arguments.get("trigger_type"):
        try:
            summary, next_runs = preview_next_fires(
                str(arguments["trigger_type"]),
                arguments.get("trigger_config") if isinstance(arguments.get("trigger_config"), dict) else {},
                str(arguments.get("timezone") or DEFAULT_TIMEZONE),
                count=1,
            )
            preview["触发方式"] = summary
            if next_runs:
                preview["下次运行"] = next_runs[0]
        except AutomationSpecError as exc:
            preview["触发配置"] = f"待修正：{exc}"
    if arguments.get("action"):
        preview["操作"] = "暂停" if arguments["action"] == "pause" else "恢复"
    if arguments.get("prompt"):
        text = " ".join(str(arguments["prompt"]).split())
        preview["执行指令"] = text[:120] + ("…" if len(text) > 120 else "")
    return preview
