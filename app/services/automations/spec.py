# -*- coding: utf-8 -*-
"""自动化纯规则叶子：触发器校验、croniter 计算、中文描述与 Webhook 验签（零 DB / 零跨服务依赖）。"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta
import hashlib
import hmac
import json
import re
import secrets
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import CroniterBadCronError, CroniterBadDateError, croniter

from app.core.enums.automation import AutomationTriggerType, WebhookAuthMode

DEFAULT_TIMEZONE = "Asia/Shanghai"
SHANGHAI_TZ = ZoneInfo(DEFAULT_TIMEZONE)
MAX_WEBHOOK_EXCERPT_BYTES = 32 * 1024
WEBHOOK_EXCERPT_TRUNCATED_MARKER = "\n...（载荷过长，已安全截断）"
WEBHOOK_PAYLOAD_DIGEST_V2_PREFIX = "v2:"
_WEBHOOK_PAYLOAD_DIGEST_HASH_LEN = 61
_WEEKDAY_LABELS = {0: "周日", 1: "周一", 2: "周二", 3: "周三", 4: "周四", 5: "周五", 6: "周六", 7: "周日"}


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
    return (now.replace(tzinfo=SHANGHAI_TZ) if now.tzinfo is None else now).astimezone(tz)


def to_shanghai_naive(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt if dt.tzinfo is None else dt.astimezone(SHANGHAI_TZ).replace(tzinfo=None)


def parse_iso_datetime(raw: Any, tz_name: str) -> datetime:
    if isinstance(raw, datetime):
        dt = raw
    elif isinstance(raw, str) and raw.strip():
        text = raw.strip()
        try:
            dt = datetime.fromisoformat(f"{text[:-1]}+00:00" if text.endswith("Z") else text)
        except ValueError:
            raise AutomationSpecError(f"无效的时间格式：{raw}，请使用 ISO-8601 格式（如 2026-12-12T09:00:00）") from None
    else:
        raise AutomationSpecError("一次性触发时间不能为空" if isinstance(raw, str) else "一次性触发时间必须为字符串")
    tz = ZoneInfo(tz_name)
    return dt.replace(tzinfo=tz) if dt.tzinfo is None else dt.astimezone(tz)


def _norm_once(cfg: dict[str, Any], tz: str, _min_s: int) -> dict[str, Any]:
    return {"run_at": parse_iso_datetime(cfg.get("run_at"), tz).isoformat(timespec="seconds")}


def _norm_cron(cfg: dict[str, Any], tz: str, min_s: int) -> dict[str, Any]:
    raw = cfg.get("expression")
    if not isinstance(raw, str) or not raw.strip():
        raise AutomationSpecError("Cron 触发器缺少 expression 表达式")
    expr = " ".join(raw.strip().split())
    if len(expr.split(" ")) != 5:
        raise AutomationSpecError("仅支持标准 5 段 Cron 表达式（分 时 日 月 周），例如 0 9 * * 1-5")
    try:
        itr = croniter(expr, _now_in_tz(tz))
        t1, t2, t3 = itr.get_next(datetime), itr.get_next(datetime), itr.get_next(datetime)
    except (CroniterBadCronError, CroniterBadDateError, ValueError, KeyError) as exc:
        raise AutomationSpecError(f"无效的 Cron 表达式「{expr}」：{exc}") from None
    if min((t2 - t1).total_seconds(), (t3 - t2).total_seconds()) < min_s:
        raise AutomationSpecError(f"周期触发频率过高：相邻两次运行间隔不能小于 {max(1, min_s // 60)} 分钟")
    return {"expression": expr}


def _norm_interval(cfg: dict[str, Any], _tz: str, min_s: int) -> dict[str, Any]:
    raw = cfg.get("every_minutes")
    if raw is None or isinstance(raw, bool):
        raise AutomationSpecError("固定间隔触发器缺少有效的 every_minutes 正整数")
    try:
        mins = int(raw)
    except (TypeError, ValueError):
        raise AutomationSpecError("固定间隔触发器缺少有效的 every_minutes 正整数") from None
    min_m = max(1, min_s // 60)
    if mins < min_m:
        raise AutomationSpecError(f"固定间隔不能小于 {min_m} 分钟")
    if mins > 43200:
        raise AutomationSpecError("固定间隔不能超过 30 天（43200 分钟）")
    return {"every_minutes": mins}


def _norm_webhook(cfg: dict[str, Any], _tz: str, _min_s: int) -> dict[str, Any]:
    raw_mode = str(cfg.get("auth_mode") or WebhookAuthMode.BEARER_TOKEN.value).strip().lower()
    try:
        mode = WebhookAuthMode(raw_mode)
    except ValueError:
        raise AutomationSpecError(f"不支持的 Webhook 鉴权模式：{raw_mode}") from None
    header = str(cfg.get("header_name") or "Authorization").strip()
    if not header or len(header) > 64 or not re.fullmatch(r"[A-Za-z0-9-]+", header):
        raise AutomationSpecError("Webhook 鉴权请求头名称不合法")
    return {"auth_mode": mode.value, "header_name": header}


def _next_once(cfg: dict[str, Any], after: datetime, tz: str) -> datetime | None:
    target = parse_iso_datetime(cfg.get("run_at"), tz)
    return target if target > _now_in_tz(tz, after) else None


def _next_cron(cfg: dict[str, Any], after: datetime, tz: str) -> datetime | None:
    expr = str(cfg.get("expression") or "").strip()
    return croniter(expr, _now_in_tz(tz, after)).get_next(datetime) if expr else None


def _next_interval(cfg: dict[str, Any], after: datetime, tz: str) -> datetime | None:
    mins = int(cfg.get("every_minutes") or 0)
    return (_now_in_tz(tz, after) + timedelta(minutes=mins)) if mins > 0 else None


def _desc_once(cfg: dict[str, Any], tz: str) -> str:
    try:
        return f"仅一次 · {parse_iso_datetime(cfg.get('run_at'), tz).strftime('%Y-%m-%d %H:%M')}"
    except AutomationSpecError:
        return "仅一次"


def _desc_cron(cfg: dict[str, Any], _tz: str) -> str:
    expr = str(cfg.get("expression") or "").strip()
    parts = expr.split()
    if len(parts) != 5:
        return f"Cron ({expr})" if expr else "周期定时"
    m, h, dom, mon, dow = parts
    if mon == "*" and dom == "*" and h == "*" and m.startswith("*/") and m[2:].isdigit():
        return f"每隔 {m[2:]} 分钟"
    if mon == "*" and dom == "*" and dow == "*" and m.isdigit() and h == "*":
        return f"每小时第 {int(m):02d} 分"
    if mon == "*" and dom == "*" and m.isdigit() and h.isdigit():
        hhmm = f"{int(h):02d}:{int(m):02d}"
        if dow == "*":
            return f"每天 {hhmm}"
        if dow == "1-5":
            return f"每个工作日 {hhmm}"
        if dow in {"0,6", "6,0", "6-7", "0,7"}:
            return f"每周末 {hhmm}"
        if re.fullmatch(r"[0-7](,[0-7])*", dow):
            return f"每{'、'.join(dict.fromkeys(_WEEKDAY_LABELS[int(i)] for i in dow.split(',')))} {hhmm}"
    if mon == "*" and dow == "*" and dom.isdigit() and m.isdigit() and h.isdigit():
        return f"每月 {int(dom)} 日 {int(h):02d}:{int(m):02d}"
    return f"自定义 Cron ({expr})"


def _desc_interval(cfg: dict[str, Any], _tz: str) -> str:
    mins = int(cfg.get("every_minutes") or 0)
    if mins <= 0:
        return "每隔一段时间"
    if mins % 1440 == 0:
        return f"每隔 {mins // 1440} 天"
    return f"每隔 {mins // 60} 小时" if mins % 60 == 0 else f"每隔 {mins} 分钟"


def _desc_webhook(cfg: dict[str, Any], _tz: str) -> str:
    return "Webhook 触发（HMAC 签名）" if cfg.get("auth_mode") == WebhookAuthMode.HMAC_SHA256.value else "Webhook 触发（Token 鉴权）"


_TriggerOps = tuple[
    Callable[[dict[str, Any], str, int], dict[str, Any]],
    Callable[[dict[str, Any], datetime, str], datetime | None],
    Callable[[dict[str, Any], str], str],
]
_TRIGGER_OPS: dict[AutomationTriggerType, _TriggerOps] = {
    AutomationTriggerType.ONCE: (_norm_once, _next_once, _desc_once),
    AutomationTriggerType.CRON: (_norm_cron, _next_cron, _desc_cron),
    AutomationTriggerType.INTERVAL: (_norm_interval, _next_interval, _desc_interval),
    AutomationTriggerType.WEBHOOK: (_norm_webhook, lambda _c, _a, _t: None, _desc_webhook),
}


def _resolve_trigger(trigger_type: AutomationTriggerType | str) -> tuple[AutomationTriggerType, _TriggerOps]:
    try:
        key = AutomationTriggerType(trigger_type)
    except ValueError:
        raise AutomationSpecError(f"不支持的触发器类型：{trigger_type}") from None
    return key, _TRIGGER_OPS[key]


def normalize_trigger_spec(
    trigger_type: AutomationTriggerType | str,
    trigger_config: dict[str, Any] | None,
    timezone_name: str | None = DEFAULT_TIMEZONE,
    *,
    min_interval_seconds: int = 300,
) -> tuple[AutomationTriggerType, dict[str, Any], str]:
    tz = validate_timezone(timezone_name)
    key, (norm_fn, _next_fn, _desc_fn) = _resolve_trigger(trigger_type)
    return key, norm_fn(dict(trigger_config or {}), tz, min_interval_seconds), tz


def compute_next_run_at(
    trigger_type: AutomationTriggerType | str,
    trigger_config: dict[str, Any],
    timezone_name: str,
    *,
    after_dt: datetime | None = None,
) -> datetime | None:
    _key, (_norm_fn, next_fn, _desc_fn) = _resolve_trigger(trigger_type)
    return to_shanghai_naive(next_fn(trigger_config, _now_in_tz(timezone_name, after_dt), timezone_name))


def describe_trigger_zh(trigger_type: AutomationTriggerType | str, trigger_config: dict[str, Any], timezone_name: str = DEFAULT_TIMEZONE) -> str:
    _key, (_norm_fn, _next_fn, desc_fn) = _resolve_trigger(trigger_type)
    return desc_fn(trigger_config, timezone_name)


def preview_next_fires(
    trigger_type: AutomationTriggerType | str,
    trigger_config: dict[str, Any] | None,
    timezone_name: str | None = DEFAULT_TIMEZONE,
    *,
    count: int = 3,
    min_interval_seconds: int = 300,
    now: datetime | None = None,
) -> tuple[str, list[str]]:
    resolved, normalized, tz = normalize_trigger_spec(trigger_type, trigger_config, timezone_name, min_interval_seconds=min_interval_seconds)
    _norm_fn, next_fn, desc_fn = _TRIGGER_OPS[resolved]
    summary = desc_fn(normalized, tz)
    if resolved == AutomationTriggerType.WEBHOOK:
        return summary, []
    cursor, results = _now_in_tz(tz, now), []
    for _ in range(max(1, min(count, 10))):
        nxt = next_fn(normalized, cursor, tz)
        if nxt is None:
            break
        results.append(nxt.strftime("%Y-%m-%d %H:%M:%S"))
        if resolved == AutomationTriggerType.ONCE:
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
    return "ypwh_..." if len(secret) <= 8 else f"{secret[:5]}...{secret[-4:]}"


def verify_bearer_token(provided_header_value: str | None, expected_hash: str | None) -> bool:
    if not provided_header_value or not expected_hash:
        return False
    token = provided_header_value.strip()
    if token.lower().startswith("bearer "):
        token = token[7:].strip()
    return bool(token) and hmac.compare_digest(hash_webhook_secret(token), expected_hash)


def compute_hmac_signature(raw_body: bytes, secret: str, *, timestamp: str | None = None) -> str:
    payload = f"{timestamp}.".encode("utf-8") + raw_body if timestamp else raw_body
    return f"sha256={hmac.new(secret.encode('utf-8'), payload, hashlib.sha256).hexdigest()}"


def verify_hmac_signature(
    raw_body: bytes,
    secret: str | None,
    provided_signature: str | None,
    *,
    timestamp_header: str | None = None,
    replay_window_seconds: int = 300,
    now_ts: float | None = None,
) -> bool:
    if not secret or not provided_signature or not timestamp_header or not timestamp_header.strip():
        return False
    ts_str = timestamp_header.strip()
    try:
        ts_val = float(ts_str)
    except ValueError:
        return False
    current = now_ts if now_ts is not None else datetime.now(SHANGHAI_TZ).timestamp()
    if abs(current - ts_val) > replay_window_seconds:
        return False
    sig = provided_signature.strip()
    if not sig.startswith("sha256="):
        sig = f"sha256={sig}"
    return hmac.compare_digest(sig.lower(), compute_hmac_signature(raw_body, secret, timestamp=ts_str).lower())


def webhook_payload_type_tag(payload: Any, *, is_raw_text: bool = False) -> str:
    if is_raw_text:
        return "raw"
    for typ, tag in ((bool, "json:boolean"), ((int, float), "json:number"), (str, "json:string"), (list, "json:array"), (dict, "json:object")):
        if isinstance(payload, typ):
            return tag
    return "json:null" if payload is None else "json:other"


def canonicalize_webhook_payload(payload: Any, *, is_raw_text: bool = False) -> str:
    if is_raw_text:
        return f"raw:{payload!s}"
    return f"{webhook_payload_type_tag(payload)}:{json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(',', ':'))}"


def compute_webhook_payload_digest(payload: Any, *, is_raw_text: bool = False) -> str:
    """对完整 Webhook 载荷计算带 v2: 前缀与顶层类型信封的定长 64 字符摘要。"""
    digest = hashlib.sha256(canonicalize_webhook_payload(payload, is_raw_text=is_raw_text).encode("utf-8")).hexdigest()[:_WEBHOOK_PAYLOAD_DIGEST_HASH_LEN]
    return f"{WEBHOOK_PAYLOAD_DIGEST_V2_PREFIX}{digest}"


def format_webhook_payload_excerpt(payload: Any, *, max_bytes: int = MAX_WEBHOOK_EXCERPT_BYTES) -> str:
    raw = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False, indent=2)
    encoded = raw.encode("utf-8")
    if len(encoded) <= max_bytes:
        return raw
    return f"{encoded[:max_bytes].decode('utf-8', errors='ignore')}{WEBHOOK_EXCERPT_TRUNCATED_MARKER}"


def build_automation_tool_preview(tool_name: str, arguments: dict[str, Any]) -> dict[str, str]:
    """为对话内自动化写工具生成人类可读审批卡片预览（绝不含密钥）。"""
    preview: dict[str, str] = {}
    if arguments.get("name"):
        preview["名称"] = str(arguments["name"])[:80]
    if arguments.get("automation_id"):
        preview["自动化 ID"] = str(arguments["automation_id"])[:36]
    if tool_name in {"create_automation", "update_automation"} and arguments.get("trigger_type"):
        try:
            cfg = arguments.get("trigger_config") if isinstance(arguments.get("trigger_config"), dict) else {}
            summary, next_runs = preview_next_fires(str(arguments["trigger_type"]), cfg, str(arguments.get("timezone") or DEFAULT_TIMEZONE), count=1)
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
