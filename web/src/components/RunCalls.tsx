import { useEffect, useState } from "react";
import { Tooltip } from "antd";
import { CheckCircle2, CircleDashed, CircleHelp, ListChecks, PlugZap, Puzzle, Wrench, XCircle } from "lucide-react";
import type { RunCall } from "@/lib/api";
import { elapsedLabel, serverTime } from "@/lib/chat-format";

const kinds = {
  mcp: { label: "MCP", Icon: PlugZap },
  skill: { label: "Skill", Icon: Puzzle },
  tool: { label: "Tool", Icon: Wrench },
  plan: { label: "规划", Icon: ListChecks },
};

const states = {
  running: { label: "执行中", Icon: CircleDashed },
  succeeded: { label: "成功", Icon: CheckCircle2 },
  failed: { label: "失败", Icon: XCircle },
  interrupted: { label: "结果未确认", Icon: CircleHelp },
};

let sharedNow = Date.now();
let sharedTimer: number | undefined;
const clockListeners = new Set<() => void>();

function subscribeClock(listener: () => void): () => void {
  clockListeners.add(listener);
  if (sharedTimer === undefined) {
    sharedNow = Date.now();
    sharedTimer = window.setInterval(() => {
      sharedNow = Date.now();
      clockListeners.forEach(fn => fn());
    }, 1000);
  }
  return () => {
    clockListeners.delete(listener);
    if (clockListeners.size === 0 && sharedTimer !== undefined) {
      window.clearInterval(sharedTimer);
      sharedTimer = undefined;
    }
  };
}

function useSharedSecondClock(enabled: boolean): number {
  const [now, setNow] = useState(sharedNow);
  useEffect(() => {
    if (!enabled) return;
    setNow(Date.now());
    return subscribeClock(() => setNow(sharedNow));
  }, [enabled]);
  return now;
}

export function RunCallRow({ call, startedAtMs }: { call: RunCall; startedAtMs?: number }) {
  const startMs = startedAtMs ?? (call.started_at ? serverTime(call.started_at) : Number.NaN);
  const running = call.status === "running" && Number.isFinite(startMs);
  const now = useSharedSecondClock(running);
  const elapsed = call.elapsed_ms ?? (running ? Math.max(0, now - startMs) : null);
  const { label, Icon } = kinds[call.kind] || kinds.tool;
  const state = states[call.status] || states.interrupted;

  return (
    <div className={`run-call${call.status === "failed" ? " run-call-has-failure" : ""}`} data-call-id={call.call_id}>
      <Icon className="run-call-kind-icon" size={14} aria-hidden="true" />
      <span className="run-call-kind">{label}</span>
      <span className="run-call-name">{call.name}</span>
      <span className="run-call-duration">{elapsed !== null && Number.isFinite(elapsed) ? elapsedLabel(elapsed) : "耗时未知"}</span>
      <Tooltip title={call.status === "interrupted" ? "未收到调用完成事件，无法确认执行结果" : undefined}>
        <span className={`run-call-result run-call-${call.status}`}>
          <state.Icon size={13} aria-hidden="true" />
          {state.label}
        </span>
      </Tooltip>
      {(call.status === "failed" || call.status === "interrupted") && (
        <details className="run-call-details">
          <summary>{call.status === "failed" ? "查看失败原因" : "查看中断说明"}</summary>
          <div className="run-call-explanation">
            <p>
              {call.status === "failed"
                ? call.failure_reason || "本次调用失败，历史记录未保存具体原因。"
                : "未收到调用结束事件，无法确认执行结果。如涉及外部写入，请先核实结果再重新提交。"}
            </p>
            {call.status === "failed" && call.failure_code && (
              <span className="run-call-error-code">错误码：{call.failure_code}</span>
            )}
          </div>
        </details>
      )}
    </div>
  );
}

export default function RunCalls({ calls }: { calls: RunCall[] }) {
  if (!calls.length) return null;
  return (
    <section className="run-calls" aria-label="本轮调用">
      <ul className="run-calls-list">
        {calls.map(call => (
          <li key={call.call_id}>
            <RunCallRow call={call} />
          </li>
        ))}
      </ul>
    </section>
  );
}
