import { useEffect, useState } from "react";
import { Alert, Button, Checkbox, Input, Radio, Space } from "antd";
import type { AskUserAnswer, InterruptDecision, RunInterrupt } from "@/lib/api";
import { serverTime } from "@/lib/chat-format";

const formatDeadline = (value: string) => {
  const ts = serverTime(value);
  return Number.isFinite(ts) ? new Date(ts).toLocaleString("zh-CN") : value;
};

export default function UserQuestionCard({
  interrupt,
  busy,
  onSubmit,
}: {
  interrupt: RunInterrupt;
  busy: boolean;
  onSubmit: (payload: { decision: InterruptDecision; answer?: AskUserAnswer }) => Promise<void>;
}) {
  const question = interrupt.payload.question;
  const savedAnswer = interrupt.resolution?.answer;
  const [selected, setSelected] = useState<string[]>([]);
  const [customText, setCustomText] = useState("");
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    setSelected([]);
    setCustomText("");
    setError(null);
  }, [interrupt.id]);

  if (!question) {
    return (
      <div className="run-interrupt">
        <Alert type="warning" showIcon message="提问载荷缺失" />
      </div>
    );
  }

  if (interrupt.state !== "pending") {
    return (
      <div className="run-interrupt run-question">
        <p className="run-question-title">{question.question}</p>
        <div className="run-question-submitted">
          {savedAnswer?.selected?.length ? <p>已选：{savedAnswer.selected.join("、")}</p> : null}
          {savedAnswer?.custom_text ? <p>补充：{savedAnswer.custom_text}</p> : null}
          {!savedAnswer && <p>{interrupt.state === "expired" ? "已过期" : "已结束"}</p>}
        </div>
      </div>
    );
  }

  function submitAnswer() {
    const trimmed = customText.trim();
    if (!selected.length && !trimmed) {
      setError("请选择至少一项或输入补充内容");
      return;
    }
    setError(null);
    void onSubmit({
      decision: "answer",
      answer: {
        selected,
        ...(trimmed ? { custom_text: trimmed } : {}),
      },
    });
  }

  return (
    <div className="run-interrupt run-question">
      <p className="run-question-title">{question.question}</p>
      {error && <Alert type="warning" showIcon message={error} />}
      <div className="run-question-options">
        {question.allow_multiple ? (
          <Checkbox.Group
            disabled={busy}
            value={selected}
            onChange={values => {
              setSelected(values.map(String));
              setError(null);
            }}
          >
            <Space direction="vertical" size="small">
              {question.options.map(option => (
                <Checkbox key={option.label} value={option.label}>
                  <span className="run-question-option-label">{option.label}</span>
                  {option.description && <span className="run-question-option-desc">{option.description}</span>}
                </Checkbox>
              ))}
            </Space>
          </Checkbox.Group>
        ) : (
          <Radio.Group
            disabled={busy}
            value={selected[0] ?? null}
            onChange={event => {
              setSelected([String(event.target.value)]);
              setError(null);
            }}
          >
            <Space direction="vertical" size="small">
              {question.options.map(option => (
                <Radio key={option.label} value={option.label}>
                  <span className="run-question-option-label">{option.label}</span>
                  {option.description && <span className="run-question-option-desc">{option.description}</span>}
                </Radio>
              ))}
            </Space>
          </Radio.Group>
        )}
      </div>
      {question.allow_custom !== false && (
        <Input
          disabled={busy}
          maxLength={2000}
          placeholder={question.custom_placeholder || "补充说明（可选）"}
          value={customText}
          onChange={event => {
            setCustomText(event.target.value);
            setError(null);
          }}
        />
      )}
      {interrupt.expires_at && <p className="run-interrupt-expiry">截止：{formatDeadline(interrupt.expires_at)}</p>}
      <Space wrap>
        <Button type="primary" size="small" loading={busy} onClick={submitAnswer}>
          提交回答
        </Button>
        <Button size="small" danger disabled={busy} onClick={() => void onSubmit({ decision: "stop" })}>
          停止任务
        </Button>
      </Space>
    </div>
  );
}
