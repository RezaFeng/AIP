import { Popover } from 'antd';
import { memo } from 'react';
import { answerOf, type Turn } from './reply';
import styles from './TurnNav.module.css';

interface Props {
  turns: Turn[];
  /** 视口中当前所在的轮次。 */
  current: number;
  onJump: (turn: Turn) => void;
}

/** 提问与回答摘要（去掉 Markdown 标记后的前一段文字）。 */
function Preview({ turn }: { turn: Turn }) {
  const summary = answerOf(turn.reply)
    .slice(0, 400)
    .replace(/[#>*`|_~-]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, 80);
  return (
    <div className={styles.preview}>
      <p className={styles.question}>{turn.question.content}</p>
      {summary && <p className={styles.answer}>{summary}</p>}
    </div>
  );
}

/** 对话右侧的提问锚点：每轮提问一条短线，悬停预览提问与回答摘要，点击跳转。 */
export const TurnNav = memo(function TurnNav({ turns, current, onJump }: Props) {
  if (turns.length < 2) return null;
  return (
    <nav className={styles.nav} aria-label="提问导航">
      {turns.map((turn, index) => (
        <Popover
          key={turn.runId}
          placement="left"
          arrow={false}
          mouseEnterDelay={0.1}
          classNames={{ container: styles.popup }}
          // 悬停时才生成预览，流式输出时不必每个字都重算所有摘要
          content={() => <Preview turn={turn} />}
        >
          <button
            type="button"
            className={styles.mark}
            data-current={index === current}
            aria-label={`跳转到第 ${index + 1} 轮提问`}
            onClick={() => onJump(turn)}
          />
        </Popover>
      ))}
    </nav>
  );
});
