import styles from './LoadingDots.module.css';

/** 三个圆点依次起伏，形成从左到右的波动，表示“仍在进行”。 */
export function LoadingDots() {
  return (
    <span className={styles.dots} aria-hidden>
      <i />
      <i />
      <i />
    </span>
  );
}
