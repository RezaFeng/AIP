/** 轻量运行态省略号指示：使用静态弱化三点，避免在云桌面与低配机上产生常驻 60fps JS 动画循环。 */
export function LoadingDots() {
  return (
    <span className="inline-flex items-center gap-[2px] opacity-75" aria-hidden>
      <i className="size-1 rounded-full bg-current opacity-50" />
      <i className="size-1 rounded-full bg-current opacity-75" />
      <i className="size-1 rounded-full bg-current" />
    </span>
  );
}
