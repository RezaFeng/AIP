/** 全局动态氛围背景（方案 A2：晨曦暖白 × 晴空浅蓝），通过纯 GPU transform 缓动漂移。 */
export function AmbientBackdrop() {
  return (
    <div
      aria-hidden="true"
      data-slot="ambient-backdrop"
      className="pointer-events-none absolute inset-0 z-0 overflow-hidden select-none"
    >
      <span className="nw-ambient-blob nw-ambient-blob-warm" />
      <span className="nw-ambient-blob nw-ambient-blob-sky" />
      <span className="nw-ambient-blob nw-ambient-blob-mist" />
    </div>
  );
}
