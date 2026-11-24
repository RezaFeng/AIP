/** 返回加入（on）或移除了 item 的新集合，用于勾选状态的不可变更新。 */
export function toggled<T>(set: ReadonlySet<T>, item: T, on: boolean): Set<T> {
  const next = new Set(set);
  if (on) next.add(item);
  else next.delete(item);
  return next;
}
