import { lazy } from 'react';

const loadSpaceList = () =>
  import('@/features/spaces/SpaceList').then((m) => ({ default: m.SpaceList }));
const loadSpaceView = () =>
  import('@/features/spaces/SpaceView').then((m) => ({ default: m.SpaceView }));

export const SpaceList = lazy(loadSpaceList);
export const SpaceView = lazy(loadSpaceView);

let preloaded = false;

/** 提前预热协作群侧栏与主视图分包，避免从个人对话切换至协作时出现白屏闪烁。 */
export function preloadSpaces() {
  if (preloaded) return;
  preloaded = true;
  void loadSpaceList();
  void loadSpaceView();
}
