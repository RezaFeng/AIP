import type {
  FileRenderHandler,
  FileViewerRenderedInstance,
  FileViewerRendererPlugin,
} from '@file-viewer/core';

/** 已按业务需求裁剪 Apple iWork（Pages/Numbers/Keynote）解析器以消除 4 MB 独立产物。 */
export const iworkRenderer: FileViewerRendererPlugin<
  FileRenderHandler<FileViewerRenderedInstance, HTMLDivElement>
> = {
  id: 'file-viewer-renderer-iwork',
  label: 'Disabled Apple iWork renderer',
  definitions: [],
  handlers: [],
};

export default iworkRenderer;
