import { artifactApi, type FileRef } from '@/api/chat';

/** 下载需要鉴权，先取回 blob 再交给浏览器保存。 */
export async function downloadFile(file: FileRef) {
  const url = URL.createObjectURL(await artifactApi.download(file.artifact_id));
  const link = Object.assign(document.createElement('a'), { href: url, download: file.filename });
  link.click();
  URL.revokeObjectURL(url);
}
