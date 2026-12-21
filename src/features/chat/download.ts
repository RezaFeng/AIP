import { artifactApi, type FileRef } from '@/api/chat';

/** 把内存中的数据交给浏览器保存为文件。 */
export function saveBlob(blob: Blob, filename: string) {
  const url = URL.createObjectURL(blob);
  Object.assign(document.createElement('a'), { href: url, download: filename }).click();
  URL.revokeObjectURL(url);
}

/** 下载需要鉴权，先取回 blob 再交给浏览器保存。 */
export async function downloadFile(file: Pick<FileRef, 'artifact_id' | 'filename'>) {
  saveBlob(await artifactApi.download(file.artifact_id), file.filename);
}
