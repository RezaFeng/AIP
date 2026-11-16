import {
  File,
  FileCode,
  FileImage,
  FileSpreadsheet,
  FileText,
  Globe,
  Presentation,
  type LucideIcon,
} from 'lucide-react';

interface FileType {
  label: string;
  icon: LucideIcon;
  color: string;
}

const types: [RegExp, FileType][] = [
  [/\.docx?$/i, { label: 'Word', icon: FileText, color: '#2264e5' }],
  [/\.pdf$/i, { label: 'PDF', icon: FileText, color: '#d4380d' }],
  [/\.(xlsx?|csv)$/i, { label: '表格', icon: FileSpreadsheet, color: '#0f8a5f' }],
  [/\.pptx?$/i, { label: '演示文稿', icon: Presentation, color: '#c2410c' }],
  [/\.html?$/i, { label: '网页', icon: Globe, color: '#7050d8' }],
  [/\.(png|jpe?g|gif|webp|svg)$/i, { label: '图片', icon: FileImage, color: '#047e94' }],
  [/\.(md|json|ya?ml)$/i, { label: '文本', icon: FileCode, color: '#56667d' }],
  [/\.txt$/i, { label: '文本', icon: FileText, color: '#56667d' }],
];

const fallback: FileType = { label: '文件', icon: File, color: '#65758c' };

export const fileType = (name: string) =>
  types.find(([pattern]) => pattern.test(name))?.[1] ?? fallback;

export function FileTypeIcon({ name, size = 16 }: { name: string; size?: number }) {
  const { icon: Icon, color } = fileType(name);
  return <Icon size={size} color={color} strokeWidth={1.8} aria-hidden />;
}

export function formatBytes(bytes: number) {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / 1024 / 1024).toFixed(1)} MB`;
}
