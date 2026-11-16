import { File, FileImage, FileSpreadsheet, FileText, Globe, Presentation } from 'lucide-react';

const icons: [RegExp, typeof File, string][] = [
  [/\.(docx?|txt|md)$/i, FileText, '#2264e5'],
  [/\.pdf$/i, FileText, '#d4380d'],
  [/\.(xlsx?|csv)$/i, FileSpreadsheet, '#047e94'],
  [/\.(pptx?)$/i, Presentation, '#c2410c'],
  [/\.html?$/i, Globe, '#2264e5'],
  [/\.(png|jpe?g|gif|webp)$/i, FileImage, '#047e94'],
];

export function FileIcon({ name, size = 16 }: { name: string; size?: number }) {
  const [, Icon, color] = icons.find(([pattern]) => pattern.test(name)) ?? [null, File, '#65758c'];
  return <Icon size={size} color={color} />;
}
