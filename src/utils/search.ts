/** 列表搜索：关键词（忽略首尾空格与大小写）出现在任一字段中即匹配，关键词为空时全部匹配。 */
export function matchesKeyword(keyword: string, ...fields: (string | null | undefined)[]) {
  const needle = keyword.trim().toLowerCase();
  return !needle || fields.some((field) => field?.toLowerCase().includes(needle));
}
