import { request } from "@/lib/api";

export type PlatformWindow = "24h" | "7d";
export const platformWindows = [
  { value: "24h", label: "最近 24 小时" },
  { value: "7d", label: "最近 7 天" },
];

export type PlatformRunPage = {
  window_started_at: string;
  window_ended_at: string;
  through: number;
  page_size: number;
  size: number;
  page: number;
  total: number;
  totals: { runs: number; successes: number; eligible: number; reported_tokens: number | null };
  items: { id: string; state: string; created_at?: string; create_time: string; owned: boolean }[];
};

export async function listPlatformRuns(window: PlatformWindow, size: number, page = 1, state?: string, through?: number): Promise<PlatformRunPage> {
  const query = new URLSearchParams({ window, page_size: String(size), page: String(page) });
  if (state) query.set("state", state);
  if (through) query.set("through", String(through));
  const data = await request<PlatformRunPage>("/platform/runs?" + query);
  return {
    ...data,
    size: data.page_size,
    items: data.items.map((item) => ({ ...item, create_time: item.created_at ?? item.create_time ?? "" })),
  };
}
