import { request, type Page } from './client';
import type { components } from './schema.generated';

export type SpaceListItem = components['schemas']['SpaceOut'];

export const spaceListKey = (archived = false) => ['spaces', archived] as const;

export const fetchSpaceList = (archived = false, signal?: AbortSignal) =>
  request<Page<SpaceListItem>>(`/spaces?archived=${archived}&page=1&page_size=100`, {
    signal,
  }).then((page) => page.items);
