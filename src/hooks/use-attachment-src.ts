'use client';

import { useAuiState } from '@assistant-ui/react';
import { useEffect, useState } from 'react';
import { useShallow } from 'zustand/react/shallow';

const useFileSrc = (file: File | undefined) => {
  const [entry, setEntry] = useState<{ file: File; url: string } | undefined>(undefined);

  useEffect(() => {
    if (!file) return;
    let active = true;
    const objectUrl = URL.createObjectURL(file);
    queueMicrotask(() => {
      if (active) setEntry({ file, url: objectUrl });
    });

    return () => {
      active = false;
      URL.revokeObjectURL(objectUrl);
    };
  }, [file]);

  return entry !== undefined && entry.file === file ? entry.url : undefined;
};

export const useAttachmentSrc = () => {
  const { file, src } = useAuiState(
    useShallow((s): { file?: File; src?: string } => {
      if (s.attachment.type !== 'image') return {};
      if (s.attachment.file) return { file: s.attachment.file };
      const image = s.attachment.content?.filter((c) => c.type === 'image')[0]?.image;
      if (!image) return {};
      return { src: image };
    }),
  );

  return useFileSrc(file) ?? src;
};
