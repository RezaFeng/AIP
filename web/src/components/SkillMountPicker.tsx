import { useEffect, useState } from "react";
import { Select } from "antd";
import { listSkills, type Skill } from "@/lib/api";

type Props = {
  value: number[];
  onChange: (ids: number[]) => void;
  disabled?: boolean;
};

export default function SkillMountPicker({ value, onChange, disabled }: Props) {
  const [options, setOptions] = useState<Skill[]>([]);
  const [labels, setLabels] = useState<Record<number, string>>({});
  const [loading, setLoading] = useState(false);

  async function search(q = "") {
    setLoading(true);
    try {
      const items = (await listSkills({ q, limit: 20 })).filter(item => item.enabled && item.current_version >= 1);
      setOptions(items);
      setLabels(current => {
        const next = { ...current };
        for (const item of items) next[item.id] = item.name;
        return next;
      });
    } finally {
      setLoading(false);
    }
  }

  useEffect(() => {
    void search();
  }, []);

  const optionMap = new Map(options.map(item => [item.id, item]));
  const mergedOptions = [
    ...options.map(item => ({ value: item.id, label: item.name, title: item.description })),
    ...value
      .filter(id => !optionMap.has(id))
      .map(id => ({ value: id, label: labels[id] || `Skill #${id}`, title: labels[id] || "" })),
  ];

  return (
    <Select
      mode="multiple"
      size="small"
      showSearch
      allowClear
      filterOption={false}
      popupMatchSelectWidth={false}
      aria-label="临时挂载 Skill"
      placeholder="临时挂载 Skill"
      loading={loading}
      disabled={disabled}
      value={value}
      maxTagCount="responsive"
      style={{ minWidth: 168, maxWidth: 320 }}
      onSearch={text => void search(text)}
      onChange={ids => onChange(ids)}
      options={mergedOptions}
    />
  );
}
