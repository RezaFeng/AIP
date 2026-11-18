import { Switch } from 'antd';
import styles from './Connectors.module.css';

interface Props {
  label: string;
  checked: boolean;
  loading?: boolean;
  disabled?: boolean;
  onChange: (checked: boolean) => void;
}

/** 工具行内的开关：文字标签在左（需审批、启用）。 */
export function LabeledSwitch({ label, checked, loading, disabled, onChange }: Props) {
  return (
    <label className={styles.switchLabel}>
      {label}
      <Switch
        size="small"
        checked={checked}
        loading={loading}
        disabled={disabled}
        onChange={onChange}
      />
    </label>
  );
}
