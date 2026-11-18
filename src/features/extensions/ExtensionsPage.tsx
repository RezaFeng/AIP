import { Empty } from 'antd';
import { Navigate, useParams } from 'react-router';
import { ConnectorsTab } from './connectors/ConnectorsTab';
import { ExtensionsHeader, extensionTabs } from './ExtensionsLayout';
import page from '@/styles/page.module.css';
import styles from './Extensions.module.css';

/** 拓展·技能：工作台模板 / AI员工 / 技能 / 连接器，按交付顺序逐个实现。 */
export function ExtensionsPage() {
  const { tab } = useParams();
  const active = extensionTabs.find((t) => t.key === tab);
  if (!active) return <Navigate to="/extensions/connectors" replace />;
  if (active.key === 'connectors') return <ConnectorsTab />;
  return (
    <div className={page.page}>
      <ExtensionsHeader tab={active.key} />
      <Empty className={styles.pending} description={`${active.label} · 开发中`} />
    </div>
  );
}
