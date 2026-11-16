import { Tag } from 'antd';
import { adminNav } from './navigation';
import { Shell } from './Shell';

export function AdminLayout() {
  return (
    <Shell
      items={adminNav}
      navWidth={208}
      badge={
        <Tag color="blue" variant="filled">
          管理控制台
        </Tag>
      }
      switchTo={{ label: '返回工作台', path: '/' }}
    />
  );
}
