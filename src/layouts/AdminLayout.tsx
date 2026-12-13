import { adminNav } from './navigation';
import { Shell } from './Shell';

export function AdminLayout() {
  return <Shell items={adminNav} navWidth={208} switchTo={{ label: '返回工作台', path: '/' }} />;
}
