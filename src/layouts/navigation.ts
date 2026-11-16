import {
  BookOpen,
  Blocks,
  Boxes,
  MessagesSquare,
  PanelsTopLeft,
  Users,
  Workflow,
  type LucideIcon,
} from 'lucide-react';

export interface NavItem {
  path: string;
  label: string;
  icon: LucideIcon;
}

export const appNav: NavItem[] = [
  { path: '/workbench', label: '工作台', icon: PanelsTopLeft },
  { path: '/chat', label: '对话', icon: MessagesSquare },
  { path: '/automation', label: '自动任务', icon: Workflow },
  { path: '/extensions', label: '拓展·技能', icon: Blocks },
  { path: '/knowledge', label: '知识空间', icon: BookOpen },
];

export const adminNav: NavItem[] = [
  { path: '/admin/models', label: '模型管理', icon: Boxes },
  { path: '/admin/users', label: '用户管理', icon: Users },
];
