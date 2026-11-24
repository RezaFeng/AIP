import { BookOpen, Boxes, PanelsTopLeft, Users, Workflow } from 'lucide-react';
import type { ComponentType } from 'react';
import { Blocks } from '@/components/animate-ui/icons/blocks';
import { MessageSquare } from '@/components/animate-ui/icons/message-square';

export interface NavItem {
  path: string;
  label: string;
  icon: ComponentType<{ size?: number; className?: string }>;
  /** 页面带可收起的会话列表栏：当前页的菜单项上显示收起 / 展开按钮。 */
  hasConversations?: boolean;
}

export const appNav: NavItem[] = [
  { path: '/workbench', label: '工作台', icon: PanelsTopLeft },
  { path: '/chat', label: '对话', icon: MessageSquare, hasConversations: true },
  { path: '/automation', label: '自动任务', icon: Workflow },
  { path: '/extensions', label: '拓展·技能', icon: Blocks },
  { path: '/knowledge', label: '知识空间', icon: BookOpen },
];

export const adminNav: NavItem[] = [
  { path: '/admin/models', label: '模型管理', icon: Boxes },
  { path: '/admin/users', label: '用户管理', icon: Users },
];
