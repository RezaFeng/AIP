import { Ellipsis, KeyRound, Power, UserMinus, Users } from 'lucide-react';
import { tenantApi, type TenantMember } from '@/api/tenants';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { MemberAvatar } from '@/components/EntityAvatar';
import { InfoPanel } from '@/components/InfoPanel';
import { ResponsiveTable, type ResponsiveColumn } from '@/components/ResponsiveTable';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useAction } from '@/hooks/useAction';
import { formatTime } from '@/utils/format';
import {
  MEMBER_STATUS_LABELS,
  memberDisplayLabel,
  primaryAffiliation,
  type ResolvedMemberRole,
} from '../constants';
import { useRefreshUserAdmin } from '../queries';
import { STATUS_BADGE_CLASSES } from '../validation';

interface Props {
  members: TenantMember[];
  total: number;
  page: number;
  pageSize: number;
  loading: boolean;
  hasFilters: boolean;
  currentUserId?: number;
  /** 成员 ID → 生效角色；无权读取角色数据时为空。 */
  rolesByUser?: Map<number, ResolvedMemberRole[]>;
  /** 是否拥有成员管理权限。 */
  editable: boolean;
  isPlatformAdmin: boolean;
  onPageChange: (page: number, pageSize: number) => void;
  onResetFilters: () => void;
  onEdit: (member: TenantMember) => void;
  onResetPassword: (member: TenantMember) => void;
}

export function TenantMemberTable({
  members,
  total,
  page,
  pageSize,
  loading,
  hasFilters,
  currentUserId,
  rolesByUser,
  editable,
  isPlatformAdmin,
  onPageChange,
  onResetFilters,
  onEdit,
  onResetPassword,
}: Props) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh(false));

  const toggleStatus = (member: TenantMember) => {
    const label = memberDisplayLabel(member);
    if (member.member_status === 'suspended') {
      void run(() => tenantApi.updateMember(member, { member_status: 'active' }), '成员已恢复');
      return;
    }
    void confirmDialog({
      title: `停用 ${label}？`,
      description: '停用后，该成员在当前单位的登录状态将被撤销，无法继续使用本单位的资源。',
      confirmText: '停用',
      destructive: true,
      onConfirm: () =>
        run(() => tenantApi.updateMember(member, { member_status: 'suspended' }), '成员已停用'),
    });
  };

  const removeMember = (member: TenantMember) => {
    void confirmDialog({
      title: `将 ${memberDisplayLabel(member)} 移出当前单位？`,
      description: (
        <div className="flex flex-col gap-3">
          <p>移出后，该成员在本单位的组织归属与角色授权将被清除，账号本身不受影响。</p>
          <InfoPanel
            items={[
              { label: '用户名', value: member.username ?? '—' },
              { label: '工号', value: member.employee_no || '—' },
            ]}
          />
        </div>
      ),
      confirmText: '移出',
      destructive: true,
      onConfirm: () => run(() => tenantApi.removeMember(member), '成员已移出当前单位'),
    });
  };

  const columns: ResponsiveColumn<TenantMember>[] = [
    {
      key: 'member',
      title: '成员',
      render: (_, member) => (
        <MemberIdentity member={member} isSelf={member.user_id === currentUserId} />
      ),
    },
    {
      key: 'employee_no',
      title: '工号',
      className: 'text-sm',
      render: (_, member) => <EmployeeNo value={member.employee_no} />,
    },
    {
      key: 'org',
      title: '归属组织',
      render: (_, member) => <MemberOrgCell member={member} />,
    },
    {
      key: 'roles',
      title: '单位角色',
      render: (_, member) => <MemberRoleBadges roles={rolesByUser?.get(member.user_id)} />,
    },
    {
      key: 'status',
      title: '状态',
      render: (_, member) => <MemberStatusBadge status={member.member_status} />,
    },
    {
      key: 'joined_at',
      title: '加入时间',
      className: 'text-sm text-muted-foreground',
      render: (_, member) => formatTime(member.joined_at),
    },
    ...(editable
      ? [
          {
            key: 'actions',
            title: '操作',
            width: 124,
            className: 'text-right',
            render: (_: unknown, member: TenantMember) => {
              const isSelf = member.user_id === currentUserId;
              const suspended = member.member_status === 'suspended';
              return (
                <div className="flex items-center justify-end gap-1">
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    disabled={pending}
                    onClick={() => onEdit(member)}
                  >
                    编辑
                  </Button>
                  <DropdownMenu>
                    <DropdownMenuTrigger
                      render={
                        <Button
                          type="button"
                          variant="ghost"
                          size="icon-sm"
                          disabled={pending}
                          aria-label={`更多操作：${memberDisplayLabel(member)}`}
                        />
                      }
                    >
                      <Ellipsis className="size-4" />
                    </DropdownMenuTrigger>
                    <DropdownMenuContent align="end">
                      <DropdownMenuItem
                        disabled={isSelf && !suspended}
                        onClick={() => toggleStatus(member)}
                      >
                        <Power className="size-4" />
                        {suspended ? '恢复成员' : '停用成员'}
                      </DropdownMenuItem>
                      {isPlatformAdmin && (
                        <DropdownMenuItem onClick={() => onResetPassword(member)}>
                          <KeyRound className="size-4" />
                          重置密码
                        </DropdownMenuItem>
                      )}
                      <DropdownMenuSeparator />
                      <DropdownMenuItem
                        variant="destructive"
                        disabled={isSelf}
                        onClick={() => removeMember(member)}
                      >
                        <UserMinus className="size-4" />
                        移出当前单位
                      </DropdownMenuItem>
                    </DropdownMenuContent>
                  </DropdownMenu>
                </div>
              );
            },
          } satisfies ResponsiveColumn<TenantMember>,
        ]
      : []),
  ];

  return (
    <ResponsiveTable
      columns={columns}
      dataSource={members}
      rowKey="id"
      loading={loading}
      summary={`共 ${total} 位成员`}
      pagination={{
        current: page,
        pageSize,
        total,
        onChange: onPageChange,
        showSizeChanger: true,
      }}
      emptyState={
        <EmptyState
          compact
          icon={<Users className="size-6" />}
          title={hasFilters ? '没有匹配的成员' : '暂无成员'}
          action={
            hasFilters ? (
              <Button type="button" variant="outline" size="sm" onClick={onResetFilters}>
                重置筛选
              </Button>
            ) : undefined
          }
        />
      }
    />
  );
}

function MemberIdentity({ member, isSelf }: { member: TenantMember; isSelf: boolean }) {
  const label = memberDisplayLabel(member);
  return (
    <div className="flex items-center gap-3">
      <MemberAvatar name={label} kind="human" size="sm" />
      <div className="min-w-0">
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="truncate text-sm font-medium text-foreground">{label}</span>
          {isSelf && (
            <Badge variant="secondary" className="font-normal">
              当前账号
            </Badge>
          )}
        </div>
        {member.username && (
          <div className="truncate font-mono text-xs text-muted-foreground">@{member.username}</div>
        )}
      </div>
    </div>
  );
}

function EmployeeNo({ value }: { value?: string | null }) {
  return value ? (
    <span className="font-mono text-xs">{value}</span>
  ) : (
    <span className="text-muted-foreground">—</span>
  );
}

function MemberOrgCell({ member }: { member: TenantMember }) {
  const primary = primaryAffiliation(member);
  if (!primary) return <span className="text-muted-foreground">—</span>;
  const others = (member.affiliations ?? []).filter((aff) => aff.id !== primary.id);

  return (
    <div className="flex flex-wrap items-center gap-1.5">
      <div className="min-w-0">
        <div className="truncate text-sm text-foreground">{primary.org_name}</div>
        {primary.position_title && (
          <div className="truncate text-xs text-muted-foreground">{primary.position_title}</div>
        )}
      </div>
      {others.length > 0 && (
        <Tooltip>
          <TooltipTrigger
            render={<Badge variant="outline" className="font-normal text-muted-foreground" />}
          >
            +{others.length} 兼职
          </TooltipTrigger>
          <TooltipContent className="flex-col items-start">
            {others.map((aff) => (
              <span key={aff.id}>
                {aff.org_name}
                {aff.position_title ? `（${aff.position_title}）` : ''}
              </span>
            ))}
          </TooltipContent>
        </Tooltip>
      )}
    </div>
  );
}

const MAX_ROLE_BADGES = 2;

function MemberRoleBadges({ roles }: { roles?: ResolvedMemberRole[] }) {
  if (!roles || roles.length === 0) return <span className="text-muted-foreground">—</span>;
  const unique = [...new Map(roles.map((item) => [item.role.id, item])).values()];
  const shown = unique.slice(0, MAX_ROLE_BADGES);
  const rest = unique.length - shown.length;

  return (
    <div className="flex flex-wrap items-center gap-1">
      {shown.map((item) => (
        <Tooltip key={item.role.id}>
          <TooltipTrigger render={<Badge variant="outline" className="font-normal" />}>
            {item.role.name}
          </TooltipTrigger>
          <TooltipContent>
            {item.source === 'direct' ? '直接授权' : `继承自「${item.viaOrgName}」`}，范围：
            {item.scopeName}
          </TooltipContent>
        </Tooltip>
      ))}
      {rest > 0 && (
        <Badge variant="outline" className="font-normal text-muted-foreground">
          +{rest}
        </Badge>
      )}
    </div>
  );
}

function MemberStatusBadge({ status }: { status: TenantMember['member_status'] }) {
  return (
    <Badge
      variant="outline"
      className={status === 'active' ? STATUS_BADGE_CLASSES.active : STATUS_BADGE_CLASSES.disabled}
    >
      {MEMBER_STATUS_LABELS[status]}
    </Badge>
  );
}
