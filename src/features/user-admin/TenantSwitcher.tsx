import { Building2, ChevronDown, Lock } from 'lucide-react';
import type { Tenant } from '@/api/tenants';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useMyTenants, useSwitchTenant } from '@/features/auth/useCurrentUser';

/** 页头当前单位标识；账号属于多个单位时可在此原地切换。 */
export function TenantSwitcher({ tenant }: { tenant?: Tenant }) {
  const { data: tenants = [] } = useMyTenants();
  const switchTenant = useSwitchTenant();
  const active = tenants.find((item) => item.is_active) ?? tenants[0];
  const name = tenant?.name ?? active?.tenant_name;
  if (!name) return null;

  const readonly = tenant?.org_sync_mode === 'external_readonly';

  return (
    <span className="flex flex-wrap items-center gap-2 align-middle">
      {tenants.length > 1 ? (
        <DropdownMenu>
          <DropdownMenuTrigger
            render={
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={switchTenant.isPending}
                aria-label={`当前单位：${name}，点击切换`}
              />
            }
          >
            <Building2 />
            {name}
            <ChevronDown />
          </DropdownMenuTrigger>
          <DropdownMenuContent align="start" className="min-w-48">
            <DropdownMenuRadioGroup
              value={String(active?.tenant_id ?? '')}
              onValueChange={(value) => {
                const target = tenants.find((item) => String(item.tenant_id) === value);
                if (target && !target.is_active) {
                  switchTenant.mutate({
                    tenantId: target.tenant_id,
                    tenantName: target.tenant_name,
                  });
                }
              }}
            >
              {tenants.map((item) => (
                <DropdownMenuRadioItem
                  key={item.tenant_id}
                  value={String(item.tenant_id)}
                  closeOnClick
                >
                  {item.tenant_name}
                </DropdownMenuRadioItem>
              ))}
            </DropdownMenuRadioGroup>
          </DropdownMenuContent>
        </DropdownMenu>
      ) : (
        <Badge variant="outline" className="h-8 gap-1.5 px-3 text-sm font-normal">
          <Building2 />
          {name}
        </Badge>
      )}
      {readonly && (
        <Badge variant="outline" className="gap-1 font-normal text-muted-foreground">
          <Lock />
          外部目录只读
        </Badge>
      )}
    </span>
  );
}
