import { Eye, EyeOff, Wand2 } from 'lucide-react';
import { useState } from 'react';
import type { UseFormRegisterReturn } from 'react-hook-form';
import { CopyActionButton } from '@/components/CopyActionButton';
import { FormField } from '@/components/FieldLabel';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { generateStrongPassword } from '../validation';

interface Props {
  idPrefix: string;
  passwordLabel: string;
  passwordField: UseFormRegisterReturn;
  confirmField: UseFormRegisterReturn;
  /** 当前密码明文，用于复制按钮。 */
  value: string;
  errors: { password?: string; confirm?: string };
  disabled?: boolean;
  /** 随机生成后由表单回填密码与确认密码。 */
  onGenerate: (password: string) => void;
}

/** 密码 + 确认密码：支持随机生成、显隐与一键复制。 */
export function PasswordFields({
  idPrefix,
  passwordLabel,
  passwordField,
  confirmField,
  value,
  errors,
  disabled,
  onGenerate,
}: Props) {
  const [showPassword, setShowPassword] = useState(false);
  const passwordId = `${idPrefix}-password`;
  const confirmId = `${idPrefix}-confirm`;

  const handleGenerate = () => {
    onGenerate(generateStrongPassword());
    setShowPassword(true);
  };

  return (
    <>
      <FormField
        id={passwordId}
        label={passwordLabel}
        error={errors.password}
        action={
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-7 px-2 text-xs text-primary"
            disabled={disabled}
            onClick={handleGenerate}
          >
            <Wand2 className="size-3.5" />
            随机生成
          </Button>
        }
      >
        <div className="flex items-center gap-1.5">
          <div className="relative flex-1">
            <Input
              id={passwordId}
              type={showPassword ? 'text' : 'password'}
              autoComplete="new-password"
              disabled={disabled}
              placeholder="12–72 位，含大小写字母和数字"
              className="pr-9 font-mono"
              aria-invalid={Boolean(errors.password)}
              aria-describedby={errors.password ? `${passwordId}-error` : undefined}
              {...passwordField}
            />
            <button
              type="button"
              aria-label={showPassword ? '隐藏密码' : '显示密码'}
              aria-pressed={showPassword}
              onClick={() => setShowPassword((v) => !v)}
              className="absolute top-1/2 right-2 -translate-y-1/2 cursor-pointer rounded p-1 text-muted-foreground transition-colors hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
            >
              {showPassword ? <EyeOff className="size-4" /> : <Eye className="size-4" />}
            </button>
          </div>
          {value && <CopyActionButton text={value} label={`复制${passwordLabel}`} />}
        </div>
      </FormField>

      <FormField id={confirmId} label={`确认${passwordLabel}`} error={errors.confirm}>
        <Input
          id={confirmId}
          type={showPassword ? 'text' : 'password'}
          autoComplete="new-password"
          disabled={disabled}
          placeholder={`再次输入${passwordLabel}`}
          className="font-mono"
          aria-invalid={Boolean(errors.confirm)}
          aria-describedby={errors.confirm ? `${confirmId}-error` : undefined}
          {...confirmField}
        />
      </FormField>
    </>
  );
}
