import js from '@eslint/js';
import reactHooks from 'eslint-plugin-react-hooks';
import globals from 'globals';
import tseslint from 'typescript-eslint';
import uiStandardsPlugin from './eslint-rules/ui-standards.js';

export default tseslint.config(
  {
    ignores: [
      'dist',
      'public/file-viewer',
      'eslint-rules',
      'scripts',
      'src/api/schema.generated.ts',
    ],
  },
  {
    files: ['**/*.{ts,tsx}'],
    extends: [js.configs.recommended, ...tseslint.configs.recommended],
    languageOptions: { globals: globals.browser },
    linterOptions: { reportUnusedDisableDirectives: 'error' },
    plugins: {
      'react-hooks': reactHooks,
      nashu: uiStandardsPlugin,
    },
    rules: {
      ...reactHooks.configs.recommended.rules,
      'nashu/no-eslint-disable': 'error',
      'nashu/no-forbidden-tailwind': 'error',
      'no-restricted-imports': [
        'error',
        {
          patterns: [
            {
              group: ['@radix-ui/*', 'radix-ui'],
              message: '项目已迁移至 Base UI（base-nova），请使用 @/components/ui/*',
            },
          ],
          paths: [
            {
              name: 'framer-motion',
              message: '动效请统一从 motion/react 或 @animate-ui/react/* 导入',
            },
          ],
        },
      ],
    },
  },
  // shadcn/ui 上游模板保留的 dark: 与微距圆角由单独覆盖豁免，其余规范（如禁止 transition-all / 原始调色板）继续生效
  {
    files: ['src/components/ui/**/*.{ts,tsx}'],
    rules: {
      'nashu/no-forbidden-tailwind': ['error', { allowDark: true, allowArbitraryRadius: true }],
    },
  },
  {
    files: ['src/**/*.{ts,tsx}'],
    ignores: ['src/components/ui/**'],
    rules: {
      'nashu/no-direct-base-ui': 'error',
    },
  },
  {
    files: ['src/**/*.{ts,tsx}'],
    ignores: ['src/app/App.tsx', 'src/components/ui/tooltip.tsx'],
    rules: {
      'nashu/no-duplicate-tooltip-provider': 'error',
    },
  },
  {
    files: ['src/**/*.{ts,tsx}'],
    ignores: ['src/utils/id.ts'],
    rules: {
      'nashu/no-crypto-random-uuid': 'error',
    },
  },
  {
    files: ['src/**/*.{ts,tsx}'],
    ignores: ['src/utils/clipboard.ts'],
    rules: {
      'nashu/no-navigator-clipboard': 'error',
    },
  },
);
