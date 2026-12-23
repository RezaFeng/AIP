import js from '@eslint/js';
import reactHooks from 'eslint-plugin-react-hooks';
import globals from 'globals';
import tseslint from 'typescript-eslint';
import uiStandardsPlugin from './eslint-rules/ui-standards.js';

const RESTRICTED_IMPORT_PATTERNS = [
  {
    group: ['@radix-ui/*', 'radix-ui'],
    message: '项目已迁移至 Base UI（base-nova），请使用 @/components/ui/*',
  },
];

const BASE_RESTRICTED_PATHS = [
  {
    name: 'framer-motion',
    message: '禁止导入 framer-motion；常规动效请使用原生 CSS + Animate UI toCssTiming 或 WAAPI',
  },
  {
    name: '@animate-ui/react/primitives/texts/shimmering',
    message: '禁止使用逐字循环动画 ShimmeringText（高占云桌面 CPU 与帧编码），请使用静态文本',
  },
  {
    name: '@animate-ui/react/primitives/texts/sliding-number',
    message: '禁止使用持续弹簧计时 SlidingNumber，请使用纯文本 tabular-nums',
  },
  {
    name: '@animate-ui/react/primitives/effects/highlight',
    message: '禁止在列表中使用 Highlight 悬停测量容器，请使用原生 Tailwind hover: 样式',
  },
];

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
      'ui-standards': uiStandardsPlugin,
    },
    rules: {
      ...reactHooks.configs.recommended.rules,
      'ui-standards/no-eslint-disable': 'error',
      'ui-standards/no-forbidden-tailwind': 'error',
      'no-restricted-imports': [
        'error',
        {
          patterns: RESTRICTED_IMPORT_PATTERNS,
          paths: [
            ...BASE_RESTRICTED_PATHS,
            {
              name: 'motion/react',
              message:
                '常规动效禁止直接导入 motion/react：请优先使用原生 CSS 过渡（配合 @animate-ui/react/utils/motion 的 toCssTiming）或 WAAPI element.animate()；仅 layoutId 滑块、退场 AnimatePresence 等白名单场景例外',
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
      'ui-standards/no-forbidden-tailwind': [
        'error',
        { allowDark: true, allowArbitraryRadius: true },
      ],
    },
  },
  {
    files: ['src/**/*.{ts,tsx}'],
    ignores: ['src/components/ui/**'],
    rules: {
      'ui-standards/no-direct-base-ui': 'error',
    },
  },
  {
    files: ['src/**/*.{ts,tsx}'],
    ignores: ['src/app/App.tsx', 'src/components/ui/tooltip.tsx'],
    rules: {
      'ui-standards/no-duplicate-tooltip-provider': 'error',
    },
  },
  {
    files: ['src/**/*.{ts,tsx}'],
    ignores: ['src/utils/id.ts'],
    rules: {
      'ui-standards/no-crypto-random-uuid': 'error',
    },
  },
  {
    files: ['src/**/*.{ts,tsx}'],
    ignores: ['src/utils/clipboard.ts'],
    rules: {
      'ui-standards/no-navigator-clipboard': 'error',
    },
  },
  // 仅允许 FLIP layoutId 滑块、AnimatePresence 退场与官方 Animate UI 图标文件使用 motion/react
  {
    files: [
      'src/components/SegmentedControl.tsx',
      'src/features/agent-runtime/ApprovalDock.tsx',
      'src/features/auth/LoginPage.tsx',
      'src/components/animate-ui/icons/**/*.{ts,tsx}',
    ],
    rules: {
      'no-restricted-imports': [
        'error',
        {
          patterns: RESTRICTED_IMPORT_PATTERNS,
          paths: BASE_RESTRICTED_PATHS,
        },
      ],
    },
  },
);
