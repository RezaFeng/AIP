/**
 * Loom 前端规范本地 ESLint 插件（零额外依赖）。
 * 约束组件导入来源、非安全上下文 API、eslint-disable 及高确定性 Tailwind 反模式。
 */

const FORBIDDEN_COLORS =
  'slate|gray|zinc|neutral|stone|red|orange|amber|yellow|lime|green|emerald|teal|cyan|sky|blue|indigo|violet|purple|fuchsia|pink|rose';

const RAW_PALETTE_RE = new RegExp(
  `(?:^|:)(?:bg|text|border|ring|outline|from|to|via|fill|stroke|divide|accent|caret|decoration)-(?:${FORBIDDEN_COLORS})-(?:50|100|200|300|400|500|600|700|800|900|950)(?:\\/(?:\\d+|\\[\\d+%\\]))?$`,
);

const ARBITRARY_COLOR_RE =
  /(?:^|:)(?:bg|text|border|ring|outline|fill|stroke|shadow)-\[(?:#|rgba?\(|hsla?\(|oklch\()/i;

const ARBITRARY_RADIUS_RE = /(?:^|:)rounded(?:-[trblse]{1,2})?-\[\d+px\]$/;
const TAILWIND_IMPORTANT_RE = /(?:^|:)![a-zA-Z-]|[a-zA-Z0-9\])]!$/;
const DARK_VARIANT_RE = /(?:^|:)dark:/;
const TRANSITION_ALL_RE = /(?:^|:)transition-all$/;
const ACTIVE_SCALE_90_RE = /(?:^|:)active:scale-90$/;
const BACKDROP_BLUR_RE = /(?:^|:)backdrop-blur(?:-|$)/;
const WILL_CHANGE_RE = /(?:^|:)will-change-/;
const STYLE_UTIL_CALLEES = new Set(['cn', 'clsx', 'cva']);

function collectClassStrings(node, results, { isCva = false, allowObjectKeys = false } = {}) {
  if (!node) return;
  switch (node.type) {
    case 'Literal':
      if (typeof node.value === 'string' && node.value.trim()) {
        results.push({ node, value: node.value });
      }
      return;
    case 'TemplateLiteral':
      for (const quasi of node.quasis) {
        if (quasi.value.raw.trim()) {
          results.push({ node: quasi, value: quasi.value.raw });
        }
      }
      for (const expr of node.expressions) {
        collectClassStrings(expr, results, { isCva, allowObjectKeys });
      }
      return;
    case 'JSXExpressionContainer':
      collectClassStrings(node.expression, results, { isCva, allowObjectKeys });
      return;
    case 'ConditionalExpression':
      collectClassStrings(node.consequent, results, { isCva, allowObjectKeys });
      collectClassStrings(node.alternate, results, { isCva, allowObjectKeys });
      return;
    case 'LogicalExpression':
      collectClassStrings(node.left, results, { isCva, allowObjectKeys });
      collectClassStrings(node.right, results, { isCva, allowObjectKeys });
      return;
    case 'BinaryExpression':
      if (node.operator === '+') {
        collectClassStrings(node.left, results, { isCva, allowObjectKeys });
        collectClassStrings(node.right, results, { isCva, allowObjectKeys });
      }
      return;
    case 'ArrayExpression':
      for (const el of node.elements) {
        collectClassStrings(el, results, { isCva, allowObjectKeys });
      }
      return;
    case 'ObjectExpression':
      for (const prop of node.properties) {
        if (prop.type !== 'Property') continue;
        if (allowObjectKeys && !prop.computed && prop.key.type === 'Literal') {
          collectClassStrings(prop.key, results, { isCva, allowObjectKeys: false });
        }
        if (isCva || prop.value.type !== 'BooleanLiteral') {
          collectClassStrings(prop.value, results, { isCva, allowObjectKeys });
        }
      }
      return;
    case 'CallExpression':
      if (node.callee.type === 'Identifier' && STYLE_UTIL_CALLEES.has(node.callee.name)) {
        const calleeIsCva = node.callee.name === 'cva';
        for (const arg of node.arguments) {
          collectClassStrings(arg, results, {
            isCva: calleeIsCva,
            allowObjectKeys: !calleeIsCva,
          });
        }
      }
      return;
    default:
      return;
  }
}

function getMemberChainNames(node) {
  if (node.type === 'Identifier') return [node.name];
  if (node.type === 'MemberExpression' && !node.computed && node.property.type === 'Identifier') {
    const base = getMemberChainNames(node.object);
    return base ? [...base, node.property.name] : null;
  }
  return null;
}

const noEslintDisable = {
  meta: {
    type: 'problem',
    docs: { description: '禁止使用 eslint-disable 注释屏蔽校验' },
    schema: [],
  },
  create(context) {
    return {
      Program() {
        for (const comment of context.sourceCode.getAllComments()) {
          if (/^\s*eslint-disable(?:-next-line|-line)?(?:\s|$)/.test(comment.value)) {
            context.report({
              loc: comment.loc,
              message: '禁止使用 eslint-disable，请从根源修复问题',
            });
          }
        }
      },
    };
  },
};

const noForbiddenTailwind = {
  meta: {
    type: 'problem',
    docs: { description: '校验 Tailwind 类名是否符合平台设计规范' },
    schema: [
      {
        type: 'object',
        properties: {
          allowDark: { type: 'boolean' },
          allowArbitraryRadius: { type: 'boolean' },
        },
        additionalProperties: false,
      },
    ],
  },
  create(context) {
    const options = context.options[0] ?? {};
    const allowDark = Boolean(options.allowDark);
    const allowArbitraryRadius = Boolean(options.allowArbitraryRadius);
    const reportedNodes = new WeakSet();

    function inspectTokens(strings) {
      for (const { node, value } of strings) {
        if (reportedNodes.has(node)) continue;
        reportedNodes.add(node);

        if (value.includes('!important')) {
          context.report({
            node,
            message: '禁止使用 !important，请通过外层语义组合调整样式',
          });
          continue;
        }

        const tokens = value.trim().split(/\s+/);
        for (const token of tokens) {
          if (!token) continue;
          if (TRANSITION_ALL_RE.test(token)) {
            context.report({
              node,
              message: `禁止使用 "${token}"，请指定具体过渡属性或使用 Animate UI 原语`,
            });
            break;
          }
          if (TAILWIND_IMPORTANT_RE.test(token)) {
            context.report({
              node,
              message: `禁止使用 Tailwind "!" 重要修饰符（"${token}"），请通过外层语义组合调整样式`,
            });
            break;
          }
          if (!allowDark && DARK_VARIANT_RE.test(token)) {
            context.report({
              node,
              message: `全站为冷蓝白浅色主题，禁止编写 dark: 样式（"${token}"）`,
            });
            break;
          }
          if (RAW_PALETTE_RE.test(token)) {
            context.report({
              node,
              message: `禁止使用 Tailwind 原始调色板色（"${token}"），请使用 src/styles/global.css 的语义变量`,
            });
            break;
          }
          if (ARBITRARY_COLOR_RE.test(token)) {
            context.report({
              node,
              message: `禁止在 className 中硬编码色值或阴影（"${token}"），请先在 src/styles/global.css 定义 --nw-* 语义变量`,
            });
            break;
          }
          if (!allowArbitraryRadius && ARBITRARY_RADIUS_RE.test(token)) {
            context.report({
              node,
              message: `禁止使用像素任意圆角（"${token}"），请使用标准圆角阶梯（rounded-sm/md/lg/xl/2xl/full）`,
            });
            break;
          }
          if (ACTIVE_SCALE_90_RE.test(token)) {
            context.report({
              node,
              message:
                '按压反馈统一由 <Button> / Animate UI 原语（0.97）处理，禁止使用 active:scale-90',
            });
            break;
          }
          if (BACKDROP_BLUR_RE.test(token)) {
            context.report({
              node,
              message: `禁止使用 "${token}"（无 GPU 直通的云桌面会退化为 CPU 软件模糊导致卡顿），请改用半透明纯色背景（如 bg-black/20、bg-background/95）`,
            });
            break;
          }
          if (WILL_CHANGE_RE.test(token)) {
            context.report({
              node,
              message: `禁止使用常驻 "${token}"（非高分屏与云桌面下会长期占用 GPU 合成层导致字体发虚），请改用原生 CSS transition 或 WAAPI`,
            });
            break;
          }
        }
      }
    }

    return {
      JSXAttribute(node) {
        if (node.name.type !== 'JSXIdentifier' || node.name.name !== 'className' || !node.value) {
          return;
        }
        const strings = [];
        collectClassStrings(node.value, strings);
        inspectTokens(strings);
      },
      CallExpression(node) {
        if (node.callee.type !== 'Identifier' || !STYLE_UTIL_CALLEES.has(node.callee.name)) {
          return;
        }
        const strings = [];
        collectClassStrings(node, strings);
        inspectTokens(strings);
      },
    };
  },
};

const noDirectBaseUi = {
  meta: {
    type: 'problem',
    docs: { description: '业务代码禁止直接导入 @base-ui/*' },
    schema: [],
  },
  create(context) {
    return {
      ImportDeclaration(node) {
        if (typeof node.source.value === 'string' && node.source.value.startsWith('@base-ui/')) {
          context.report({
            node,
            message:
              '业务代码禁止直接导入 @base-ui/*，请复用 @/components/ui/* 或 @animate-ui/react',
          });
        }
      },
    };
  },
};

const noDuplicateTooltipProvider = {
  meta: {
    type: 'problem',
    docs: { description: '禁止在 App.tsx 之外重复导入 TooltipProvider' },
    schema: [],
  },
  create(context) {
    return {
      ImportDeclaration(node) {
        const source = node.source.value;
        if (typeof source !== 'string' || !source.endsWith('/ui/tooltip')) return;
        for (const spec of node.specifiers) {
          if (spec.type === 'ImportSpecifier' && spec.imported.name === 'TooltipProvider') {
            context.report({
              node: spec,
              message: 'TooltipProvider 已在 src/app/App.tsx 全局挂载，禁止重复导入包裹',
            });
          }
        }
      },
    };
  },
};

const noCryptoRandomUuid = {
  meta: {
    type: 'problem',
    docs: { description: '禁止在 id.ts 之外直接调用 crypto.randomUUID()' },
    schema: [],
  },
  create(context) {
    return {
      MemberExpression(node) {
        const chain = getMemberChainNames(node);
        if (!chain) return;
        const tail = chain.slice(-2).join('.');
        if (tail === 'crypto.randomUUID') {
          context.report({
            node,
            message:
              '禁止直接调用 crypto.randomUUID()（局域网 HTTP 非安全上下文会报错），请使用 @/utils/id 的 randomUuid()',
          });
        }
      },
    };
  },
};

const noNavigatorClipboard = {
  meta: {
    type: 'problem',
    docs: { description: '禁止在 clipboard.ts 之外直接访问 navigator.clipboard' },
    schema: [],
  },
  create(context) {
    return {
      MemberExpression(node) {
        const chain = getMemberChainNames(node);
        if (!chain) return;
        const tail = chain.slice(-2).join('.');
        if (tail === 'navigator.clipboard') {
          context.report({
            node,
            message:
              '禁止直接访问 navigator.clipboard（局域网 HTTP 不可用），请使用 @/utils/clipboard 的 copyText()/copyTableContent() 或 <CopyActionButton />',
          });
        }
      },
    };
  },
};

export default {
  rules: {
    'no-eslint-disable': noEslintDisable,
    'no-forbidden-tailwind': noForbiddenTailwind,
    'no-direct-base-ui': noDirectBaseUi,
    'no-duplicate-tooltip-provider': noDuplicateTooltipProvider,
    'no-crypto-random-uuid': noCryptoRandomUuid,
    'no-navigator-clipboard': noNavigatorClipboard,
  },
};
