import type { XProviderProps } from '@ant-design/x';
import zhCN from 'antd/locale/zh_CN';

/** 原型中被多个 token 引用的颜色；CSS 中对应 --ant-* 变量或 global.css 的 --nw-*。 */
const color = {
  textSecondary: '#56667D',
  bgLayout: '#F5F7FB',
  hover: '#EBF0F8',
  navActiveBg: '#E6EEFE',
  accent: '#1B56CC',
};

/** 原型《电网智能体.pen》的设计变量映射到 antd token，并统一组件默认行为。 */
export const antdConfig: XProviderProps = {
  locale: zhCN,
  button: { autoInsertSpace: false },
  // 关闭按钮在右侧；底部按钮栏不显示分隔线
  drawer: { closable: { placement: 'end' }, styles: { footer: { borderTop: 'none' } } },
  form: {
    // 原型的必填标记写在标签之后：“供应商名称 *”
    requiredMark: (label, { required }) => (
      <>
        {label}
        {required && ' *'}
      </>
    ),
  },
  theme: {
    cssVar: { prefix: 'ant' },
    token: {
      colorPrimary: '#2264E5',
      colorLink: '#2264E5',
      colorText: '#192A42',
      colorTextSecondary: color.textSecondary,
      colorTextTertiary: '#65758C',
      colorBorder: '#E3EAF3',
      colorBorderSecondary: '#E3EAF3',
      colorBgLayout: color.bgLayout,
      // 浅主色底与边框（选中、强调卡片），悬停底色全站统一
      colorPrimaryBg: '#EAF1FF',
      colorPrimaryBorder: '#B9CDF7',
      colorBgTextHover: color.hover,
      controlItemBgHover: color.hover,
      fontFamily:
        '"Noto Sans SC Variable", "Noto Sans SC", "PingFang SC", "Microsoft YaHei", sans-serif',
      fontSize: 14,
      borderRadius: 6,
      controlHeightLG: 40,
    },
    components: {
      // 内容区沿用页面白底；浅色侧栏用布局底色
      Layout: {
        bodyBg: 'var(--ant-color-bg-container)',
        lightSiderBg: color.bgLayout,
      },
      Menu: {
        itemHeight: 40,
        itemBorderRadius: 6,
        itemMarginInline: 0,
        itemMarginBlock: 7,
        itemBg: 'transparent',
        itemColor: color.textSecondary,
        itemSelectedBg: color.navActiveBg,
        itemSelectedColor: color.accent,
        iconSize: 19,
        collapsedIconSize: 19,
        collapsedWidth: 48,
        activeBarBorderWidth: 0,
      },
      Table: {
        headerBg: color.bgLayout,
        headerColor: color.textSecondary,
        headerSplitColor: 'transparent',
        cellPaddingBlock: 16,
      },
      // 内容区沿用默认 24px 内边距；底部按钮栏左右与内容对齐（paddingLG），上下用 padding
      Drawer: {
        footerPaddingBlock: 16,
        footerPaddingInline: 24,
      },
      // 列表页的 Tabs 与上下内容的间距由页面容器的 gap 统一控制；其他场景按需用 styles.header 留白
      Tabs: {
        horizontalMargin: '0',
      },
      Conversations: {
        controlHeightLG: 38,
      },
      Tree: {
        titleHeight: 34,
        nodeSelectedColor: color.accent,
      },
    },
  },
};
