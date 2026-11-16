import type { ThemeConfig } from 'antd';

/** 原型《电网智能体.pen》的设计变量映射到 antd token。 */
export const theme: ThemeConfig = {
  cssVar: { prefix: 'ant' },
  token: {
    colorPrimary: '#2264E5',
    colorLink: '#2264E5',
    colorText: '#192A42',
    colorTextSecondary: '#56667D',
    colorTextTertiary: '#65758C',
    colorBorder: '#E3EAF3',
    colorBorderSecondary: '#E3EAF3',
    colorBgLayout: '#F5F7FB',
    fontFamily:
      '"Noto Sans SC Variable", "Noto Sans SC", "PingFang SC", "Microsoft YaHei", sans-serif',
    fontSize: 14,
    borderRadius: 6,
    controlHeightLG: 40,
  },
  components: {
    Menu: {
      itemHeight: 40,
      itemBorderRadius: 6,
      itemMarginInline: 0,
      itemMarginBlock: 7,
      itemBg: 'transparent',
      itemColor: '#56667D',
      itemHoverBg: '#EBF0F8',
      itemSelectedBg: '#E6EEFE',
      itemSelectedColor: '#1B56CC',
      iconSize: 19,
      collapsedIconSize: 19,
      collapsedWidth: 48,
      activeBarBorderWidth: 0,
    },
  },
};
