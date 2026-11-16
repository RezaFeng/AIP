import type { ConfigProviderProps } from 'antd';
import zhCN from 'antd/locale/zh_CN';

/** 原型《电网智能体.pen》的设计变量映射到 antd token，并统一组件默认行为。 */
export const antdConfig: ConfigProviderProps = {
  locale: zhCN,
  button: { autoInsertSpace: false },
  drawer: { closable: { placement: 'end' } },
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
      Table: {
        headerBg: '#F5F7FB',
        headerColor: '#56667D',
        headerSplitColor: 'transparent',
        cellPaddingBlock: 16,
      },
      Drawer: {
        paddingLG: 28,
      },
    },
  },
};
