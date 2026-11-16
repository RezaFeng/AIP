import { Button, Result } from 'antd';
import { useRouteError } from 'react-router';

/** 路由渲染异常时的兜底页，避免出现框架默认的错误堆栈。 */
export function RouteError() {
  const error = useRouteError() as Error | undefined;
  return (
    <Result
      status="error"
      title="页面出了点问题"
      subTitle={error?.message ?? '请刷新后重试'}
      extra={
        <Button type="primary" onClick={() => window.location.reload()}>
          刷新页面
        </Button>
      }
    />
  );
}
