import { useQueryClient } from '@tanstack/react-query';
import { App, Button, Checkbox, ConfigProvider, Form, Input } from 'antd';
import { LockKeyhole, UserRound } from 'lucide-react';
import { useState } from 'react';
import { Navigate, useLocation, useNavigate } from 'react-router';
import { login } from '@/api/auth';
import { BrandMark } from '@/components/BrandMark';
import { useAuthStore } from './authStore';
import styles from './LoginPage.module.css';

const REMEMBERED_KEY = 'nashu.rememberedAccount';

interface Credentials {
  identifier: string;
  password: string;
  remember: boolean;
}

/** 登录表单比后台表单更紧凑：项间距 18，标签与输入框间距 8。 */
const formTheme = {
  components: { Form: { itemMarginBottom: 18, verticalLabelPadding: '0 0 8px' } },
};

export function LoginPage() {
  const { message } = App.useApp();
  const navigate = useNavigate();
  const location = useLocation();
  const queryClient = useQueryClient();
  const signedIn = useAuthStore((s) => s.tokens !== null);
  const [submitting, setSubmitting] = useState(false);

  const from = (location.state as { from?: Location } | null)?.from?.pathname ?? '/';
  if (signedIn) return <Navigate to={from} replace />;

  const rememberedAccount = localStorage.getItem(REMEMBERED_KEY) ?? '';

  const submit = async ({ identifier, password, remember }: Credentials) => {
    setSubmitting(true);
    try {
      useAuthStore.getState().setTokens(await login(identifier, password));
      if (remember) localStorage.setItem(REMEMBERED_KEY, identifier);
      else localStorage.removeItem(REMEMBERED_KEY);
      queryClient.clear();
      message.destroy();
      navigate(from, { replace: true });
    } catch (error) {
      message.error((error as Error).message);
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <main className={styles.page}>
      <section className={styles.panel}>
        <header className={styles.brand}>
          <BrandMark size={46} />
          <h1 className={styles.title}>南枢</h1>
          <p className={styles.slogan}>让智能融入你的工作</p>
        </header>

        <ConfigProvider theme={formTheme}>
          <Form<Credentials>
            layout="vertical"
            size="large"
            requiredMark={false}
            initialValues={{ identifier: rememberedAccount, remember: Boolean(rememberedAccount) }}
            onFinish={submit}
          >
            <Form.Item
              label="账号"
              name="identifier"
              rules={[{ required: true, message: '请输入企业账号' }]}
            >
              <Input
                prefix={<UserRound size={17} />}
                classNames={{ prefix: styles.prefix }}
                placeholder="请输入企业账号"
                autoComplete="username"
              />
            </Form.Item>
            <Form.Item
              label="密码"
              name="password"
              rules={[{ required: true, message: '请输入密码' }]}
            >
              <Input.Password
                prefix={<LockKeyhole size={17} />}
                classNames={{ prefix: styles.prefix }}
                placeholder="请输入密码"
                autoComplete="current-password"
              />
            </Form.Item>
            <div className={styles.options}>
              <Form.Item name="remember" valuePropName="checked" noStyle>
                <Checkbox className={styles.remember}>记住账号</Checkbox>
              </Form.Item>
              <Button
                type="link"
                className={styles.forgot}
                onClick={() => message.info('请联系企业管理员重置密码')}
              >
                忘记密码？
              </Button>
            </div>
            <Button
              type="primary"
              htmlType="submit"
              block
              loading={submitting}
              className={styles.submit}
            >
              登录
            </Button>
          </Form>
        </ConfigProvider>

        <p className={styles.help}>无法登录？请联系企业管理员</p>
      </section>
    </main>
  );
}
