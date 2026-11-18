import { useMutation } from '@tanstack/react-query';
import { App, Button, Drawer, Tag } from 'antd';
import { useState } from 'react';
import { modelApi, type Model, type ModelParams } from '@/api/models';
import { capabilityLabels } from './labels';
import { ModelParamsForm } from './ModelParamsForm';
import { useModelAdminCache } from './queries';
import shared from '@/styles/shared.module.css';
import styles from './drawer.module.css';

interface Props {
  model: Model;
  onClosed: () => void;
}

const FORM_ID = 'edit-model-params';

export function ModelEditDrawer({ model, onClosed }: Props) {
  const { message } = App.useApp();
  const cache = useModelAdminCache();
  const [open, setOpen] = useState(true);
  const save = useMutation({
    mutationFn: (params: ModelParams) => modelApi.update(model.id, params),
    onSuccess: async () => {
      await cache.refreshModels();
      message.success('模型参数已保存，修改能力后请重新测试');
      setOpen(false);
    },
    onError: (error) => {
      message.error(error.message);
    },
  });

  return (
    <Drawer
      open={open}
      title={`编辑参数 · ${model.display_name}`}
      size={600}
      onClose={() => setOpen(false)}
      afterOpenChange={(visible) => !visible && onClosed()}
      footer={
        <div className={shared.drawerFooter}>
          <Button onClick={() => setOpen(false)}>取消</Button>
          <Button type="primary" htmlType="submit" form={FORM_ID} loading={save.isPending}>
            保存
          </Button>
        </div>
      }
    >
      <ModelParamsForm
        id={FORM_ID}
        externalId={model.external_id}
        value={model}
        onSubmit={save.mutate}
      />
      <div className={styles.verified}>
        <span>已验证能力</span>
        {model.verified_capabilities.length ? (
          model.verified_capabilities.map((c) => (
            <Tag key={c} color="success" variant="filled">
              {capabilityLabels[c]}
            </Tag>
          ))
        ) : (
          <span className={styles.muted}>暂无，请在列表中执行测试</span>
        )}
      </div>
    </Drawer>
  );
}
