# 元贝前端（Loom `web/`）

Loom 统一仓库内的前端应用（基于 React 19、Vite 8、Tailwind CSS v4、shadcn/ui 与 assistant-ui）。术语见 [GLOSSARY.md](./GLOSSARY.md)，架构决策见 [docs/adr](./docs/adr)，UI 规范见 [docs/ui-standards.md](./docs/ui-standards.md)。

## 开发

```bash
pnpm --dir web install
pnpm --dir web dev          # http://127.0.0.1:5180，/api 代理到 127.0.0.1:18080，/loom 代理到 127.0.0.1:19000
pnpm --dir web gen:api      # 从仓库根 app.main:app 重新生成 src/api/schema.generated.ts
```

代理目标可通过环境变量 `API_PROXY_TARGET`、`S3_PROXY_TARGET` 覆盖。生产容器部署由仓库根目录 `docker compose --env-file .env -f docker/docker-compose.yml up -d` 统一拉起。

## 检查

```bash
pnpm --dir web format
pnpm --dir web typecheck
pnpm --dir web lint
pnpm --dir web build
```
