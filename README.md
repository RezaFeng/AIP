# 南枢

南方电网内部智能体平台前端，后端为 [y-point](../y-point)。术语见 [GLOSSARY.md](./GLOSSARY.md)，架构决策见 [docs/adr](./docs/adr)。

## 开发

```bash
pnpm install
pnpm dev          # http://127.0.0.1:5180，/api 代理到 y-point（默认 127.0.0.1:7769）
```

y-point 需同时启动 API（`uv run python local_run.py`）与 worker（`uv run python -m app.cli.run_worker`）。
代理目标可通过 `API_PROXY_TARGET` 覆盖。

## 检查

```bash
pnpm typecheck && pnpm lint
```
