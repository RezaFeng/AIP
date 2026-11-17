# 南枢

南方电网内部智能体平台前端，后端为 [y-point](../y-point)。术语见 [GLOSSARY.md](./GLOSSARY.md)，架构决策见 [docs/adr](./docs/adr)。

## 开发

```bash
pnpm install
pnpm dev          # http://127.0.0.1:5180，/api 代理到 y-point（默认 127.0.0.1:7769）
```

y-point 需同时启动 API（`uv run python local_run.py`）与 worker（`uv run python -m app.cli.run_worker`）。
代理目标可通过 `API_PROXY_TARGET` 覆盖。

> 本地用 SQLite 联调时，建议以 `DEBUG=False` 启动 y-point 的 API 与 worker（环境变量优先于 .env）。
> `DEBUG=True` 会输出全部 SQL 日志，项目位于 Windows 盘（/mnt/*）时 I/O 很慢，
> 较长的回答会因 SQLite 锁等待导致 worker 心跳失败，运行被回收为 `lease_expired`。

## 检查

```bash
pnpm typecheck && pnpm lint
```
