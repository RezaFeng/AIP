ARG PYTHON_IMAGE=python:3.12-slim-bookworm
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.11.16

FROM ${UV_IMAGE} AS uv

# 依赖构建阶段：按锁文件安装生产依赖，裁剪 botocore 非 S3 定义、测试目录与字节码并 strip .so 符号。
FROM ${PYTHON_IMAGE} AS dependencies
ARG DEBIAN_MIRROR=https://mirrors.aliyun.com
ARG PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple
RUN sed -i "s|http://deb.debian.org|${DEBIAN_MIRROR}|g" /etc/apt/sources.list.d/debian.sources \
    && apt-get update -o Acquire::Retries=3 \
    && apt-get install -y --no-install-recommends -o Acquire::Retries=3 binutils \
    && rm -rf /var/lib/apt/lists/*
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=0 UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv export --frozen --no-dev --no-emit-project --no-header --no-annotate -o /tmp/requirements.txt \
    && uv venv /app/.venv \
    && uv pip install --python /app/.venv/bin/python --default-index "${PIP_INDEX_URL}" --require-hashes --no-deps -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt \
    && find /app/.venv/lib/python3.12/site-packages/botocore/data -mindepth 1 -maxdepth 1 -type d ! -name 's3' -exec rm -rf {} + \
    && find /app/.venv/lib/python3.12/site-packages -maxdepth 3 -type d -name 'tests' -exec rm -rf {} + \
    && find /app/.venv -type d -name '__pycache__' -exec rm -rf {} + \
    && find /app/.venv -type f \( -name '*.pyc' -o -name '*.pyo' \) -delete \
    && (find /app/.venv -type f -name '*.so*' ! -path '*/*.libs/*' -exec strip --strip-unneeded {} + 2>/dev/null || true) \
    && /app/.venv/bin/python -c "import fitz, PIL, cryptography, asyncpg, pydantic_core, uvloop, sqlalchemy, boto3, fastapi, pydantic_ai"

# 根文件系统准备阶段：安装最小运行库、创建非特权用户并清理文档/缓存/未用标准库。
FROM ${PYTHON_IMAGE} AS rootfs-prep
ARG DEBIAN_MIRROR=https://mirrors.aliyun.com
RUN sed -i "s|http://deb.debian.org|${DEBIAN_MIRROR}|g" /etc/apt/sources.list.d/debian.sources \
    && apt-get update -o Acquire::Retries=3 \
    && apt-get install -y --no-install-recommends -o Acquire::Retries=3 \
      ca-certificates libstdc++6 binutils \
    && strip --strip-unneeded /usr/local/lib/libpython3.12.so* 2>/dev/null || true \
    && apt-get purge -y --auto-remove binutils \
    && rm -rf /var/lib/apt/lists/* /var/cache/debconf/* /var/log/* \
    && groupadd --gid 10001 loom \
    && useradd --uid 10001 --gid 10001 --no-create-home loom \
    && mkdir -p /var/cache/loom-sandbox /tmp \
    && chmod 1777 /var/cache/loom-sandbox /tmp \
    && rm -rf \
      /usr/local/lib/python3.12/ensurepip \
      /usr/local/lib/python3.12/idlelib \
      /usr/local/lib/python3.12/tkinter \
      /usr/local/lib/python3.12/turtledemo \
      /usr/local/lib/python3.12/test \
      /usr/local/lib/python3.12/site-packages/* \
      /usr/share/doc/* \
      /usr/share/man/* \
      /usr/share/info/* \
      /usr/share/locale/* \
    && find /usr -type d -name '__pycache__' -exec rm -rf {} + 2>/dev/null || true

# 最终基础运行层（保留 runtime-base 目标供 docker-compose.local.yml 挂载调试）。
FROM scratch AS runtime-base
COPY --from=rootfs-prep / /
COPY --from=dependencies /app/.venv /app/.venv
WORKDIR /app
ENV PATH="/app/.venv/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
    LANG=C.UTF-8 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HOME=/tmp
ARG LOOM_DEPS_HASH=""
LABEL org.opencontainers.image.title="Loom API and worker" \
      org.opencontainers.image.authors="loom" \
      io.loom.deps.sha256="${LOOM_DEPS_HASH}"
USER 10001:10001
EXPOSE 8000
ENTRYPOINT ["/bin/sh", "/app/docker/entrypoint.sh"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--no-access-log"]

FROM runtime-base AS runtime
COPY app ./app
COPY migrations ./migrations
COPY sandbox ./sandbox
COPY docker ./docker
COPY alembic.ini ./
