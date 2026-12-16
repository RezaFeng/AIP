ARG PYTHON_IMAGE=python:3.12-slim-bookworm
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.11.16

FROM ${UV_IMAGE} AS uv

# 依赖构建阶段：依据锁文件安装生产依赖（含 OTLP 遥测），生成 /app/.venv。
FROM ${PYTHON_IMAGE} AS dependencies
ARG PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv export --frozen --no-dev --no-emit-project --no-header --no-annotate -o /tmp/requirements.txt \
    && uv venv /app/.venv \
    && uv pip install --python /app/.venv/bin/python --default-index "${PIP_INDEX_URL}" --require-hashes --no-deps -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt

# 最终运行阶段：仅保留精简系统依赖（CJK 字体与代码隔离由独立 code-sandbox 镜像承担）。
FROM ${PYTHON_IMAGE} AS runtime-base
LABEL org.opencontainers.image.title="Y-Point API and worker" \
      org.opencontainers.image.authors="y-point"
RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources \
    && apt-get update -o Acquire::Retries=3 \
    && apt-get install -y --no-install-recommends -o Acquire::Retries=3 \
      ca-certificates libstdc++6 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 ypoint \
    && useradd --uid 10001 --gid 10001 --no-create-home ypoint \
    && mkdir -p /var/cache/y-point-sandbox \
    && chmod 1777 /var/cache/y-point-sandbox
COPY --from=dependencies /app/.venv /app/.venv
WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
ARG YPOINT_DEPS_HASH=""
LABEL io.ypoint.deps.sha256="${YPOINT_DEPS_HASH}"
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
