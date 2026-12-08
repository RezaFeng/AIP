ARG PYTHON_IMAGE=python:3.12-slim-bookworm
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.11.16

FROM ${UV_IMAGE} AS uv

# 3. 依赖构建阶段：依据锁文件安装生产依赖，生成 /app/.venv。
# (1) 准备 Python。
# (2) 安装 uv。
# (3) 进入 /app 工作目录。
# (4) 放入依赖清单和锁文件。
# (5) 按锁文件安装运行所需的依赖，生成 /app/.venv。
# --locked：按照 uv.lock 安装，锁文件与依赖声明不一致时直接报错。
# --no-dev：不安装 pytest 等开发依赖。
# --no-install-project：当前项目按源码运行，这里只安装它需要的依赖。
# type=cache：复用下载缓存，加快后续构建
FROM ${PYTHON_IMAGE} AS dependencies
ARG PIP_INDEX_URL=https://mirrors.aliyun.com/pypi/simple
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_PYTHON_DOWNLOADS=never UV_DEFAULT_INDEX=${PIP_INDEX_URL}
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev --no-install-project

# 4. 最终运行阶段：从新的 Python 基础镜像开始，安装运行所需的系统组件。
# ca-certificates：访问 HTTPS 服务时验证证书
# libstdc++6：支持原生扩展组件运行
# fontconfig、fonts-noto-cjk：提供中文字体支持
FROM ${PYTHON_IMAGE} AS runtime-base
LABEL org.opencontainers.image.title="Y-Point API and worker" \
      org.opencontainers.image.authors="yangyuexiong"
RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources \
    && apt-get update -o Acquire::Retries=3 \
    && apt-get install -y --no-install-recommends -o Acquire::Retries=3 \
      ca-certificates libstdc++6 fontconfig fonts-noto-cjk bubblewrap \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 ypoint \
    && useradd --uid 10001 --gid 10001 --no-create-home ypoint
COPY --from=dependencies /app/.venv /app/.venv
WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
ARG YPOINT_DEPS_HASH=""
LABEL io.ypoint.deps.sha256="${YPOINT_DEPS_HASH}"
USER 10001:10001
EXPOSE 8000
ENTRYPOINT ["/bin/sh", "/app/deploy/entrypoint.sh"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--no-access-log"]

FROM runtime-base AS runtime
COPY app ./app
COPY migrations ./migrations
COPY sandbox ./sandbox
COPY deploy ./deploy
COPY alembic.ini ./
