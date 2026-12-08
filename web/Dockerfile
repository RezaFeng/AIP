ARG NODE_IMAGE=node:24-alpine
ARG NGINX_IMAGE=nginx:1.28-alpine

FROM ${NGINX_IMAGE} AS runtime-base
COPY deploy/nginx/ /opt/y-point/
ARG YPOINT_DEPS_HASH=""
LABEL io.ypoint.deps.sha256="${YPOINT_DEPS_HASH}"
USER 10001:10001
EXPOSE 8080 8443
ENTRYPOINT ["/bin/sh", "/opt/y-point/start.sh"]

FROM ${NODE_IMAGE} AS build
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci --no-audit --no-fund
COPY web/index.html web/tsconfig*.json web/vite.config.ts ./
COPY web/src ./src
COPY web/public ./public
RUN npm run build

FROM runtime-base AS runtime
COPY --from=build /web/dist /usr/share/nginx/html
