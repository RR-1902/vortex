# Build context is the REPOSITORY ROOT, because the site imports ../docs and ../README.md at build time:
#   docker build -f vortex-web/Dockerfile -t vortex-web .
# In docker-compose:
#   build: { context: ., dockerfile: vortex-web/Dockerfile }

FROM node:22-alpine AS build
WORKDIR /repo/vortex-web
COPY vortex-web/package.json vortex-web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY README.md /repo/README.md
COPY docs /repo/docs
COPY vortex-web/ ./
RUN npm run build

FROM nginx:1.27-alpine
COPY vortex-web/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /repo/vortex-web/dist /usr/share/nginx/html
EXPOSE 80
HEALTHCHECK --interval=30s --timeout=3s CMD wget -qO- http://127.0.0.1/ >/dev/null || exit 1
