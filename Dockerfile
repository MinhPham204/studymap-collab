# --- Build stage ---
FROM node:20-alpine AS builder

WORKDIR /app

COPY package.json yarn.lock* ./
RUN yarn install --frozen-lockfile

COPY tsconfig.json ./
COPY src ./src

RUN yarn build

# --- Production stage ---
FROM node:20-alpine

WORKDIR /app

COPY package.json yarn.lock* ./
RUN yarn install --frozen-lockfile --production

COPY --from=builder /app/dist ./dist

ENV REDIS_HOST=localhost
ENV REDIS_PORT=6382
ENV HOCUSPOCUS_PORT=1234
ENV ROADMAP_SERVICE_URL=http://roadmap-service:8083/road-map
ENV HOCUSPOCUS_DEBOUNCE_MS=2000
ENV HOCUSPOCUS_MAX_DEBOUNCE_MS=10000

EXPOSE 1234

CMD ["node", "dist/server.js"]
