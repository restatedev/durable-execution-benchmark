FROM node:26-slim

# dumb-init helps handling SIGTERM and SIGINT correctly
RUN apt-get update && apt-get install -y --no-install-recommends dumb-init && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/src/app

# copy package.json and package-lock.json separately to cache dependencies
COPY package*.json .
RUN npm ci

COPY --chown=node:node . .

RUN npm run build

RUN npm prune --omit=dev
ENV NODE_ENV=production
# No per-invocation log lines (RESTATE.md §2.1); the SDK default is INFO
ENV RESTATE_LOGGING=WARN

# 9080: Restate service endpoint; 9464: Prometheus metrics
EXPOSE 9080 9464
USER node
CMD ["dumb-init", "node", "./dist/app.js"]
