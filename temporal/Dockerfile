FROM node:26-slim

# dumb-init helps handling SIGTERM and SIGINT correctly
RUN apt-get update && apt-get install -y --no-install-recommends dumb-init && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/src/app

# copy package.json and package-lock.json separately to cache dependencies
COPY package*.json .
RUN npm ci

COPY --chown=node:node . .

# compiles the code and prebuilds the workflow bundle (lib/workflow-bundle.js)
RUN npm run build

RUN npm prune --omit=dev
ENV NODE_ENV=production

# 9464: Prometheus metrics
EXPOSE 9464
USER node
CMD ["dumb-init", "node", "./lib/worker.js"]
