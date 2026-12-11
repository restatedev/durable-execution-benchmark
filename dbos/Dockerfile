FROM node:26-slim

# dumb-init helps handling SIGTERM and SIGINT correctly
RUN apt-get update && apt-get install -y --no-install-recommends dumb-init && rm -rf /var/lib/apt/lists/*

WORKDIR /usr/src/app

# copy package.json and package-lock.json separately to cache dependencies
COPY package*.json .
RUN npm ci

COPY --chown=node:node . .

RUN npm run build

# The migration job runs `npm run migrate` from this image; the dbos and knex CLIs are runtime dependencies.
RUN npm prune --omit=dev
ENV NODE_ENV=production

# 3000: HTTP for W1–W4 and A1; 9464: Prometheus metrics
EXPOSE 3000 9464
USER node
CMD ["dumb-init", "node", "./dist/main.js"]
