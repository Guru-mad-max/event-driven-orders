FROM node:22-alpine
WORKDIR /app
ENV NODE_ENV=production
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY shared ./shared
COPY services ./services
COPY scripts ./scripts
USER node
# docker-compose.yml chooses which service to run
CMD ["node", "services/order/index.js"]
