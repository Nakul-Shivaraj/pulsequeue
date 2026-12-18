FROM node:24-alpine
WORKDIR /app

# Install dependencies first so Docker can cache this step
COPY package*.json ./
RUN npm ci --omit=dev

COPY . .
ENV NODE_ENV=production
EXPOSE 3000
CMD ["node", "index.js"]
