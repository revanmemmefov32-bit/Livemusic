FROM node:22-bookworm-slim
RUN apt-get update
RUN apt-get install -y --no-install-recommends ffmpeg chromium ca-certificates fonts-noto-core python3 make g++
ENV PUPPETEER_SKIP_DOWNLOAD=true
ENV PUPPETEER_EXECUTABLE_PATH=/usr/bin/chromium
ENV DB_PATH=/data/data.db
RUN mkdir -p /data
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev
COPY . .
RUN mkdir -p public
RUN mv index.html overlay.html public/
CMD ["node", "server.js"]
