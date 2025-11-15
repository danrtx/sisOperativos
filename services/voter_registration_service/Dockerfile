FROM node:18-alpine
WORKDIR /app
COPY package.json ./
RUN npm install --only=production
COPY src ./src
COPY voters.json ./voters.json
CMD ["node","src/index.js"]