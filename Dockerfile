FROM node:20-alpine

WORKDIR /usr/src/app

COPY package*.json ./

RUN npm install

COPY . .


ENTRYPOINT ["node", "--loader", "ts-node/esm", "./src/index.ts"]