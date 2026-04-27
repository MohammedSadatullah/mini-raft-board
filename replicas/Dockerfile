FROM node:18

WORKDIR /app

COPY shared ./shared
COPY replica1 ./replica1
COPY replica2 ./replica2
COPY replica3 ./replica3

WORKDIR /app/${REPLICA_DIR}

RUN npm install

EXPOSE 5000

CMD ["node", "server.js"]