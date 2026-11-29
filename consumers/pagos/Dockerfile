FROM node:alpine

WORKDIR /consumers

COPY package.json .

RUN npm i

COPY . .
RUN ./node_mules/.bin/tsc
CMD ["node", "./js/server.js"]