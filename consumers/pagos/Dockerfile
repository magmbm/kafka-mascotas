# O.P Fija Node 22 para que el build sea reproducible en la EC2.
FROM node:22-alpine

WORKDIR /consumers

# O.P Copia tambien el lockfile y usa npm ci para instalar versiones exactas.
COPY package.json package-lock.json ./
RUN npm ci

# O.P El .dockerignore evita que node_modules de macOS sobrescriba los binarios de Linux.
COPY . .

# O.P Corrige el typo node_mules -> node_modules que causaba el exit code 127.
RUN ./node_modules/.bin/tsc -p tsconfig.json

CMD ["node", "./js/server.js"]
