// O.P Marca el archivo como modulo para evitar colisiones de variables globales.
export {};

// O.P Reemplaza los requires a index.js/kafka-consumer.js (inexistentes) por el modulo real.
const express = require("express");
const { startKafkaConsumer, getConsumerState } = require("./consumerPago.js");

// O.P Lee nombre y puerto desde el compose, con defaults para ejecucion local.
const SERVICE_NAME = process.env.SERVICE_NAME || "consumer-pagos";
const PORT = Number(process.env.PORT || 8083);

const app = express();

// O.P Endpoint de salud para verificar el contenedor desde la EC2.
app.get("/health", (_req: any, res: any) => {
  res.json({
    servicio: SERVICE_NAME,
    estado: "operacional",
    kafka: getConsumerState(),
  });
});

app.listen(PORT, () => {
  console.log(`[${SERVICE_NAME}] escuchando en http://0.0.0.0:${PORT}`);
  // O.P Arranca el consumidor con reintentos sin bloquear el arranque de Express.
  startKafkaConsumer();
});
