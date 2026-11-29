const express = require("express");
const routes = require("./index.js");
const { startKafkaConsumer } = require("./kafka-consumer.js");

const app = express();
const PORT =  8083;
export const SERVICE_NAME = "consumer-pagos";

app.use(routes);

app.listen(PORT, () => {
  console.log(`${SERVICE_NAME} escuchando en http://0.0.0.0:${PORT}`);
  startKafkaConsumer(); // no bloquea; reconecta solo si kafka no esta listo
});