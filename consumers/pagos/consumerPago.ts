// O.P Marca el archivo como modulo para evitar colisiones de variables globales.
export {};

// O.P Lee la configuracion de las variables del compose en vez de tenerla hardcodeada.
const { Kafka } = require("kafkajs");
// O.P La conexion con AWS ahora vive en su propio directorio (lambda/) y se hace via Lambda.
const { invokeLambda, getLambdaFunctionName } = require("./lambda/lambdaClient.js");

const SERVICE_NAME = process.env.SERVICE_NAME || "consumer-pagos";
const KAFKA_BOOTSTRAP_SERVERS = process.env.KAFKA_BOOTSTRAP_SERVERS || "kafka:9092";
const KAFKA_GROUP_ID = process.env.KAFKA_GROUP_ID || "pagos";
const KAFKA_TOPIC = process.env.KAFKA_TOPIC || "pagos";

// O.P Publica el estado del consumidor para el endpoint /health.
let estadoKafka = "desconectado";
function getConsumerState(): string {
  return estadoKafka;
}

function log(msg: string): void {
  console.log(`[${SERVICE_NAME}] ${msg}`);
}

async function connectWithRetry(): Promise<void> {
  const maxAttempts = 30; // kafka puede tardar unos segundos tras compose up
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      const kafka = new Kafka({
        clientId: SERVICE_NAME,
        brokers: [KAFKA_BOOTSTRAP_SERVERS],
      });
      const consumer = kafka.consumer({ groupId: KAFKA_GROUP_ID });

      await consumer.connect();
      // O.P fromBeginning=true evita perder mensajes enviados antes de que el consumidor este listo.
      await consumer.subscribe({ topic: KAFKA_TOPIC, fromBeginning: true });
      await consumer.run({
        eachMessage: async ({ topic, partition, message } : { topic : string, partition : object, message : any}) => {
          log(
            `kafka <- topic=${topic} grupo=${KAFKA_GROUP_ID} ` +
              `partition=${partition} offset=${message.offset} ` +
              `mensaje=${message.value.toString()}`
          );

          const mensaje= JSON.parse(message.value.toString());
          const pk = `${topic}-${partition}-${message.offset}`;

          // O.P El payload deja explicito el metodo HTTP y agrupa los datos en el body.
          const payload = {
            method: "POST",
            body: {
              id_pago: pk,
              origen: mensaje["origen"],
              monto: parseInt(mensaje["monto"]),
              fecha: new Date().toISOString(),
            },
          };
          console.log(payload);
          try {
            const resultado = await invokeLambda(payload);
            if (resultado.ok) {
              log(
                `lambda invocada: funcion=${getLambdaFunctionName()} pk=${pk} ` +
                  `respuesta=${JSON.stringify(resultado.response)}`
              );
            } else {
              // O.P La Lambda respondio con FunctionError; se registra para no perder el mensaje de vista.
              log(`error de la lambda: funcion=${getLambdaFunctionName()} pk=${pk} ${resultado.error}`);
            }
          } catch (err: any) {
            log(
              `error al invocar la lambda: funcion=${getLambdaFunctionName()} ` +
                `pk=${pk} ${err.message || err}`
            );
          }
        },
      });

      estadoKafka = "activo";
      log(
        `consumidor kafka activo: brokers=${KAFKA_BOOTSTRAP_SERVERS} ` +
          `topic=${KAFKA_TOPIC} grupo=${KAFKA_GROUP_ID}`
      );
      return;
    } catch (err: any) {
      estadoKafka = `reintentando (${attempt}/${maxAttempts})`;
      log(`kafka no disponible (intento ${attempt}/${maxAttempts}): ${err.message || err}`);
      await new Promise((resolve) => setTimeout(resolve, 5000));
    }
  }
  estadoKafka = "sin-conexion";
  log("kafka no disponible tras varios intentos; el health sigue en linea");
}

function startKafkaConsumer(): void {
  connectWithRetry().catch((err: any) => log(`error inesperado en consumidor kafka: ${err}`));
}

// O.P Exporta la funcion que llama server.ts (antes no existia module.exports).
module.exports = { startKafkaConsumer, getConsumerState };
