// O.P Marca el archivo como modulo para evitar colisiones de variables globales.
export {};

// O.P Lee la configuracion de las variables del compose en vez de tenerla hardcodeada.
const { Kafka } = require("kafkajs");
const { DynamoDBClient, PutItemCommand } = require("@aws-sdk/client-dynamodb");

const SERVICE_NAME = process.env.SERVICE_NAME || "consumer-pagos";
const KAFKA_BOOTSTRAP_SERVERS = process.env.KAFKA_BOOTSTRAP_SERVERS || "kafka:9092";
const KAFKA_GROUP_ID = process.env.KAFKA_GROUP_ID || "pagos";
const KAFKA_TOPIC = process.env.KAFKA_TOPIC || "pagos";
// O.P Alinea la region con la API (us-east-1); antes estaba fija en us-east-2.
const AWS_REGION = process.env.AWS_REGION || process.env.AWS_DEFAULT_REGION || "us-east-1";

const dynamoDBClient = new DynamoDBClient({ region: AWS_REGION });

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
          // O.P Persistencia idempotente: PK unica = topico-particion-offset.
          const pk = `${topic}-${partition}-${message.offset}`;
          const params = {
            TableName: KAFKA_GROUP_ID, // tabla con el nombre del grupo (pagos/notificaciones/analiticas)
            Item: {
              id_pago : { S : pk },
              //mensaje: { S: message.value.toString() },
              origen: { S: mensaje["origen"] },
              monto: { N: mensaje["monto"] },
              pk : { N : "4" }
              //fecha: { S: new Date().toISOString() },
            },
            ConditionExpression: "attribute_not_exists(id_pago)",
          };
          console.log(params);
          console.log(typeof message.value);
          console.log(message.value["origen"].toString());
          console.log(message.value.toString());
          try {
            await dynamoDBClient.send(new PutItemCommand(params));
            log(`guardado en dynamodb: tabla=${KAFKA_GROUP_ID} pk=${pk}`);
          } catch (err: any) {
            if (err.name === "ConditionalCheckFailedException") {
              log(`duplicado ignorado (idempotente): pk=${pk}`);
            } else {
              log(`error al guardar en dynamodb: ${err.message || err}`);
            }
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
