// O.P Directorio propio para la conexion con AWS Lambda (reemplaza la conexion directa a DynamoDB).
export {};

const { LambdaClient, InvokeCommand } = require("@aws-sdk/client-lambda");

// O.P Misma region que el resto del stack (API/EC2); configurable por variable de entorno.
const AWS_REGION = process.env.AWS_REGION || process.env.AWS_DEFAULT_REGION || "us-east-1";

// O.P Nombre de la funcion Lambda; por defecto usa la misma que la API Java (post_logs).
const LAMBDA_FUNCTION_NAME = process.env.LAMBDA_PAGOS || "post_pagos";

const lambdaClient = new LambdaClient({ region: AWS_REGION });

type LambdaResult = {
  ok: boolean;
  response?: unknown;
  error?: string;
};

// O.P Expone el nombre configurado para reutilizarlo en los logs del consumidor.
function getLambdaFunctionName(): string {
  return LAMBDA_FUNCTION_NAME;
}

// O.P Invoca la Lambda de forma sincrona (RequestResponse) y devuelve su respuesta ya parseada.
async function invokeLambda(payload: Record<string, unknown>): Promise<LambdaResult> {
  const command = new InvokeCommand({
    FunctionName: LAMBDA_FUNCTION_NAME,
    InvocationType: "RequestResponse",
    Payload: Buffer.from(JSON.stringify(payload)),
  });

  const result = await lambdaClient.send(command);
  const raw = result.Payload ? Buffer.from(result.Payload).toString("utf-8") : "";

  // O.P Intenta parsear el JSON de respuesta; si no lo es, conserva el texto plano.
  let parsed: unknown = raw || null;
  if (raw) {
    try {
      parsed = JSON.parse(raw);
    } catch {
      parsed = raw;
    }
  }

  // O.P FunctionError indica que la Lambda termino con error aunque AWS respondiera 200.
  if (result.FunctionError) {
    return {
      ok: false,
      error: `FunctionError=${result.FunctionError} respuesta=${raw || "(vacia)"}`,
    };
  }

  return { ok: true, response: parsed };
}

module.exports = { invokeLambda, getLambdaFunctionName };
