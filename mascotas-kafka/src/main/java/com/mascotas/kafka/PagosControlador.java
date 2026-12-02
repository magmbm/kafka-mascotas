package com.mascotas.kafka;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.time.Instant;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mascotas.kafka.aws.LogsLambdaService;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;

//Trigger com

@RequestMapping ("api/pagos")
@RestController 
public class PagosControlador {


    static final String TOPIC = "pagos";
    private final LogsLambdaService logsLambdaService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String tabla= "pagos"; 
    private final DynamoDbClient dynamo;
    private final ObjectMapper objectMapper;

    private static final int MAX_LIMIT = 50;

    public PagosControlador (KafkaTemplate<String, String> kafkaTemplate, LogsLambdaService logsLambdaService, ObjectMapper objectMapper,
        @Value ("${app.dynamodb.region}") String region
    ) {
        this.objectMapper= objectMapper;
        this.dynamo = DynamoDbClient.builder().region(Region.of(region)).build();
        this.kafkaTemplate= kafkaTemplate;
        this.logsLambdaService= logsLambdaService;
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("estado", "operacional");
    }

    @PostMapping  ("/registrar")
    public Map<String, Object> registrarPago(@RequestParam(name = "monto", required = false) String monto) throws Exception {

        // payload JSON con metadatos (formato acordado, ver README)
        Map<String, String> payload = Map.of(
                "id_pago", "pagoID",
                "monto", monto.toString(),
                "origen", "citas",
                "fecha", Instant.now().toString());
        String json = objectMapper.writeValueAsString(payload);

        // envio sincronico (con timeout) para poder responder con particion/offset
        SendResult<String, String> result = kafkaTemplate.send(TOPIC, json).get(10, TimeUnit.SECONDS);

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", "enviado");
        response.put("topico", TOPIC);
        response.put("particion", result.getRecordMetadata().partition());
        response.put("offset", result.getRecordMetadata().offset());
        response.put("monto", monto);
        return response;
    }

    @PostMapping ("/logs/registrar")
    public ResponseEntity<String> registrarLog(@RequestBody String log) {
        // O.P Validar que el body recibido sea un objeto JSON antes de invocar la Lambda.
        try {
            JsonNode bodyJson = objectMapper.readTree(log);
            if (!bodyJson.isObject()) {
                return ResponseEntity.badRequest()
                        .contentType(MediaType.APPLICATION_JSON)
                        .body("{\"error\":\"El cuerpo de la peticion debe ser un objeto JSON\"}");
            }
        } catch (JsonProcessingException e) {
            return ResponseEntity.badRequest()
                    .contentType(MediaType.APPLICATION_JSON)
                    .body("{\"error\":\"El cuerpo de la peticion no contiene un JSON valido\"}");
        }

        String respuestaJson = logsLambdaService.invokeCrud("POST", null, log);
        System.out.println("Respuesta: ");
        System.out.println(respuestaJson);

        // O.P Propagar el statusCode/body que devuelve la Lambda (antes siempre era 201).
        try {
            JsonNode lambdaResponse = objectMapper.readTree(respuestaJson);
            if (lambdaResponse.hasNonNull("statusCode")) {
                int status = lambdaResponse.path("statusCode").asInt(201);
                JsonNode bodyNode = lambdaResponse.get("body");
                String body = bodyNode == null ? respuestaJson
                        : bodyNode.isTextual() ? bodyNode.asText()
                        : objectMapper.writeValueAsString(bodyNode);
                return ResponseEntity.status(status)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body);
            }
        } catch (JsonProcessingException ignored) {
            // La Lambda no devolvio un JSON con statusCode; se responde tal cual.
        }

        return ResponseEntity.status(201)
                .contentType(MediaType.APPLICATION_JSON)
                .body(respuestaJson);
    }

    @GetMapping ("/listar")
    public Map<String, Object> mensajes(@RequestParam (defaultValue = "10") int limit) {
        int n = Math.max(1, Math.min(limit, MAX_LIMIT));
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("limit", n);
        response.put(tabla, ultimos(tabla, n));
        return response;
    }

    private Object ultimos(String tabla, int n) {
        try {
            List<Map<String, AttributeValue>> items = new ArrayList<>();
            dynamo.scanPaginator(ScanRequest.builder().tableName(tabla).build())
                    .forEach(page -> items.addAll(page.items()));

            return items.stream()
                    .sorted(Comparator.comparing((Map<String, AttributeValue> i) -> str(i, "fecha")).reversed())
                    .limit(n)
                    .map(this::toMap)
                    .toList();
        } catch (Exception e) {
            // una tabla caida/sin permisos no tumba el resto de la respuesta
            return Map.of("error", String.valueOf(e.getMessage()));
        }
    }

    private Map<String, Object> toMap(Map<String, AttributeValue> item) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("pk", str(item, "id_pagos"));
        m.put("fecha", str(item, "monto"));
        m.put("origen", str(item, "origen"));
        // "mensaje" es el JSON publicado por la api: se extrae el texto si se puede
        String raw = str(item, "mensaje");
        try {
            JsonNode node = objectMapper.readTree(raw);
            m.put("mensaje", node.hasNonNull("mensaje") ? node.get("mensaje").asText() : raw);
        } catch (Exception e) {
            m.put("mensaje", raw);
        }
        return m;
    }

    private static String str(Map<String, AttributeValue> item, String key) {
        AttributeValue v = item.get(key);
        return v == null || v.s() == null ? "" : v.s();
    }

    //Changes for triggering actions
    //Po

}
