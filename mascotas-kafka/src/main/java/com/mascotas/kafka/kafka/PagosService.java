package com.mascotas.kafka.kafka;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.springframework.kafka.support.SendResult;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.LinkedHashMap;


public class PagosService {
    
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String TOPIC= "pagos";
    private final ObjectMapper objectMapper;

    public PagosService(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate= kafkaTemplate;
        this.objectMapper= objectMapper;
    }


    public Map<String, Object> registrarPago(String monto) throws Exception {
        Map<String, String> payload = Map.of
            (
                "monto", monto.toString(),
                "origen", "citas"
            );
        String json = objectMapper.writeValueAsString(payload);
        Map<String, Object> response = new LinkedHashMap<>();

        try {
            SendResult<String, String> result = kafkaTemplate.send(TOPIC, json).get(10, TimeUnit.SECONDS);

            response.put("status", "enviado");
            response.put("topico", TOPIC);
            response.put("grupo", "pagos");
            response.put("particion", result.getRecordMetadata().partition());
            response.put("offset", result.getRecordMetadata().offset());
            response.put("monto", monto);

            return response;
        } catch (Exception e) {
            response.put("status" , "error durante el envio");
            response.put("topico", TOPIC);
            response.put("grupo", "pagos");

            return response;
        }

    }

    public Map<String, Object> registrarLogs(String logs) throws Exception {
        Map<String, String> payload = Map.of
            (
                "logs", logs.toString()
            );
        String json = objectMapper.writeValueAsString(payload);
        Map<String, Object> response = new LinkedHashMap<>();

        try {
            SendResult<String, String> result = kafkaTemplate.send(TOPIC, json).get(10, TimeUnit.SECONDS);

            response.put("status", "enviado");
            response.put("topico", TOPIC);
            response.put("grupo", "logs");
            response.put("particion", result.getRecordMetadata().partition());
            response.put("offset", result.getRecordMetadata().offset());
            response.put("logs", logs);

            return response;
        } catch (Exception e) {
            response.put("status" , "error durante el envio");
            response.put("topico", TOPIC);
            response.put("grupo", "logs");

            return response;
        }

    }
}
