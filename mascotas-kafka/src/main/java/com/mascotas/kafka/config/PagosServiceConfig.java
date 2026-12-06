package com.mascotas.kafka.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mascotas.kafka.kafka.PagosService;

@Configuration 
public class PagosServiceConfig {
    
    @Bean 
    public PagosService pagosService(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        return new PagosService(kafkaTemplate, objectMapper);
    }
}
