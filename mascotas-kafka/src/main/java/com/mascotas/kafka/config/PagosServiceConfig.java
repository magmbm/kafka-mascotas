package com.mascotas.kafka.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.mascotas.kafka.kafka.PagosService;

@Configuration 
public class PagosServiceConfig {
    
    @Bean 
    public PagosService pagosService() {
        return new PagosService(null, null);
    }
}
