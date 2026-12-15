package com.example.floodmonitor.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class ClockConfig {

    // Eine zentrale Uhr, damit Tests eine feste Uhr einsetzen können
    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }
}