package com.rani.ai_agent.config;

import java.util.concurrent.Executor;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

/**
 * Core configuration enabling ingestion properties and background task execution.
 */
@Configuration
@EnableConfigurationProperties({IngestionProperties.class, QualityProperties.class, AgentProperties.class})
public class AppConfig {

    @Bean(name = "ingestionExecutor")
    public Executor ingestionExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(1);
        executor.setMaxPoolSize(2);
        executor.setQueueCapacity(16);
        executor.setThreadNamePrefix("ingestion-");
        executor.initialize();
        return executor;
    }

    @Bean(name = "transformationExecutor")
    public Executor transformationExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(1);
        executor.setMaxPoolSize(2);
        executor.setQueueCapacity(16);
        executor.setThreadNamePrefix("transform-");
        executor.initialize();
        return executor;
    }
}
