package com.example.amqp;

import com.example.amqp.config.properties.AmqpAppProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * Spring Boot 4.2 通用 AMQP 1.0 微服務基底專案進入點。
 */
@SpringBootApplication
@EnableConfigurationProperties(AmqpAppProperties.class)
public class AmqpModuleApplication {

    /**
     * 啟動應用程式。
     *
     * @param args 命令列參數
     */
    public static void main(String[] args) {
        SpringApplication.run(AmqpModuleApplication.class, args);
    }
}
