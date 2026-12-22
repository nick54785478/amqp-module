package com.example.amqp.config.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * OpenAPI 3 / Swagger UI 全域配置（Configuration Layer）。
 *
 * <p>集中註冊 OpenAPI 文件基本資訊，啟動後可透過 {@code /swagger-ui/index.html}
 * 與 {@code /v3/api-docs} 檢視 API 規格。</p>
 */
@Configuration
public class OpenApiConfiguration {

    /**
     * 建立專案 OpenAPI 規格基礎資訊 Bean。
     *
     * @return {@link OpenAPI} 設定實例
     */
    @Bean
    public OpenAPI amqpModuleOpenApi() {
        return new OpenAPI()
                .info(new Info()
                        .title("AMQP Module API")
                        .version("v1")
                        .description("Spring Boot 4.2 Generic AMQP 1.0 base project OpenAPI specification"));
    }
}
