# Spring Boot 4.2.0 通用 AMQP 1.0（方案 B）詳細實作與生產強化設計文件

> **依據文件**：[amqp-1.0-design.md](./amqp-1.0-design.md)（定案方向：方案 B — 通用 AMQP 1.0）  
> **目標模組**：`amqp-module`（單一 Maven 模組）  
> **技術基準**：Spring Boot `4.2.0` / Spring AMQP `4.2.0`（`spring-amqp-client`） / Apache Qpid ProtonJ2 / Java `17`（相容 JDK 17–25）  
> **文件狀態**：核心六角形架構已落地（Baseline Implemented）；進階生產強化項目列為選配藍圖（Production Hardening Roadmap）

---

## 1. 文件目的與落地現況盤點

### 1.1 文件目的

[amqp-1.0-design.md](./amqp-1.0-design.md) 已確定採用 **方案 B：通用 AMQP 1.0（`spring-boot-starter-amqp` / Apache Qpid ProtonJ2）**，以單一程式碼庫支援所有標準 AMQP 1.0 Broker（RabbitMQ 4.x、ActiveMQ Artemis、Azure Service Bus、Solace 等）。

本文件分為兩大主軸：
1. **已落地之方案 B 核心設計**：完整記錄目前 `amqp-module` 依循 DDD + 六角形架構（`AGENTS.md`）落地的 Port-Adapter、雙軌事件出站、Scoped 入站分派、事件日誌與 `Transfer + Account` SAGA 範例。
2. **選配生產強化藍圖（Production Hardening Roadmap）**：針對微服務正式上線所需之 Bean Validation、重試與 DLQ 雙層防護、消費冪等、ProtonJ2 Reconnect / TLS、Actuator / Micrometer 可觀測性、多 Broker Profile 與 Testcontainers 容器整合測試，提供可直接銜接現有分層的設計規範。

### 1.2 現況與生產強化差距盤點（Implemented vs. Roadmap）

| 面向 | 目前已落地實作（Implemented） | 選配生產強化目標（Production Roadmap） |
| :--- | :--- | :--- |
| **架構與分層** | 完整 DDD + Hexagonal Architecture（`config/`、`domain/`、`application/`、`infrastructure/`、`presentation/`），遵循 `AGENTS.md` 十大命名與純淨領域規範 | 各微服務引入基底後，依各自 Bounded Context 擴充 Aggregate 與專屬 Scoped Listener |
| **依賴配置** | `spring-boot-starter-amqp`、`spring-boot-starter-webmvc`、`spring-boot-starter-data-jpa`、`h2`、`spring-boot-h2console`、`springdoc-openapi-starter-webmvc-ui:3.3.0`、`lombok` 及對應 test starter | 選配引入 `spring-boot-starter-validation`、`spring-boot-starter-actuator`，測試期引入 Testcontainers（RabbitMQ 4 + Artemis） |
| **屬性設定** | `AmqpAppProperties` 集中聚合 `destination`、`sendTimeout`、`durable` 與 `domainEvents`（`routes` + `priorities` 並驗證 0–9 範圍） | 擴充 `dlqDestination`、`consumer`（重試/冪等/手動 ACK）、`reconnect` 並搭配 `@Validated` 啟動期校驗 |
| **出站發送端** | `AmqpMessageProducer` 封裝 `AmqpClient`，支援同步逾時 `send()` 與非同步 `sendAsync()`、AMQP 1.0 `priority`（0–9）、`durable`、`AmqpMessageHeaders` 與 `MessagePublishException`；同時服務 `BaseEvent`（`MessagePublisherAdapter`）與 `DomainEvent`（`DomainEventAmqpPublisher` + `AFTER_COMMIT` + `EventLogRecorder`） | 掛載 Micrometer 發送計數與耗時 Timer、串聯分散式 Tracing / MDC |
| **REST API 與異常** | `AccountController`、`TransferController`、`EventLogController` 搭配 OpenAPI 3 Swagger UI；`presentation/advice/GlobalExceptionHandler` 統一回傳 RFC 9457 `ProblemDetail`（`400`/`404`/`409`/`503`） | 補齊 Request Resource 的 Bean Validation（`@Valid` / `@NotBlank` / `@Positive`） |
| **入站消費端** | `presentation/listener/{shared,account,transfer}/` 採 Scoped `InboundEventDispatcher` 策略工廠模式，已設定 `default-requeue-rejected: false` 防止毒藥訊息無限重投 | 補齊 `MessageDeduplicator`（冪等去重）、受控重試 `adviceChain`、自訂 `AmqpConsumerErrorHandler`、必要佇列切換手動 `AmqpAcknowledgment` |
| **錯誤處理與 DLQ** | 已停用預設無限重投（`default-requeue-rejected: false`），異常會觸發 AMQP Reject | 建立暫時性/永久性錯誤分類、Broker 原生 DLQ（如 RabbitMQ Quorum Queue + `x-dead-letter-exchange` + `x-delivery-limit`）與應用層 Fallback DLQ（`DlqMessagePublisher`）雙層防護 |
| **連線韌性與安全** | 明文 TCP `5672` + 帳密環境變數注入（`AMQP_HOST`、`AMQP_PORT`、`AMQP_USERNAME`、`AMQP_PASSWORD`） | 透過 `ConnectionOptionsCustomizer` 配置 ProtonJ2 Reconnect、Idle Timeout 與 Spring Boot SSL Bundles（AMQPS `5671`） |
| **多 Broker 適配** | 提供 `docker-compose/rabbitmq/docker-compose.yml` 並將拓撲外部化為 `definitions.json` / `definitions.minimal.json` | 補齊 `application-rabbitmq.yml`、`application-artemis.yml`、`application-servicebus.yml` 與 `docker-compose/artemis/docker-compose.yml` |
| **可觀測性** | SLF4J 結構化關鍵欄位日誌 + H2 `event_logs` 領域事件軌跡表（`GET /api/event-logs`） | 整合 Actuator Health Probes、Micrometer 收發/失敗/延遲指標與 MDC 上下文自動綁定 |
| **測試覆蓋** | 5 個測試類別、20 個離線測試全數綠燈（Context 裝配、`MessagePublisherAdapter`、`TransferSagaUseCase`、`InboundEventDispatcher`、`TransferSagaIntegrationTest`） | 補齊 `@WebMvcTest` Controller Slice 測試與 Testcontainers（RabbitMQ 4.x + Artemis）`*IT.java` 端到端容器測試 |

---

## 2. 系統架構與套件分層設計

### 2.1 端到端訊息流架構（已落地核心 + 選配強化掛載點）

```mermaid
flowchart LR
    subgraph Inbound["Presentation Layer (Inbound)"]
        API["REST Controllers\n(Account / Transfer / EventLog)"]
        Listener["@AmqpListener\n(AccountSaga / TransferSagaReply)"]
        Dispatcher["Scoped InboundEventDispatcher"]
    end

    subgraph Core["Application & Domain Layer"]
        UseCase["UseCases / Command & Query Services"]
        Agg["Domain Aggregates\n(Account / Transfer)"]
        OutPort["Outbound Ports\n(MessagePublisherPort / *RepositoryPort)"]
    end

    subgraph Outbound["Infrastructure Layer (Outbound)"]
        Repo["*RepositoryAdapter + Rich JPA Entity"]
        DomainPub["DomainEventAmqpPublisher\n(EventLogRecorder + AFTER_COMMIT)"]
        MsgAdapter["MessagePublisherAdapter"]
        Producer["AmqpMessageProducer\n(AmqpClient / Qpid ProtonJ2)"]
        DlqPub["[Roadmap] DlqMessagePublisher"]
    end

    Broker["AMQP 1.0 Broker\n(RabbitMQ 4.x / Artemis / Azure SB)"]

    API --> UseCase
    UseCase --> Agg
    UseCase --> OutPort
    OutPort --> Repo --> DomainPub --> Producer
    OutPort --> MsgAdapter --> Producer
    Producer -->|AMQP 1.0 / AMQPS| Broker

    Broker -->|Delivery + Link Credits| Listener
    Listener -->|"[Roadmap] Dedup / ErrorHandler"| Dispatcher --> UseCase
    Listener -.->|"[Roadmap] Non-Retryable / Exhausted"| DlqPub -.-> Broker
```

### 2.2 發送確認與消費 Settlement 時序

```mermaid
sequenceDiagram
    participant App as UseCase / RepositoryAdapter
    participant Pub as DomainEventAmqpPublisher / MessagePublisherAdapter
    participant Prod as AmqpMessageProducer (AmqpClient)
    participant Broker as AMQP 1.0 Broker
    participant List as @AmqpListener + InboundEventDispatcher
    participant UC as Target UseCase

    App->>Pub: publish(DomainEvent / BaseEvent)
    Note over Pub: DomainEvent 先於同交易寫入 event_logs，<br/>並於 AFTER_COMMIT 後派送
    Pub->>Prod: send(AmqpOutboundMessage)
    Prod->>Broker: AMQP 1.0 Transfer Frame (messageId, priority, durable, headers)
    Broker-->>Prod: Disposition (Accepted / Rejected)
    Prod-->>Pub: CompletableFuture<Boolean> (within sendTimeout)

    Broker->>List: Delivery (within initialCredits)
    List->>List: 依 x-event-name 查找 Scoped Handler
    List->>UC: 轉換 Command 並執行業務邏輯
    alt Success
        List->>Broker: Settlement: ACCEPTED
    else Failure (default-requeue-rejected: false)
        Note over List,Broker: [Roadmap] 暫時性失敗經 AdviceChain 重試；<br/>耗盡或永久性錯誤轉入原生 DLX 或 Fallback DLQ
        List->>Broker: Settlement: REJECTED (No Requeue)
    end
```

### 2.3 專案目錄與套件結構（對齊 `AGENTS.md` 六角形分層）

維持單一 Maven 模組 `amqp-module`，實際分層與選配強化元件落點如下：

```text
amqp-module/
├── pom.xml
├── docker-compose/
│   ├── rabbitmq/
│   │   ├── docker-compose.yml               # RabbitMQ 4.x（amqp-rabbitmq4.x）
│   │   ├── definitions.json                 # 完整 SAGA 拓撲定義
│   │   └── definitions.minimal.json         # 空白帳號定義（手動建置練習用）
│   └── artemis/                             # [Roadmap] ActiveMQ Artemis Compose
│       └── docker-compose.yml
├── doc/
│   ├── architecture/                        # 編排 vs. 編舞、入站事件分派架構決策
│   ├── design/
│   │   ├── amqp-1.0-design.md               # 技術選型與架構總覽
│   │   ├── amqp-1.0-plan-b-design.md        # 本文件：方案 B 實作與生產強化藍圖
│   │   ├── event-architecture-design.md     # BaseEvent vs. DomainEvent 雙軌設計
│   │   ├── inbound-event-dispatcher-design.md
│   │   ├── saga-domain-event-example.md
│   │   └── saga-flows/
│   ├── guide/
│   │   └── eda-publish-consume-guide.md
│   ├── knowledge/
│   │   └── amqp-priority.md
│   └── testing/
└── src/
    ├── main/
    │   ├── java/com/example/amqp/
    │   │   ├── AmqpModuleApplication.java
    │   │   ├── config/                      # Configuration Layer（全域配置集中存放）
    │   │   │   ├── AmqpAppProperties.java            # [Implemented] 聚合設定屬性（含 domainEvents）
    │   │   │   ├── AmqpConfiguration.java            # [Implemented] AmqpMessageProducer / Assemblers
    │   │   │   ├── SagaConfiguration.java            # [Implemented] Scoped Dispatchers 與 Handler 註冊
    │   │   │   ├── OpenApiConfiguration.java         # [Implemented] OpenAPI 3 文件設定
    │   │   │   ├── AmqpClientConfiguration.java      # [Roadmap] ConnectionOptionsCustomizer / Reconnect
    │   │   │   └── AmqpListenerConfiguration.java    # [Roadmap] ErrorHandler / Retry AdviceChain
    │   │   ├── domain/                      # Domain Layer（Pure Java，零 Spring / JPA / Lombok）
    │   │   │   ├── shared/event/DomainEvent.java
    │   │   │   ├── account/                          # Account Aggregate（root/entity/vo/event/exception）
    │   │   │   └── transfer/                         # Transfer Aggregate（root/vo/event/exception）
    │   │   ├── application/                 # Application Layer（UseCases, Ports, Contracts, Services）
    │   │   │   ├── contract/                         # command/query/dto/event(BaseEvent, EventPriority)
    │   │   │   ├── port/in/                          # *UseCase
    │   │   │   ├── port/out/                         # MessagePublisherPort, *RepositoryPort
    │   │   │   ├── service/                          # *CommandService, *QueryService
    │   │   │   ├── assembler/                        # *DtoAssembler
    │   │   │   └── exception/                        # InvalidMessageCommandException, MessagePublishException
    │   │   ├── infrastructure/              # Infrastructure Layer（Outbound Adapters）
    │   │   │   ├── messaging/
    │   │   │   │   ├── assembler/                    # PublishMessageAssembler, DomainEventAssembler
    │   │   │   │   ├── constant/                     # AmqpMessageHeaders
    │   │   │   │   ├── payload/                      # AmqpMessagePayload, AmqpOutboundMessage
    │   │   │   │   ├── producer/                     # AmqpMessageProducer (+ [Roadmap] DlqMessagePublisher)
    │   │   │   │   ├── publisher/                    # DomainEventAmqpPublisher
    │   │   │   │   └── metrics/                      # [Roadmap] AmqpMetricsRecorder
    │   │   │   ├── persistence/                      # account/, transfer/, eventlog/（Rich JPA Entity，無 Mapper）
    │   │   │   └── adapter/                          # package-private @Component Outbound Adapters
    │   │   └── presentation/                # Presentation Layer（Inbound Adapters）
    │   │       ├── controller/                       # AccountController, TransferController, EventLogController
    │   │       ├── advice/                           # GlobalExceptionHandler（RFC 9457 ProblemDetail）
    │   │       ├── listener/
    │   │       │   ├── shared/                       # InboundEventHandler, InboundEventDispatcher (+ [Roadmap] MessageDeduplicator)
    │   │       │   ├── account/                      # AccountSagaAmqpListener, AccountSagaEventHandler
    │   │       │   └── transfer/                     # TransferSagaReplyAmqpListener, TransferSagaReplyEventHandler
    │   │       ├── resource/                         # in/ (V+N+Resource), out/ (N+Ved+Resource)
    │   │       └── assembler/                        # *ResourceAssembler
    │   └── resources/
    │       ├── application.yml                       # [Implemented] 共通預設與領域事件路由表
    │       ├── application-rabbitmq.yml              # [Roadmap] RabbitMQ 4.x Profile
    │       ├── application-artemis.yml               # [Roadmap] ActiveMQ Artemis Profile
    │       └── application-servicebus.yml            # [Roadmap] Azure Service Bus TLS + SAS Profile
    └── test/
        ├── java/com/example/amqp/
        │   ├── AmqpModuleApplicationTests.java                       # [Implemented]
        │   ├── application/service/TransferSagaUseCaseTest.java      # [Implemented]
        │   ├── infrastructure/adapter/MessagePublisherAdapterTest.java # [Implemented]
        │   ├── infrastructure/adapter/TransferSagaIntegrationTest.java # [Implemented]
        │   ├── presentation/listener/shared/InboundEventDispatcherTest.java # [Implemented]
        │   └── integration/                                          # [Roadmap] Testcontainers *IT.java
        │       ├── RabbitMqAmqp10IT.java
        │       └── ArtemisAmqp10IT.java
        └── resources/
            └── application-test.yml
```

---

## 3. Maven 依賴與禁止事項

### 3.1 目前已引入依賴 vs. 選配生產強化依賴

目前 `pom.xml` 已包含 Spring Boot `4.2.0` 的 `spring-boot-starter-amqp`、`spring-boot-starter-webmvc`、`spring-boot-starter-data-jpa`、`h2`、`spring-boot-h2console`、`springdoc-openapi-starter-webmvc-ui:3.3.0`、`lombok`、`spring-boot-configuration-processor` 以及 `amqp-test` / `webmvc-test`。

進入生產強化階段時，可按需追加以下選配依賴：

```xml
<!-- [Roadmap] 請求與 ConfigurationProperties Bean Validation -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-validation</artifactId>
</dependency>

<!-- [Roadmap] 健康檢查、Micrometer 指標與優雅停機探針 -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>

<!-- [Roadmap] Testcontainers 雙 Broker 真實容器整合測試 -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-testcontainers</artifactId>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>testcontainers-junit-jupiter</artifactId>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>testcontainers-rabbitmq</artifactId>
    <scope>test</scope>
</dependency>
```

> **編譯與測試插件建議**：將 `*IT.java`（容器整合測試）交由 `maven-failsafe-plugin` 在 `verify` 階段執行（或以 JUnit `@Tag("integration")` 隔離），確保無 Docker 環境下執行 `.\mvnw.cmd test` 仍可 100% 離線通過。

### 3.2 架構邊界與明確禁止事項

1. **禁止引入** `spring-boot-starter-rabbitmq`（AMQP 0.9.1）與 `spring-boot-starter-amqp-rabbitmq`（RabbitMQ 原生 AMQP 1.0），避免多個 Starter 並存導致 Bean 名稱與設定前綴混亂。
2. **禁止依賴** `RabbitAdmin`、`RabbitTemplate`、`RabbitAmqpAdmin` 等 RabbitMQ 專屬類別，確保業務層 100% 保持 Broker-Agnostic。
3. **禁止使用** `Jackson2JsonMessageConverter`（Spring Boot 4 已轉向 Jackson 3 `tools.jackson.databind.json.JsonMapper` 與 `JacksonJsonMessageConverter`）。
4. **嚴守 DDD 邊界（`AGENTS.md`）**：`domain/` 層禁止引入任何 Spring、JPA、Jackson、AMQP 或 Lombok 註解；Port 介面禁止傳遞 ORM 實體或 HTTP / AMQP 技術物件。

---

## 4. 配置模型與多 Broker 適配設計

### 4.1 應用程式強型別配置（`AmqpAppProperties`）

**目前已落地版本**（見 [AmqpAppProperties.java](../../src/main/java/com/example/amqp/config/properties/AmqpAppProperties.java)）集中管理預設目標、逾時、持久化與領域事件路由／優先級：

```java
@ConfigurationProperties(prefix = "app.amqp")
public record AmqpAppProperties(
        String destination,
        Duration sendTimeout,
        Boolean durable,
        DomainEventProperties domainEvents
) {
    public record DomainEventProperties(
            Map<String, String> routes,
            Map<String, Integer> priorities // 建構期驗證 0–9 範圍
    ) { ... }
}
```

**[Roadmap] 生產強化擴充建議**：引入 `spring-boot-starter-validation` 後，可於 `AmqpAppProperties` 加上 `@Validated` 並追加以下巢狀群組：
- `dlqDestination`：應用層 Fallback DLQ 目標位址。
- `consumer`：`manualAck`、`maxRetries`、`initialBackoff`、`idempotencyEnabled`、`idempotencyTtl`、`publishToDlqOnFailure`。
- `reconnect`：`enabled`、`maxAttempts`（`-1` 代表持續重連）、`initialDelay`、`maxDelay`。

### 4.2 `application.yml` 生產強化項目對照

目前 [application.yml](../../src/main/resources/application.yml) 已落地 `completion-timeout: 30s`、`initial-credits: 50`、`default-requeue-rejected: false`、`graceful-shutdown-period: 30s` 與 `app.amqp.domain-events.*`。正式上線時建議補充以下優雅停機與探針配置：

```yaml
spring:
  lifecycle:
    # 必須大於 spring.amqp.listener.graceful-shutdown-period (30s)
    timeout-per-shutdown-phase: 35s

server:
  shutdown: graceful

management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
  endpoint:
    health:
      probes:
        enabled: true
      show-details: when_authorized
```

### 4.3 多 Broker Profile 與位址慣例對照

方案 B 的核心優勢是**僅切換設定檔與環境變數即可更換底層 AMQP 1.0 Broker**。各 Broker 差異整理如下：

| 項目 | RabbitMQ 4.x (`rabbitmq` profile) | ActiveMQ Artemis (`artemis` profile) | Azure Service Bus (`servicebus` profile) |
| :--- | :--- | :--- | :--- |
| **預設埠號** | `5672` (AMQP) / `5671` (AMQPS) | `5672` / `5671` | `5671`（強制 TLS） |
| **主佇列 / 交換機位址** | `/queues/<queue>` 或 `/exchanges/<ex>/<rk>` | `<queue>` / `<address>` | `<queue>` / `<topic>` |
| **DLQ 位址** | `/queues/demo.message.dlq` | `DLQ` 或 `demo.message.dlq` | 原生 `$deadletterqueue`（應用層無需手動轉發） |
| **佇列建立方式** | 預先建立（`definitions.json` / `rabbitmqadmin` / Terraform） | 支援自動建立或 `broker.xml` 預建 | IaC（Bicep / Terraform / Azure CLI）預建 |
| **認證方式** | Username / Password（PLAIN / EXTERNAL） | Username / Password | SAS Policy Name（username）+ SAS Key（password） |
| **特殊注意** | 建議使用 Quorum Queue + `x-delivery-limit` | `address-settings` 可設定 `max-delivery-attempts` | `publish-to-dlq-on-failure` 設為 `false`，交由 Broker 原生 DLQ 處理 |

#### [Roadmap] Profile 範例：`application-artemis.yml`

```yaml
spring:
  amqp:
    port: ${AMQP_PORT:5672}
    username: ${AMQP_USERNAME:artemis}
    password: ${AMQP_PASSWORD:artemis}

app:
  amqp:
    destination: ${AMQP_DESTINATION:demo.message.queue}
```

#### [Roadmap] Profile 範例：`application-servicebus.yml`

```yaml
spring:
  amqp:
    host: ${AMQP_HOST} # e.g. my-namespace.servicebus.windows.net
    port: 5671
    username: ${AMQP_USERNAME} # SharedAccessKeyName
    password: ${AMQP_PASSWORD} # SharedAccessKey
    ssl:
      enabled: true

app:
  amqp:
    destination: ${AMQP_DESTINATION:demo.message.queue}
```

### 4.4 [Roadmap] 連線與客戶端程式化客製（`config/AmqpClientConfiguration`）

利用 Spring Boot 4.2 提供的 `ConnectionOptionsCustomizer` 與 `AmqpClientCustomizer`，在不破壞自動裝配的前提下微調 Qpid ProtonJ2 行為（放置於 `config/` 層）：

```java
package com.example.amqp.config;

import org.springframework.boot.amqp.autoconfigure.AmqpClientCustomizer;
import org.springframework.boot.amqp.autoconfigure.ConnectionOptionsCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class AmqpClientConfiguration {

    @Bean
    ConnectionOptionsCustomizer protonReconnectAndIdleCustomizer() {
        return options -> {
            // 配置 AMQP 1.0 心跳與閒置逾時，及早偵測半開連線（Half-Open TCP）
            options.idleTimeout(60_000L);
            options.reconnectEnabled(true);
            options.reconnectOptions()
                    .reconnectDelay(1_000L)
                    .maxReconnectDelay(30_000L)
                    .useReconnectBackOff(true)
                    .reconnectBackOffMultiplier(2.0d)
                    .maxReconnectAttempts(-1);
        };
    }

    @Bean
    AmqpClientCustomizer amqpClientCustomizer(AmqpAppProperties properties) {
        return builder -> builder
                .defaultToAddress(properties.destination())
                .completionTimeout(properties.sendTimeout());
    }
}
```

---

## 5. 訊息契約、標頭規範與序列化設計

### 5.1 出站封裝結構（`AmqpMessagePayload` + `AmqpOutboundMessage`）

本專案嚴格分離「JSON Body 載體」與「AMQP 1.0 協定標頭／傳輸屬性」，避免重複傳輸與框架侵入：

- **`AmqpMessagePayload`**（見 [AmqpMessagePayload.java](../../src/main/java/com/example/amqp/infrastructure/messaging/contract/payload/AmqpMessagePayload.java)）：
  ```java
  public record AmqpMessagePayload(
          String id,              // 全域唯一 UUID，同步寫入 AMQP 1.0 message-id
          String targetId,        // 外部業務目標代碼（同步寫入 x-target-id）
          int priority,           // AMQP 1.0 標準優先級（0–9，預設 4，數值越大越優先）
          int schemaVersion,      // 結構版本，預設 1
          String correlationId,   // 關聯追蹤 ID（SAGA 場景對應 sagaId）
          Object payload,         // 業務事件本體（BaseEvent 或 DomainEvent）
          Instant createdAt       // 產生時間（UTC ISO-8601）
  ) { ... }
  ```
- **`AmqpOutboundMessage`**：組合 `destination`、`body`（`AmqpMessagePayload`）、獨立 `headers` Map 與單筆 `durable` 覆寫旗標。

### 5.2 AMQP 1.0 標準屬性與自訂標頭對照（`AmqpMessageHeaders`）

| 欄位 | AMQP 1.0 位置 | 鍵名 / API | 狀態 | 說明 |
| :--- | :--- | :--- | :--- | :--- |
| 訊息唯一 ID | Properties Section | `message-id` (`.messageId(...)`) | 已落地 | 與 `payload.id()` 一致，用於去重與追蹤 |
| 持久化標記 | Header Section | `durable` (`.durable(...)`) | 已落地 | 確保 Broker 重啟後不遺失佇列中訊息 |
| 優先級 | Header Section | `priority` (`.priority(...)`) | 已落地 | AMQP 1.0 標準 0–9 優先級（補償／失敗事件可配置為 9） |
| 內容格式 | Properties Section | `content-type` | 已落地 | 由 `JacksonJsonMessageConverter` 自動設定 `application/json` |
| 目標業務代碼 | Application Properties | `x-target-id` | 已落地 | 對應 `AmqpMessageHeaders.TARGET_ID` |
| 結構版本 | Application Properties | `x-schema-version` | 已落地 | 對應 `AmqpMessageHeaders.SCHEMA_VERSION` |
| 關聯追蹤 ID | Application Properties | `x-correlation-id` | 已落地 | 對應 `AmqpMessageHeaders.CORRELATION_ID` |
| SAGA 追蹤 ID | Application Properties | `x-saga-id` | 已落地 | 對應 `AmqpMessageHeaders.SAGA_ID` |
| 事件名稱 | Application Properties | `x-event-name` | 已落地 | 對應 `AmqpMessageHeaders.EVENT_NAME`（如 `TransferRequestedEvent`），供消費端 `InboundEventDispatcher` 精準路由，不污染 Domain Model |
| 錯誤診斷（DLQ） | Application Properties | `x-original-destination`、`x-error-class`、`x-error-message`、`x-failed-at` | Roadmap | 僅寫入 Fallback DLQ 訊息，供事後排障與重放（Replay） |

### 5.3 序列化設計

- **預設序列化器**：直接使用 Spring Boot 4.2 自動裝配的 `JacksonJsonMessageConverter`（底層為 Jackson 3 `tools.jackson.databind.json.JsonMapper`）。
- **跨語言 / 多服務相容設計**：
  - 所有時間欄位統一採 `Instant`（UTC ISO-8601 字串），不依賴本機時區。
  - 消費端統一以純資料載體 `ReceiveInboundEventResource` 接收，再由 Scoped `InboundEventDispatcher` 依 `x-event-name` 轉交對應 Assembler 解析 `payload`，避免依賴 Java 專屬 `__TypeId__` Header 造成跨微服務類別路徑耦合。

---

## 6. 發送端與雙軌出站設計

### 6.1 統一發信機（`AmqpMessageProducer`）

見 [AmqpMessageProducer.java](../../src/main/java/com/example/amqp/infrastructure/messaging/producer/AmqpMessageProducer.java)，已具備以下生產級特性：
1. **同步逾時確認（`send(AmqpOutboundMessage)`）**：於 `app.amqp.send-timeout` 內阻塞等待 Broker AMQP 1.0 Disposition；若回傳非 `true`、逾時或中斷，統一拋出 `MessagePublishException`。
2. **非同步發送（`sendAsync(AmqpOutboundMessage)`）**：搭配 `.orTimeout(...)` 與 `CompletionException` 拆解，適合高吞吐批次發布。
3. **雙軌事件共軌出口**（詳見 [event-architecture-design.md](./event-architecture-design.md)）：
   - **`BaseEvent` 路徑**：Application Service 透過 `MessagePublisherPort` → `MessagePublisherAdapter` → `PublishMessageAssembler` → `AmqpMessageProducer`。
   - **`DomainEvent` 路徑**：`*RepositoryAdapter` 持久化 Aggregate 後交由 `DomainEventAmqpPublisher`：先於**同一資料庫交易內**透過 `EventLogRecorder` 寫入 `event_logs`，再於交易 `AFTER_COMMIT` 後透過 `DomainEventAssembler`（查詢 `AmqpAppProperties.domainEvents`）交由 `AmqpMessageProducer` 發送；若交易回滾，保證零幽靈日誌與零幽靈訊息。

### 6.2 REST API 與統一錯誤回應

- 現有對外端點由 `AccountController`、`/api/transfers`（`TransferController`）與 `/api/event-logs`（`EventLogController`）提供，並透過 SpringDoc OpenAPI 3（`/swagger-ui.html`）公開規格。
- 表現層錯誤統一由 `presentation/advice/GlobalExceptionHandler` 攔截並轉換為標準 RFC 9457 `ProblemDetail`：
  - `400 Bad Request`：非法輸入參數或領域驗證失敗（如 `InvalidAccountException`、`InvalidTransferException`、`InvalidMessageCommandException`）。
  - `404 Not Found`：`AccountNotFoundException`、`TransferNotFoundException`。
  - `409 Conflict`：領域狀態機衝突（`InvalidTransferStateException`）。
  - `503 Service Unavailable`：`MessagePublishException`（Broker 不可達、逾時或拒收）。

---

## 7. 消費端、流量控制與 Settlement 設計

### 7.1 Scoped 入站分派模式（已落地）

為避免所有微服務或 SAGA 的事件混雜於單一巨型分派器，本專案於 `presentation/listener/` 採 **Scoped `InboundEventDispatcher`** 設計（詳見 [inbound-event-dispatcher-design.md](./inbound-event-dispatcher-design.md) 與 [inbound-event-dispatching-architecture.md](../architecture/inbound-event-dispatching-architecture.md)）：

- `presentation/listener/shared/`：通用合約 `InboundEventHandler` 與泛型/受限作用域分派引擎 `InboundEventDispatcher`。
- `presentation/listener/account/`：`AccountSagaAmqpListener` 監聽 `/queues/account.saga.queue`，僅綁定實作 `AccountSagaEventHandler` 的處理器。
- `presentation/listener/transfer/`：`TransferSagaReplyAmqpListener` 監聽 `/queues/transfer.saga.reply.queue`，僅綁定實作 `TransferSagaReplyEventHandler` 的處理器。

### 7.2 兩種 Settlement 模式策略

`spring-amqp-client` 透過 `AmqpMessageListenerContainer` 提供兩種確認機制：

| 模式 | 設定方式 | 行為說明 | 適用場景 |
| :--- | :--- | :--- | :--- |
| **自動確認（預設，目前採用）** | `autoAccept = true` + `default-requeue-rejected: false` | Listener 正常返回即自動 `ACCEPTED`；拋出異常（重試耗盡後）交由 `ErrorHandler` 並 `REJECTED`（不重回原佇列） | 大多數同步業務處理與 SAGA 回覆處理，程式碼簡潔 |
| **手動確認（選配）** | `@AmqpListener(autoAccept = "false")` 並注入 `AmqpAcknowledgment` | 業務程式顯式呼叫 `acknowledgment.acknowledge(Status.ACCEPTED / REJECTED / REQUEUE)` | 需依細粒度業務狀態決定重投或丟棄、或與外部系統協調確認之關鍵流程 |

### 7.3 AMQP 1.0 Link Credit 與流量控制（Backpressure）

AMQP 1.0 採用基於 **Credit（信用額度）** 的拉取式流控，與傳統推送模型不同：

- **`spring.amqp.listener.initial-credits`**（目前預設 `50`）：控制每個 Receiver Link 最多可預先緩衝的未確認訊息數量。
  - 若業務處理耗時長（如呼叫外部 API 需 200ms+）或重視高優先級訊息即時插隊（如補償事件 Priority `9`），建議調低 `initial-credits`（例如 `5`–`20`，詳見 [amqp-priority.md](../knowledge/amqp-priority.md)）。
  - 若為輕量高吞吐處理，可調高至 `100`–`200` 以減少網路往返。
- **`spring.amqp.listener.concurrency`**：每實例併行 Receiver 數，應配合下游資料庫連線池大小調整。
- **`spring.amqp.listener.graceful-shutdown-period`**（目前 `30s`）：正式環境須搭配 `spring.lifecycle.timeout-per-shutdown-phase: 35s`，確保停機時先停止發放新 Credit、處理完 In-Flight 訊息後再關閉連線。

### 7.4 [Roadmap] 消費冪等性設計（Idempotency）

AMQP 1.0 提供 **At-Least-Once** 投遞保證（例如消費者處理完成但送出 `Accepted` 前斷線時，Broker 會重送訊息）。

在生產強化階段，可於 `presentation/listener/shared/`（或 Application Outbound Port）導入 `MessageDeduplicator` 機制（目前 `Account` 範例已於領域層透過 `AccountTransaction` 檢查 `transferId` 實作業務冪等；通用訊息級去重則作為可插拔元件）：

```java
public interface MessageDeduplicator {
    /**
     * 嘗試標記 messageId 為已處理。
     * @return true 表示首次處理；false 表示重複訊息應略過。
     */
    boolean tryAcquire(String messageId);

    /**
     * 當暫時性處理失敗需重試時釋放鎖定，允許下一次重試進入。
     */
    void release(String messageId);
}
```

- **單機開發**：`InMemoryMessageDeduplicator`（`ConcurrentHashMap<String, Instant>` 或 Caffeine Cache + TTL）。
- **多實例正式環境**：替換為 Redis `SET key 1 NX EX <ttl>` 或關聯式資料庫 `UNIQUE(message_id)` 冪等表。

---

## 8. [Roadmap] 錯誤處理、重試與死信佇列（DLQ）策略

### 8.1 異常分類與處置矩陣

| 錯誤類別 | 範例 | 是否重試 | 最終處置 |
| :--- | :--- | :--- | :--- |
| **暫時性錯誤（Transient）** | 外部 HTTP 503、資料庫連線池滿、短暫網路逾時 | 是（有限次數 + 指數退避） | 重試耗盡後進入 DLQ，並對原訊息執行 `REJECTED`（不重投） |
| **永久性錯誤（Non-Retryable）** | `NonRetryableMessageException`、`IllegalArgumentException`、反序列化格式錯誤 | 否（立即終止） | 直接進入 DLQ，對原訊息執行 `REJECTED`（不重投） |
| **重複訊息（Duplicate）** | `deduplicator.tryAcquire()` 回傳 `false` 或領域業務冪等命中 | 否 | 記錄 Warn 日誌與指標後正常返回（`ACCEPTED`） |

### 8.2 容器層重試與 `ErrorHandler` 設計

1. **停用無限重投（已落地）**：`spring.amqp.listener.default-requeue-rejected: false`，杜絕毒藥訊息（Poison Pill）引發 CPU 100% 與日誌爆炸。
2. **受控重試（In-Memory Retry）**：於 `config/AmqpListenerConfiguration` 配置容器工廠 `adviceChain`，針對暫時性錯誤進行有限次指數退避重試（如 `500ms → 1s → 2s`），總耗時不可超過 Broker 的 Delivery / Lock 逾時。
3. **統一 `AmqpConsumerErrorHandler`**：實作 `org.springframework.util.ErrorHandler`，攔截重試耗盡之異常，記錄錯誤日誌與 Micrometer 失敗指標，並拋出 `AmqpRejectAndDontRequeueException`。

### 8.3 雙層 DLQ 防護設計

由於不同 AMQP 1.0 Broker 的原生 DLQ 機制不一致，生產環境建議採兩層可切換策略（**擇一啟用，避免重複進 DLQ**）：

1. **層級一：Broker 原生 DLQ（建議優先配置）**
   - **RabbitMQ 4.x**：於 `docker-compose/rabbitmq/definitions.json`（或正式環境 IaC）建立 `demo.dlx`（Direct Exchange）與對應 DLQ（Quorum Queue），並在主佇列 `arguments` 加上：
     ```json
     "arguments": {
       "x-queue-type": "quorum",
       "x-dead-letter-exchange": "demo.dlx",
       "x-dead-letter-routing-key": "demo.message.dlq",
       "x-delivery-limit": 5
     }
     ```
   - **ActiveMQ Artemis**：透過 `address-settings` 設定 `<dead-letter-address>DLQ</dead-letter-address>` 與 `<max-delivery-attempts>5</max-delivery-attempts>`。
   - **Azure Service Bus**：內建 `$deadletterqueue`，Broker 收到 `REJECTED` 或超過 `MaxDeliveryCount` 自動移入。
2. **層級二：應用層 Fallback DLQ（`DlqMessagePublisher`）**
   - 若底層 Broker 未配置原生 DLX，可透過 `AmqpMessageProducer` 將原始訊息連同診斷標頭（`x-original-destination`、`x-error-class`、`x-error-message`、`x-failed-at`）轉發至 `app.amqp.dlq-destination`。

---

## 9. [Roadmap] 安全性、連線韌性與可觀測性

### 9.1 傳輸加密（AMQPS / TLS）與憑證治理

Spring Boot 4.2 支援透過 `spring.amqp.ssl.*` 與集中式 SSL Bundles（`spring.ssl.bundle.*`）配置 AMQPS（預設埠 `5671`）：

```yaml
spring:
  ssl:
    bundle:
      pem:
        amqp-client:
          truststore:
            certificate: classpath:certs/ca.crt
  amqp:
    port: 5671
    ssl:
      enabled: true
      bundle: amqp-client
```

- 嚴禁將正式環境帳密寫入 `application.yml` 或 Git 儲存庫；統一透過環境變數（`AMQP_USERNAME`、`AMQP_PASSWORD`）或外部 Secret Manager（Kubernetes Secret / Vault / Azure Key Vault）注入。

### 9.2 可觀測性（Metrics、Logging、Health）

1. **事件稽核軌跡（已落地）**：所有出站 `DomainEvent` 均於同一資料庫交易寫入 `event_logs`（`EventLogEntity`），可透過 `GET /api/event-logs` 與 `GET /api/event-logs/correlation/{correlationId}` 即時查詢完整因果鏈路。
2. **結構化日誌（MDC，Roadmap）**：於 `AmqpMessageProducer` 與 `InboundEventDispatcher` 統一寫入 `messageId`、`correlationId` 至 SLF4J MDC，便於在 ELK / Loki / Cloud Logging 串聯端到端鏈路。
3. **Micrometer 指標（`AmqpMetricsRecorder`，Roadmap）**：
   - `amqp.messages.published`（Counter，tags: `status=success|failure`）
   - `amqp.messages.publish.duration`（Timer）
   - `amqp.messages.consumed`（Counter，tags: `status=success|duplicate|failure`）
   - `amqp.messages.consume.duration`（Timer）
   - `amqp.messages.dlq`（Counter）
4. **健康檢查與探針（Roadmap）**：啟用 Kubernetes Liveness（`/actuator/health/liveness`）與 Readiness（`/actuator/health/readiness`），並可按需加入 `AmqpBrokerHealthIndicator`。

---

## 10. 測試與本機多資源環境策略

### 10.1 測試分層設計

| 測試層級 | 測試類別與範圍 | 狀態 | 執行條件 |
| :--- | :--- | :--- | :--- |
| **Spring Context 裝配測試** | `AmqpModuleApplicationTests`（驗證 `AmqpClient`、`AmqpConnectionFactory`、`JacksonJsonMessageConverter`、`MethodAmqpMessageListenerContainerFactory`、`AmqpAppProperties`） | 已落地 | 完全離線 |
| **出站適配器單元測試** | `MessagePublisherAdapterTest`（成功發送、優先級對應、Broker 拒收、逾時、非法指令） | 已落地 | 完全離線 |
| **入站分派器單元測試** | `InboundEventDispatcherTest`（Scoped 策略匹配、未知事件處理、重複註冊防護） | 已落地 | 完全離線 |
| **UseCase 與 SAGA 測試** | `TransferSagaUseCaseTest`、`TransferSagaIntegrationTest`（正向完成、餘額不足、扣款後入帳失敗退款補償與 `EventLog` 驗證） | 已落地 | 完全離線 |
| **Web Slice 測試** | `AccountControllerTest`、`TransferControllerTest`（`@WebMvcTest` + `ProblemDetail` 驗證） | Roadmap | 完全離線 |
| **容器整合測試（`*IT.java`）** | `RabbitMqAmqp10IT`（`rabbitmq:4-management`）與 `ArtemisAmqp10IT`（`apache/activemq-artemis`）驗證跨 Broker 真實 AMQP 1.0 端到端收發與 DLX | Roadmap | 需 Docker（Testcontainers） |

### 10.2 本機多資源 Docker Compose 設計

採 `docker-compose/<資源名>/docker-compose.yml` 分目錄獨立管理（不建立額外自訂網路以保持單純），各資源參數化 Host Port 以避免多資源並存時撞埠：

- **RabbitMQ 4.x（已落地）**：[docker-compose/rabbitmq/docker-compose.yml](../../docker-compose/rabbitmq/docker-compose.yml)（Container 名稱 `amqp-rabbitmq4.x`），透過 `file: ${RABBITMQ_DEFINITIONS_FILE:-./definitions.json}` 外部載入拓撲定義：
  - 預設載入 `definitions.json`：含 `transfer.topic`、`account.topic`（2 個 Topic Exchanges）、`demo.message.queue`、`account.saga.queue`、`transfer.saga.reply.queue`（3 個 Quorum Queues）與 8 條 Bindings。
  - 切換 `definitions.minimal.json`：僅建立 `guest`/`guest` 帳號與 `/` 權限，留白供手動練習建置拓撲（詳見 [rabbitmq-saga-topology-setup.md](../testing/rabbitmq-saga-topology-setup.md)）。
- **ActiveMQ Artemis（Roadmap）**：`docker-compose/artemis/docker-compose.yml`（映像檔 `apache/activemq-artemis:latest-alpine`，透過 `-Dspring-boot.run.profiles=artemis` 驗證 Broker-Agnostic 能力）。

常用執行指令：

```powershell
# 1. 離線編譯與全部單元／整合測試（20 個測試案例）
.\mvnw.cmd clean test

# 2. 啟動本機 RabbitMQ 4.x 並執行應用程式
docker compose -f docker-compose/rabbitmq/docker-compose.yml up -d
.\mvnw.cmd spring-boot:run
```

---

## 11. 演進路線圖（Implementation Status & Next Phases）

### 已完成里程碑（Baseline — Done）
- **六角形架構與核心出站模組**：`AmqpAppProperties`（含 `domain-events` 路由與優先級）、`AmqpMessageProducer`（同步逾時 / 非同步 / Priority / `MessagePublishException`）、`MessagePublisherPort` / `MessagePublisherAdapter`（`BaseEvent`）、`DomainEventAmqpPublisher`（`DomainEvent` + `EventLogRecorder` + `AFTER_COMMIT`）。
- **Scoped 入站分派與異常處理**：`presentation/listener/{shared,account,transfer}/`（Scoped `InboundEventDispatcher`）、`default-requeue-rejected: false`、`presentation/advice/GlobalExceptionHandler`（`ProblemDetail`）。
- **SAGA 示範與工具整合**：`Transfer + Account` 雙聚合 SAGA、Rich JPA Entities（H2）、`EventLog` 查詢 API、OpenAPI 3 Swagger UI、外部化 RabbitMQ `definitions.json`、完整架構／設計／測試文件與 20 個全綠離線測試。

### 後續選配生產強化階段（Production Hardening Roadmap）
- **Phase A — 驗證與消費韌性**：引入 `spring-boot-starter-validation`、為 Request Resource 與 `AmqpAppProperties` 加上 Bean Validation；加入 `MessageDeduplicator`、容器層受控重試 `adviceChain`、`AmqpConsumerErrorHandler` 與原生/Fallback DLQ 配置。
- **Phase B — 連線韌性、TLS 與可觀測性**：新增 `config/AmqpClientConfiguration`（`ConnectionOptionsCustomizer` 重連與心跳）、SSL Bundles（AMQPS `5671`）、引入 `spring-boot-starter-actuator` 與 `AmqpMetricsRecorder`（Micrometer + MDC）。
- **Phase C — 多 Broker Profile 與容器整合測試**：補齊 `application-artemis.yml`、`application-servicebus.yml`、`docker-compose/artemis/docker-compose.yml` 與 Testcontainers `RabbitMqAmqp10IT` / `ArtemisAmqp10IT`（配置 `maven-failsafe-plugin` 與離線測試分離）。
