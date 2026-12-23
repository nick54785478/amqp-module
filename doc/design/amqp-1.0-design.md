# Spring Boot 4.2.0 通用 AMQP 1.0 設計與實作文件（`amqp-module`）

> **定案方向**：單一 Maven 模組 `amqp-module`，採用 **方案 B：通用 AMQP 1.0（`spring-boot-starter-amqp` / Apache Qpid ProtonJ2）**  
> **目標版本**：Spring Boot `4.2.0` / Spring AMQP `4.2.0`（`spring-amqp-client`） / Java `17`（相容 JDK 17–25）  
> **架構定位**：遵循 DDD + Clean / Hexagonal Architecture（Ports & Adapters）之微服務專案基底，內建雙軌事件出站（`BaseEvent` / `DomainEvent`）、事件日誌（`EventLog`）、Scoped 入站事件分派（`InboundEventDispatcher`）與最小化 `Transfer + Account` SAGA 範例。

---

## 1. 架構選型與背景

從 **Spring Boot 4.2.0** 起，官方將 AMQP / RabbitMQ 拆分為三種 Starter：

| 比較項目 | 本專案採用：通用 AMQP 1.0（方案 B） | RabbitMQ 原生 AMQP 1.0（方案 A） | 傳統 AMQP 0.9.1 |
| :--- | :--- | :--- | :--- |
| **Starter Artifact** | `spring-boot-starter-amqp` | `spring-boot-starter-amqp-rabbitmq` | `spring-boot-starter-rabbitmq` |
| **Test Starter** | `spring-boot-starter-amqp-test` | `spring-boot-starter-amqp-rabbitmq-test` | `spring-boot-starter-rabbitmq-test` |
| **Spring AMQP 模組** | `spring-amqp-client` | `spring-rabbitmq-client` | `spring-rabbit` |
| **底層 Client** | Apache Qpid ProtonJ2 (`protonj2-client`) | `com.rabbitmq.client:amqp-client` | `com.rabbitmq:amqp-client` |
| **適用 Broker** | **所有 AMQP 1.0 Broker**（RabbitMQ 4.x、ActiveMQ Artemis、Azure Service Bus、Solace 等） | 僅限 RabbitMQ 4.0+ | 僅限 RabbitMQ 3.x / 4.x |
| **設定前綴** | `spring.amqp.*` | `spring.amqp.rabbitmq.*` | `spring.rabbitmq.*` |
| **發送端 API** | `AmqpClient`（Fluent API，回傳 `CompletableFuture<Boolean>`） | `RabbitAmqpTemplate` | `RabbitTemplate` |
| **消費端註解** | `@AmqpListener(addresses = ...)` | `@RabbitListener` | `@RabbitListener` |
| **拓撲管理** | 不綁定特定 Broker，透過 AMQP 1.0 位址收發（Broker 端預先建立 Exchange / Queue） | `RabbitAmqpAdmin` 自動宣告 | `RabbitAdmin` 自動宣告 |

**選擇方案 B 的核心原因**：一套程式碼即可跨所有標準 AMQP 1.0 Broker 運作，僅需調整 `spring.amqp.*` 連線資訊與目標位址格式（`app.amqp.destination`、`app.amqp.domain-events.routes.*`），不綁定單一廠商專屬擴充。

---

## 2. 系統架構與自動配置

### 2.1 六角形架構與雙軌事件流

```mermaid
flowchart LR
    subgraph Presentation["Presentation Layer (Inbound Adapters)"]
        REST["REST Controllers\n(/api/accounts, /api/transfers, /api/event-logs)"]
        Listener["@AmqpListener\n(AccountSagaAmqpListener /\nTransferSagaReplyAmqpListener)"]
        Dispatcher["Scoped InboundEventDispatcher"]
    end

    subgraph Application["Application Layer (UseCases & Ports)"]
        UseCases["UseCases / Services\n(CommandService / QueryService)"]
        OutPorts["Outbound Ports\n(MessagePublisherPort /\n*RepositoryPort)"]
    end

    subgraph Domain["Domain Layer (Pure Java)"]
        Agg["Aggregates\n(Account / Transfer)\n+ DomainEvent"]
    end

    subgraph Infrastructure["Infrastructure Layer (Outbound Adapters)"]
        RepoAdapter["*RepositoryAdapter\n+ Rich JPA Entities (H2)"]
        DomainPub["DomainEventAmqpPublisher\n(EventLogRecorder + AFTER_COMMIT)"]
        MsgAdapter["MessagePublisherAdapter\n(BaseEvent)"]
        Producer["AmqpMessageProducer\n(AmqpClient / Qpid ProtonJ2)"]
    end

    Broker["AMQP 1.0 Broker\n(RabbitMQ 4.x / Artemis / Azure SB)"]

    REST --> UseCases
    Listener --> Dispatcher --> UseCases
    UseCases --> Agg
    UseCases --> OutPorts
    OutPorts --> RepoAdapter
    OutPorts --> MsgAdapter
    RepoAdapter --> DomainPub --> Producer
    MsgAdapter --> Producer
    Producer -->|AMQP 1.0 :5672| Broker
    Broker -->|AMQP 1.0 Delivery| Listener
```

### 2.2 Spring Boot 4.2.0 自動裝配核心 Bean

引入 `spring-boot-starter-amqp`（搭配 `spring-boot-starter-webmvc` 提供的 Jackson 3 `JsonMapper`）後，Spring Boot 4.2.0 的 `AmqpAutoConfiguration` 與 `AmqpAnnotationDrivenConfiguration` 會自動裝配以下核心 Bean：

1. **`org.apache.qpid.protonj2.client.Client`**：Qpid ProtonJ2 客戶端實例。
2. **`AmqpConnectionDetails` / `AmqpConnectionFactory`**：依 `spring.amqp.*` 建立連線，支援透過 `ConnectionOptionsCustomizer` Bean 自訂連線參數（如 TLS、Reconnect、SASL）。
3. **`JacksonJsonMessageConverter`**：自動以 Jackson 3 `tools.jackson.databind.json.JsonMapper` 建立，並同時注入 `AmqpClient` 與監聽器容器，不需手動撰寫過時的 `Jackson2JsonMessageConverter`。
4. **`AmqpClient`**：Fluent API 發送/接收客戶端，支援透過 `AmqpClientCustomizer` 客製化。
5. **`MethodAmqpMessageListenerContainerFactory`**：自動啟用 `@AmqpListener` 註解驅動消費端。

---

## 3. Maven 依賴與專案結構（`amqp-module`）

### 3.1 `pom.xml` 核心依賴

```xml
<groupId>com.example</groupId>
<artifactId>amqp-module</artifactId>

<dependencies>
    <!-- Spring Boot 4.2 Generic AMQP 1.0 (Qpid ProtonJ2 / spring-amqp-client) -->
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-amqp</artifactId>
    </dependency>

    <!-- Spring Boot 4 modular Spring MVC (內含 Jackson 3) -->
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-webmvc</artifactId>
    </dependency>

    <!-- Spring Data JPA + H2 嵌入式資料庫與 Web Console -->
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-jpa</artifactId>
    </dependency>
    <dependency>
        <groupId>com.h2database</groupId>
        <artifactId>h2</artifactId>
        <scope>runtime</scope>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-h2console</artifactId>
    </dependency>

    <!-- OpenAPI 3 / Swagger UI (SpringDoc 3.x) -->
    <dependency>
        <groupId>org.springdoc</groupId>
        <artifactId>springdoc-openapi-starter-webmvc-ui</artifactId>
        <version>${springdoc-openapi.version}</version>
    </dependency>

    <!-- Lombok（嚴禁於 domain/ 層使用，僅供外層樣板精簡） -->
    <dependency>
        <groupId>org.projectlombok</groupId>
        <artifactId>lombok</artifactId>
        <optional>true</optional>
    </dependency>

    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-configuration-processor</artifactId>
        <optional>true</optional>
    </dependency>

    <!-- Test starters -->
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-amqp-test</artifactId>
        <scope>test</scope>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-webmvc-test</artifactId>
        <scope>test</scope>
    </dependency>
</dependencies>
```

### 3.2 專案目錄結構

```text
amqp-module/
├── pom.xml
├── mvnw / mvnw.cmd
├── docker-compose/
│   └── rabbitmq/
│       ├── docker-compose.yml               # 純淨空白 RabbitMQ 4.x（amqp-rabbitmq4.x）
│       ├── docker-compose.saga.yml          # SAGA 拓撲覆寫檔（自動匯入 definitions.json）
│       └── definitions.json                 # 完整拓撲（4 Exchanges / 6 Quorum Queues / 11 Bindings）
├── doc/
│   ├── architecture/                        # 架構決策文件（編排 vs. 編舞、入站事件分派）
│   ├── design/                              # 詳細設計文件（本文件、方案 B 藍圖、事件架構、SAGA 範例與流程）
│   ├── guide/                               # EDA Publish / Consume 實戰開發指南
│   ├── knowledge/                           # AMQP 1.0 技術知識（Priority 機制等）
│   └── testing/                             # RabbitMQ 手動拓撲指令與 SAGA 測試劇本
└── src/
    ├── main/
    │   ├── java/com/example/amqp/
    │   │   ├── AmqpModuleApplication.java
    │   │   ├── config/                      # 全域配置層（AmqpAppProperties、AmqpConfiguration、SagaConfiguration、OpenApiConfiguration）
    │   │   ├── domain/                      # 純 Java 領域層（shared/event/DomainEvent、account/、transfer/）
    │   │   ├── application/                 # 應用層（contract/、port/in/、port/out/、service/、assembler/、exception/）
    │   │   ├── infrastructure/              # 基礎設施層（messaging/、persistence/、adapter/）
    │   │   └── presentation/                # 表現層（controller/、advice/、listener/{shared,account,transfer}/、resource/、assembler/）
    │   └── resources/
    │       └── application.yml
    └── test/
        ├── java/com/example/amqp/
        │   ├── AmqpModuleApplicationTests.java
        │   ├── application/service/TransferSagaUseCaseTest.java
        │   ├── infrastructure/adapter/MessagePublisherAdapterTest.java
        │   ├── infrastructure/adapter/TransferSagaIntegrationTest.java
        │   └── presentation/listener/shared/InboundEventDispatcherTest.java
        └── resources/
            └── application-test.yml
```

---

## 4. 設定檔與多 Broker 位址慣例

### 4.1 `application.yml`

Spring Boot 4.2 `spring-boot-amqp` 核心設定與本專案自訂 `app.amqp.*` 屬性如下（完整含註解版請見 [application.yml](../../src/main/resources/application.yml)）：

```yaml
spring:
  application:
    name: amqp-module
  datasource:
    url: jdbc:h2:mem:amqp_db;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE
    driver-class-name: org.h2.Driver
    username: sa
    password: ""
  h2:
    console:
      enabled: true
      path: /h2-console
  jpa:
    hibernate:
      ddl-auto: create
    open-in-view: false
  amqp:
    host: ${AMQP_HOST:localhost}
    port: ${AMQP_PORT:5672}
    # 重要：Spring Boot 4.2 通用 AMQP 1.0 不預設 guest/guest，須明確提供認證資訊
    username: ${AMQP_USERNAME:guest}
    password: ${AMQP_PASSWORD:guest}
    client:
      default-to-address: ${app.amqp.destination}
      completion-timeout: 30s
    listener:
      auto-startup: true
      concurrency: 1
      initial-credits: 50
      receive-timeout: 1s
      # 消費失敗時不重回原佇列，避免毒藥訊息無限重投
      default-requeue-rejected: false
      graceful-shutdown-period: 30s

app:
  amqp:
    # RabbitMQ 4.x 位址格式為 /queues/<queue-name> 或 /exchanges/<exchange>/<routing-key>
    # ActiveMQ Artemis / Azure Service Bus 可改為對應 Queue 名稱（如 demo.message.queue）
    destination: ${AMQP_DESTINATION:/queues/demo.message.queue}
    send-timeout: 10s
    durable: true
    domain-events:
      routes:
        AccountCreatedEvent: /exchanges/account.topic/account.created
        TransferRequestedEvent: /exchanges/transfer.topic/transfer.requested
        # ... 其餘領域事件路由集中於此配置（由 AmqpAppProperties 聚合管理）
      priorities:
        TransferCompensationStartedEvent: 9
        AccountDebitFailedEvent: 9
        AccountCreditFailedEvent: 9
        AccountRefundedEvent: 9
```

### 4.2 不同 AMQP 1.0 Broker 的目標位址對照

| Broker | `AMQP_DESTINATION` / 路由範例 | 備註 |
| :--- | :--- | :--- |
| **RabbitMQ 4.x** | `/queues/demo.message.queue` 或 `/exchanges/<ex>/<rk>` | RabbitMQ 4.0+ 核心原生支援 AMQP 1.0（埠 5672），需預先建立 Exchange / Queue（`docker-compose/rabbitmq/docker-compose.yml` 為純淨空白供手動建置；疊加 `docker-compose.saga.yml` 可自動載入 `definitions.json`） |
| **ActiveMQ Artemis** | `demo.message.queue` | 預設 AMQP 埠 5672，支援自動建立位址/Queue |
| **Azure Service Bus** | `<queue-name>` | 透過 AMQP over TLS (`5671`) 與 SAS key 認證 |

---

## 5. 核心程式碼設計

### 5.1 出站發送端（`AmqpMessageProducer` + `AmqpClient` Fluent API）

全系統統一由 `infrastructure/messaging/producer/AmqpMessageProducer` 封裝 `AmqpClient`（同時服務 `BaseEvent` 與 `DomainEvent` 兩條出站路徑）：

```java
AmqpClient.SendSpec.ConvertAndSendSpec spec = amqpClient.to(message.destination())
        .body(body)
        .messageId(body.id())
        .durable(durable)
        .priority(body.priority())
        .header(AmqpMessageHeaders.TARGET_ID, body.targetId())
        .header(AmqpMessageHeaders.SCHEMA_VERSION, body.schemaVersion())
        .header(AmqpMessageHeaders.CORRELATION_ID, body.correlationId());
```

`send()` 回傳 `CompletableFuture<Boolean>`，代表 Broker 是否已接收並確認（settled / accepted）該筆 AMQP 1.0 訊息；`AmqpMessageProducer` 同步與非同步方法皆內建逾時保護與 `MessagePublishException` 統一封裝。

### 5.2 入站消費端（`@AmqpListener` + Scoped `InboundEventDispatcher`）

監聽器位於表現層（`presentation/listener/`），以「每條 Queue / 每個 SAGA 專屬一個 Scoped `InboundEventDispatcher`」模式將入站事件分派給對應的 `UseCase`：

```java
@AmqpListener(addresses = "/queues/account.saga.queue")
public void onAccountSagaEvent(ReceiveInboundEventResource resource) {
    accountSagaEventDispatcher.dispatch(resource);
}
```

### 5.3 離線測試設定（`application-test.yml`）

在沒有啟動本機 Broker 的環境下，透過關閉監聽器自動啟動確保 `@SpringBootTest` 可穩定通過：

```yaml
spring:
  amqp:
    listener:
      auto-startup: false
```

---

## 6. 驗證方式

1. **離線編譯、測試與打包（不需 Docker / Broker）**：
   ```powershell
   .\mvnw.cmd clean test
   ```
   - 驗證 `AmqpClient`、`AmqpConnectionFactory`、`JacksonJsonMessageConverter`、`MethodAmqpMessageListenerContainerFactory` 自動裝配成功。
   - 驗證 `MessagePublisherAdapter`、`TransferSagaUseCase`、`InboundEventDispatcher` 與完整 `Transfer + Account` SAGA 整合流程（含 `EventLog` 落表）。
2. **本機 RabbitMQ 4.x AMQP 1.0 端到端測試（需 Docker）**：
   ```powershell
   # 疊加覆寫檔自動載入 definitions.json（含完整 SAGA 拓撲）
   docker compose -f docker-compose/rabbitmq/docker-compose.yml -f docker-compose/rabbitmq/docker-compose.saga.yml up -d
   .\mvnw.cmd spring-boot:run
   ```
   - 若要練習手動建立拓撲，直接啟動 `docker compose -f docker-compose/rabbitmq/docker-compose.yml up -d` 即可取得純淨空白容器（詳見 [rabbitmq-saga-topology-setup.md](../testing/rabbitmq-saga-topology-setup.md)）。
   - 啟動後可存取：
     - **Swagger UI**：`http://localhost:8080/swagger-ui.html`
     - **H2 Console**：`http://localhost:8080/h2-console`（JDBC URL：`jdbc:h2:mem:amqp_db`）
     - **RabbitMQ Management UI**：`http://localhost:15672`（`guest` / `guest`，可確認連線協定為 `AMQP 1.0`）

---

## 7. 延伸閱讀與文件索引

| 文件 | 說明 |
| :--- | :--- |
| [amqp-1.0-plan-b-design.md](./amqp-1.0-plan-b-design.md) | 方案 B 實作現況與生產強化藍圖（連線重連、TLS、DLQ、冪等、可觀測性、多 Broker Profile） |
| [event-architecture-design.md](./event-architecture-design.md) | 雙軌事件架構：`BaseEvent`（應用層主動發送）vs. `DomainEvent`（領域狀態變更事件） |
| [inbound-event-dispatcher-design.md](./inbound-event-dispatcher-design.md) | Scoped `InboundEventDispatcher` 入站事件策略工廠設計 |
| [saga-domain-event-example.md](./saga-domain-event-example.md) | `Transfer + Account` SAGA 領域事件範例與實作說明 |
| [eda-publish-consume-guide.md](../guide/eda-publish-consume-guide.md) | 以 Publish / Consume 視角切入的 EDA 實戰開發指南 |
| [amqp-orchestration-vs-choreography.md](../architecture/amqp-orchestration-vs-choreography.md) | AMQP 1.0 編排（Orchestration）vs. 編舞（Choreography）架構選型指南 |
| [amqp-priority.md](../knowledge/amqp-priority.md) | AMQP 1.0 訊息優先級與 RabbitMQ 4.x 行為解析 |
