# EDA 開發實戰指南：如何基於 `amqp-module` 建立 Publish 與 Consume

> **適用對象**：準備基於 `amqp-module`（Spring Boot 4.2.0 通用 AMQP 1.0）開發事件驅動架構（EDA）功能的微服務開發者  
> **架構依據**：[AGENTS.md](../../.agents/AGENTS.md)（DDD + Clean / Hexagonal Architecture）  
> **延伸閱讀**：[event-architecture-design.md](../design/event-architecture-design.md)｜[inbound-event-dispatching-architecture.md](../architecture/inbound-event-dispatching-architecture.md)｜[amqp-orchestration-vs-choreography.md](../architecture/amqp-orchestration-vs-choreography.md)

---

## 1. EDA 端到端全景：Publish 與 Consume 如何對接

在本專案架構中，所有事件流向分為**發布端（Publish）**、**Broker 拓撲（RabbitMQ 4.x）**與**消費端（Consume）**三個階段，且兩端均符合開放封閉原則（OCP）：

```mermaid
flowchart LR
    subgraph Pub["Publish 端（雙軌擇一）"]
        Agg["Aggregate Root (DomainEvent)"] --> Repo["RepositoryAdapter.save()"]
        Repo --> Bridge["DomainEventAmqpPublisher (event_logs + AFTER_COMMIT)"]
        Bridge --> DomAsm["DomainEventAssembler (讀 application.yml)"]
        AppSvc["ApplicationService (BaseEvent)"] --> PubPort["MessagePublisherPort"]
        PubPort --> PubAdapter["MessagePublisherAdapter"]
        DomAsm --> Producer["AmqpMessageProducer (AmqpClient)"]
        PubAdapter --> Producer
    end

    subgraph Broker["RabbitMQ 4.x (AMQP 1.0)"]
        Ex["Topic Exchange (/exchanges/...)"] -->|Routing Key Binding| Q["Quorum Queue (/queues/...)"]
    end

    subgraph Sub["Consume 端（單事件直呼 / 多事件 SAGA 用 Scoped Dispatcher）"]
        Listener["Thin @AmqpListener"] --> Dispatcher["Scoped InboundEventDispatcher (各 SAGA 獨立實例)"]
        Dispatcher --> Handler["Scoped EventHandler (編譯期邊界隔離)"]
        Handler --> ACL["ResourceAssembler (防腐層)"]
        ACL --> UC["UseCase (port/in)"]
    end

    Producer -->|"JSON + x-event-name + x-correlation-id + priority"| Ex
    Q --> Listener
```

### 開始前先選對 Publish 路徑

| 情境 | 選用路徑 | 核心特徵 |
| :--- | :--- | :--- |
| **聚合根核心狀態變更**（如轉帳申請、帳戶扣款、發票開立） | **`DomainEvent` 路徑** | 與 DB 寫入同交易寫入 `event_logs`、`AFTER_COMMIT` 自動發布、路由集中於 `application.yml` |
| **純通知、非同步派工、點對點指令**（不涉特定 Aggregate 持久化） | **`BaseEvent` 路徑** | 由 Application Service 顯式呼叫 `MessagePublisherPort.publish(...)`，可即時指定位址與優先級 |

---

## 2. Publish 端：如何建立事件發布

以下以新增一個「發票開立通知（`InvoiceIssuedEvent`）」與「簡訊驗證碼通知（`OtpNotificationEvent`）」為例，示範兩條發布路徑的標準作法。

### 2.1 路徑 A：建立 `DomainEvent` 發布（推薦用於核心領域事件）

#### 步驟 1：定義純 Java 領域事件（`domain/<aggregate>/event/`）
- 嚴格遵守 `N + Ved + Event` 命名、純 Java（零 Spring/JPA/Jackson/Lombok），**絕不繼承 `BaseEvent`**。
- 實作統一根介面 [DomainEvent.java](../../src/main/java/com/example/amqp/domain/shared/event/DomainEvent.java)；若屬於跨聚合流程（如 SAGA），覆寫 `correlationId()` 回傳流程追蹤碼。

```java
package com.example.amqp.domain.invoice.event;

import com.example.amqp.domain.shared.event.DomainEvent;
import java.time.Instant;

public record InvoiceIssuedEvent(
        String eventId,
        String invoiceId,
        String correlationId,
        String customerId,
        long amount,
        Instant occurredAt
) implements DomainEvent {

    @Override
    public String aggregateId() {
        return invoiceId;
    }

    @Override
    public String correlationId() {
        return correlationId;
    }
}
```

#### 步驟 2：在 Aggregate Root 註冊事件並提供 `pullDomainEvents()`
```java
public final class Invoice {
    private final List<DomainEvent> domainEvents = new ArrayList<>();

    public static Invoice issue(String correlationId, String customerId, long amount) {
        Invoice invoice = ...;
        invoice.domainEvents.add(new InvoiceIssuedEvent(
                UUID.randomUUID().toString(), invoice.id.value(),
                correlationId, customerId, amount, Instant.now()));
        return invoice;
    }

    public List<DomainEvent> pullDomainEvents() {
        List<DomainEvent> snapshot = List.copyOf(this.domainEvents);
        this.domainEvents.clear();
        return snapshot;
    }
}
```

#### 步驟 3：在 package-private `RepositoryAdapter` 呼叫 `DomainEventAmqpPublisher`
於 `infrastructure/adapter/` 建立 `@Component`（package-private），只需一行即可同時享有 `event_logs` 原子寫入與 `AFTER_COMMIT` 發布：

```java
@Component
class InvoiceRepositoryAdapter implements InvoiceRepositoryPort {

    private final InvoiceJpaRepository jpaRepository;
    private final DomainEventAmqpPublisher domainEventPublisher;

    @Override
    public Invoice save(Invoice invoice) {
        InvoiceEntity persisted = jpaRepository.saveAndFlush(InvoiceEntity.fromDomain(invoice));
        domainEventPublisher.publishAfterCommit(invoice.pullDomainEvents());
        return persisted.toDomain();
    }
}
```

#### 步驟 4：在 `application.yml` 註冊路由與優先級（零修改 `DomainEventAssembler`！）
打開 [application.yml](../../src/main/resources/application.yml)，在 `app.amqp.domain-events` 補上路由（與選填的高優先級）：

```yaml
app:
  amqp:
    domain-events:
      routes:
        InvoiceIssuedEvent: /exchanges/invoice.topic/invoice.issued
      priorities:
        # 選填：預設為 4；若為補償或緊急事件可設為 9
        InvoiceVoidedEvent: 9
```

> [!TIP]
> `DomainEventAssembler` 會自動從 `AmqpAppProperties` 讀取上述設定，封裝 `AmqpMessagePayload` 並自動帶上 `x-event-name: InvoiceIssuedEvent`、`x-correlation-id` 與 `x-target-id` 標頭，**完全不需修改任何基礎設施 Java 程式**。

---

### 2.2 路徑 B：建立 `BaseEvent` 發布（用於非同步通知或點對點指令）

#### 步驟 1：定義實作 `BaseEvent` 的事件載體
實作 [BaseEvent.java](../../src/main/java/com/example/amqp/application/contract/event/BaseEvent.java)：

```java
public record OtpNotificationEvent(
        String eventId,
        String targetId,
        String phoneNumber,
        String code
) implements BaseEvent {

    @Override
    public EventPriority priority() {
        return EventPriority.HIGH; // AMQP 1.0 Priority = 9
    }
}
```

#### 步驟 2：在 ApplicationService 注入 `MessagePublisherPort` 發布
```java
public class NotificationCommandService {

    private final MessagePublisherPort messagePublisherPort;

    public void sendOtp(String userId, String phone, String code) {
        OtpNotificationEvent event = new OtpNotificationEvent(
                UUID.randomUUID().toString(), userId, phone, code);

        // 同步確認（等待 Broker Settlement）；高吞吐可改用 publishAsync(...)
        messagePublisherPort.publish(
                new PublishMessageCommand("/queues/demo.message.queue", event));
    }
}
```

---

## 3. Broker 拓撲：建立 Exchange、Queue 與 Binding

在 RabbitMQ 4.x（容器 `amqp-rabbitmq4.x`）中，將發布端的 Topic Exchange 與消費端的 Quorum Queue 透過 Routing Key 串接（完整指令與驗證細節見 [rabbitmq-saga-topology-setup.md](../testing/rabbitmq-saga-topology-setup.md)）：

```powershell
# 1. 建立發布端 Topic Exchange
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" exchanges declare --name "invoice.topic" --type "topic" --durable true

# 2. 建立消費端 Quorum Queue
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "notification.invoice.queue" --type "quorum" --durable true --auto-delete false

# 3. 精準綁定該消費者所需的 Routing Key（切勿隨意綁定 # 導致無關事件湧入）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "invoice.topic" --destination-type "queue" --destination "notification.invoice.queue" --routing-key "invoice.issued"
```

> 若需納入版本控管隨容器自動載入，同步將上述定義加入 [definitions.json](../../docker-compose/rabbitmq/definitions.json)。

---

## 4. Consume 端：如何建立事件消費（單事件直呼 vs. 多事件 Scoped 策略工廠）

所有入站事件統一透過 [ReceiveInboundEventResource.java](../../src/main/java/com/example/amqp/presentation/resource/in/ReceiveInboundEventResource.java) 接收，再由防腐層轉為強型別 Command。

> [!IMPORTANT]
> **何時該用 `InboundEventDispatcher`？**
> - **單一事件佇列**（例如通知服務只消費 `InvoiceIssuedEvent`）：**無須套用 Dispatcher**，直接在 `@AmqpListener` 透過 Assembler 轉 Command 呼叫 UseCase 即可。
> - **多事件佇列（例如 SAGA 參與／回覆佇列）**：為該 SAGA 建立專屬標記子介面（繼承 `InboundEventHandler`）與獨立的 **Scoped `InboundEventDispatcher`**，**切勿把全系統無關事件塞進同一個全域 Dispatcher**。

### 步驟 1：定義應用層 Command 與 Inbound Port（UseCase）
- `application/contract/command/SendInvoiceEmailCommand.java`（遵循 `V + N + Command`）
- `application/port/in/SendInvoiceEmailUseCase.java`（遵循 `...UseCase`）
- `application/service/NotificationCommandService.java`（實作 UseCase）

### 步驟 2：在表現層撰寫防腐層轉換（`presentation/assembler/`）
將通用的 `ReceiveInboundEventResource` 安全解析為強型別 Command（驗證必填欄位，絕不將 `Map` 傳入 Application / Domain）：

```java
public class NotificationEventResourceAssembler {

    public SendInvoiceEmailCommand toSendInvoiceEmailCommand(ReceiveInboundEventResource resource) {
        Map<String, Object> payload = resource.payload();
        return new SendInvoiceEmailCommand(
                String.valueOf(payload.get("invoiceId")),
                String.valueOf(payload.get("customerId")),
                ((Number) payload.get("amount")).longValue()
        );
    }
}
```

### 步驟 3：依消費者型態選擇實作方式

#### 情境 A：單一事件消費者（最簡直呼，不需 Dispatcher）
```java
public class NotificationAmqpListener {

    private final SendInvoiceEmailUseCase useCase;
    private final NotificationEventResourceAssembler assembler;

    @AmqpListener(id = "notificationInvoiceListener", addresses = "/queues/notification.invoice.queue")
    public void onMessage(ReceiveInboundEventResource resource) {
        useCase.send(assembler.toSendInvoiceEmailCommand(resource));
    }
}
```

#### 情境 B：多事件 SAGA 消費者（建立該 SAGA 專屬 Scoped Dispatcher）
1. 定義該 SAGA 專屬標記子介面（例如 `RefundSagaReplyEventHandler extends InboundEventHandler`）。
2. 於 `config/` 註冊該 SAGA 的各事件策略 Bean（宣告式 `of(...)` 或獨立類別皆可）。
3. 讓 Spring 僅注入 `List<RefundSagaReplyEventHandler>` 組裝成該監聽器專屬的 `InboundEventDispatcher`：

```java
@Bean
public RefundSagaReplyAmqpListener refundSagaReplyAmqpListener(
        List<RefundSagaReplyEventHandler> handlers) {
    return new RefundSagaReplyAmqpListener(
            new InboundEventDispatcher(RefundSagaReplyAmqpListener.QUEUE_ADDRESS, handlers));
}
```

監聽器本體保持 1 行委派：
```java
@AmqpListener(id = "refundSagaReplyListener", addresses = QUEUE_ADDRESS)
public void onMessage(
        ReceiveInboundEventResource resource,
        @Header(name = "x-event-name", required = false) String eventName) {
    dispatcher.dispatch(eventName, resource);
}
```

> 若同一 SAGA 邊界內重複註冊相同 `eventName`，啟動時會立即拋出 `IllegalStateException`（Fail-Fast）；不同 SAGA 之間則在編譯期即完全隔離。

---

## 5. 開發完成檢核清單（Quick Checklist）

每當您在 `amqp-module` 新增一組 EDA Publish / Consume 流程時，可依下表逐項確認：

### Publish 端
- [ ] `DomainEvent` 置於 `domain/<agg>/event/`、純 Java、命名為 `N + Ved + Event`、**未繼承 `BaseEvent`**。
- [ ] `RepositoryAdapter` 為 package-private `@Component`，呼叫 `domainEventPublisher.publishAfterCommit(aggregate.pullDomainEvents())`。
- [ ] `application.yml` 的 `app.amqp.domain-events.routes` 已新增事件對應路由（補償／緊急事件於 `priorities` 設為 `9`）。
- [ ] 若走 `BaseEvent` 路徑，改由 Application Service 透過 `MessagePublisherPort` 發布。

### Broker 拓撲
- [ ] 已於 RabbitMQ 4.x 建立對應 Topic Exchange、Quorum Queue 與精準 Routing Key Binding。
- [ ] 確認未將不相關事件（如 `*.created`）透過寬鬆萬用字元 `#` 誤綁入會拒收它的消費佇列。

### Consume 端
- [ ] 消費業務封裝於 `port/in/...UseCase`，由 `presentation/assembler/` 將 `ReceiveInboundEventResource` 轉成強型別 Command。
- [ ] 單一事件消費者直接於 `@AmqpListener` 委派 UseCase；多事件／SAGA 佇列則建立專屬標記子介面與 Scoped `InboundEventDispatcher`（不建立全域單例分派器）。

### 測試與驗證
- [ ] 已補齊 UseCase 單元測試（含 Gherkin Javadoc）與本地 H2 整合測試（驗證 `event_logs` 寫入、優先級與交易 Rollback 零幽靈事件）。
- [ ] 本機實測後透過 `GET /api/event-logs/correlation/{correlationId}` 核對全鏈路事件順序無誤。
- [ ] 執行 `.\mvnw.cmd clean verify` 確認全數測試通過（`BUILD SUCCESS`）。
