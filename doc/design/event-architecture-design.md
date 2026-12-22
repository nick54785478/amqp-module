# 事件架構設計文件：`BaseEvent` 與 `DomainEvent` 雙軌定位與實作規範

> **適用範圍**：所有以 `amqp-module`（Spring Boot 4.2.0 通用 AMQP 1.0）為基底開發之微服務  
> **架構依據**：[AGENTS.md](../../.agents/AGENTS.md)（DDD + Clean / Hexagonal Architecture）  
> **核心原則**：系統對外發送的所有 Event（Message），均歸屬於 **`BaseEvent`（應用／整合事件）** 或 **`DomainEvent`（領域事件）** 兩大體系的子類。

---

## 1. 背景與核心定位

在事件驅動架構（EDA）結合領域驅動設計（DDD）的微服務系統中，並非所有送往 AMQP 1.0 Broker 的訊息都具備相同的業務語意與生命週期：

1. **`BaseEvent`（應用層整合／派發事件）**：
   - 定義於 `application/contract/event/`，由 **Application Service / UseCase** 顯式主動透過 `MessagePublisherPort` 發布。
   - 面向**跨服務協作、非同步任務派發與外部通知**，不一定綁定特定 Aggregate 的資料庫持久化交易。
2. **`DomainEvent`（領域層狀態變更事件）**：
   - 統一根介面定義於 `domain/shared/event/DomainEvent`，各聚合的具體事件置於 `domain/<aggregate>/event/`，由 **Aggregate Root** 在執行業務行為、改變核心狀態時內部產生。
   - 由 **Infrastructure 層的持久化適配器（`XxxRepositoryAdapter`）搭配統一的 `DomainEventAmqpPublisher` + `DomainEventAssembler`**，於儲存聚合根時自動擷取並透過 AMQP 1.0 發布，確保「領域狀態變更」與「事件對外宣告」綁定於同一業務寫入流程。

---

## 2. 雙軌事件發布架構全景

### 2.1 層級歸屬與發送路徑

```mermaid
flowchart LR
    subgraph App["Application Layer (UseCase / ApplicationService)"]
        UC1["UseCase A (Explicit Publish)"]
        UC2["UseCase B (Aggregate Mutation)"]
        PubPort["MessagePublisherPort (port/out)"]
        RepoPort["XxxRepositoryPort (port/out)"]
    end

    subgraph Dom["Domain Layer (Future Microservice - Pure Java)"]
        Agg["Aggregate Root"]
        DomEvt["DomainEvent (domain/agg/event)"]
        Agg -->|"register"| DomEvt
    end

    subgraph Infra["Infrastructure Layer (Outbound Adapters)"]
        PubAdapter["MessagePublisherAdapter"]
        RepoAdapter["XxxRepositoryAdapter"]
        JpaRepo["XxxJpaRepository (DB)"]
        DomBridge["DomainEventAmqpPublisher (AFTER_COMMIT)"]
        Producer["AmqpMessageProducer (AmqpClient)"]
    end

    Broker["AMQP 1.0 Broker"]

    UC1 -->|"PublishMessageCommand(BaseEvent)"| PubPort
    PubPort --> PubAdapter
    PubAdapter --> Producer

    UC2 -->|"business method"| Agg
    UC2 -->|"save(aggregate)"| RepoPort
    RepoPort --> RepoAdapter
    RepoAdapter -->|"1. persist entity"| JpaRepo
    RepoAdapter -->|"2. pullDomainEvents()"| DomBridge
    DomBridge -->|"3. after commit"| Producer

    Producer -->|"AMQP 1.0 (AmqpMessagePayload)"| Broker
```

### 2.2 兩種發布時序比較

```mermaid
sequenceDiagram
    participant App as ApplicationService
    participant Agg as Aggregate Root
    participant PubPort as MessagePublisherPort
    participant Repo as XxxRepositoryAdapter
    participant DB as Database
    participant Bridge as DomainEventAmqpPublisher
    participant MQ as AmqpMessageProducer / Broker

    Note over App,MQ: 路徑 A：BaseEvent（應用層主動發布）
    App->>PubPort: publish(new PublishMessageCommand(baseEvent))
    PubPort->>MQ: send(destination, AmqpMessagePayload, priority)
    MQ-->>App: MessagePublishedResult

    Note over App,MQ: 路徑 B：DomainEvent（持久化適配器自動發布）
    App->>Agg: confirm() / updateStatus()
    Agg->>Agg: register(XxxConfirmedEvent)
    App->>Repo: save(aggregate)
    Repo->>DB: INSERT / UPDATE Entity
    Repo->>Agg: pullDomainEvents()
    Repo->>Bridge: publishAfterCommit(events)
    DB-->>Repo: Transaction COMMIT
    Bridge->>MQ: send(destination, AmqpMessagePayload)
```

---

## 3. `BaseEvent` 與 `DomainEvent` 完整比較表

| 比較維度 | `BaseEvent`（應用／整合事件） | `DomainEvent`（領域事件） |
| :--- | :--- | :--- |
| **核心語意** | 對外發布的整合訊息、通知或非同步任務載體 | 領域聚合根狀態變更後**已經發生**的不可變業務事實 |
| **所屬分層與套件** | `application/contract/event/`（由 `amqp-module` 提供） | 根介面 `domain/shared/event/DomainEvent`，具體事件置於 `domain/<aggregate>/event/` |
| **技術與外層依賴** | 純 Java，位於 Application 層，可使用 `EventPriority` 等應用合約 | **絕對純 Java**，零框架依賴，**嚴禁**依賴 `application/`、`infrastructure/` 或 `BaseEvent` |
| **命名規範** | 具業務／整合語意（如 `SendNotificationEvent`、`ReportExportRequestedEvent`） | 嚴格遵循 `AGENTS.md` 規則 3-3：**`N + Ved + Event`**（如 `OrderCreatedEvent`、`TaskUpdatedEvent`） |
| **建立位置** | Application Service / UseCase | Aggregate Root 內部具備業務語意的行為方法 |
| **發布入口** | Application 層顯式呼叫 `MessagePublisherPort.publish(...)` | Infrastructure 層的 `XxxRepositoryAdapter.save(aggregate)` 內部自動觸發 |
| **底層技術管道** | `MessagePublisherAdapter` → `AmqpMessageProducer` | `XxxRepositoryAdapter` → 技術橋接器（如 `DomainEventAmqpPublisher`）→ `AmqpMessageProducer` |
| **與 DB 交易的關係** | 獨立發布，不強制綁定資料庫交易 | 強烈綁定 Aggregate 持久化交易（須於 `AFTER_COMMIT` 後送出，防範 Rollback 幽靈訊息） |
| **AMQP 優先級／位址控制** | 呼叫端可透過 `BaseEvent.priority()` 與 `PublishMessageCommand` 顯式指定位址、標頭與優先級 | 由 Infrastructure 層的路由／映射設定統一決定目標位址與優先級，不污染 Domain 模型 |
| **典型適用場景** | 發送 OTP／通知、非同步批次派工、跨服務整合指令、不涉 Aggregate 寫入之稽核事件 | 訂單建立／付款完成、任務狀態異動、庫存扣減完成等核心領域狀態變更 |

---

## 4. 整潔架構邊界與依賴禁令

> [!IMPORTANT]
> **`DomainEvent` 絕對不可繼承（`extends`）`BaseEvent`！**

依 [AGENTS.md](../../.agents/AGENTS.md) 第一條準則，`domain/` 層為核心領域，**嚴禁依賴任何外層（`application/` 或 `infrastructure/`）**。
- `BaseEvent` 位於 `application/contract/event/`，屬於應用層合約；若讓 `DomainEvent extends BaseEvent`，將造成 **Domain 反向依賴 Application**，直接破壞整潔架構依賴原則。
- 因此，兩者必須保持為**各自獨立的根介面**，並由最外層的 `infrastructure/` 負責將兩者各自轉換為統一的傳輸載體 `AmqpMessagePayload` 送進 AMQP 1.0：
  - `BaseEvent` 路徑：由 `MessagePublisherAdapter` + `AmqpMessageAssembler` 轉換。
  - `DomainEvent` 路徑：由 `XxxRepositoryAdapter` + 基礎設施層的 `DomainEventAmqpPublisher`（技術轉換器）轉換。

---

## 5. 路徑 A：`BaseEvent` 設計與使用方式（已內建於 `amqp-module`）

### 5.1 契約定義

位於 [BaseEvent.java](../../src/main/java/com/example/amqp/application/contract/event/BaseEvent.java)：

```java
public interface BaseEvent {

    /** 事件唯一識別符（對應 AMQP 1.0 message-id） */
    String eventId();

    /** 外部業務目標代碼（對應 x-target-id 標頭） */
    String targetId();

    /** AMQP 1.0 優先級（預設 EventPriority.NORMAL = 4） */
    default EventPriority priority() {
        return EventPriority.NORMAL;
    }
}
```

### 5.2 微服務實作範例

```java
// 1. 定義具體整合事件（實作 BaseEvent）
public record OtpNotificationEvent(
        String eventId,
        String targetId,
        String recipient,
        String code
) implements BaseEvent {

    @Override
    public EventPriority priority() {
        return EventPriority.HIGH;
    }
}

// 2. 在 ApplicationService 顯式透過 MessagePublisherPort 發送
public class AuthApplicationService {

    private final MessagePublisherPort messagePublisherPort;

    public void requestOtp(String userId, String recipient, String code) {
        OtpNotificationEvent event = new OtpNotificationEvent(
                UUID.randomUUID().toString(),
                userId,
                recipient,
                code
        );
        // 可使用預設位址，或指定特定 Topic/Queue 位址
        messagePublisherPort.publish(
                new PublishMessageCommand("/exchanges/notification.topic/otp.high", event)
        );
    }
}
```

---

## 6. 路徑 B：`DomainEvent` 設計與持久化自動發布機制（未來微服務擴充藍圖）

當微服務基於 `amqp-module` 開始建立 `domain/` 層時，依以下標準實作領域事件與自動發布管線：

### 6.1 Domain Layer（純 Java，零外層依賴）

全系統於 `domain/shared/event/` 集中定義單一根介面 [DomainEvent.java](../../src/main/java/com/example/amqp/domain/shared/event/DomainEvent.java)，各 Aggregate 垂直切片下的具體事件（`domain/<aggregate>/event/`）直接實作此介面，無須為每個 Aggregate 重複宣告專屬父介面：

```java
package com.example.amqp.domain.shared.event;

import java.time.Instant;

/**
 * 領域事件統一基底介面（純 Java，不依賴 BaseEvent 或任何框架）。
 */
public interface DomainEvent {
    String eventId();
    String aggregateId();
    Instant occurredAt();
    default String correlationId() {
        return eventId();
    }
}

/**
 * 訂單已下單領域事件（遵循 N + Ved + Event 命名規範）。
 */
public record OrderPlacedEvent(
        String eventId,
        String orderId,
        String sagaId,
        String customerId,
        String productId,
        int quantity,
        long totalAmount,
        Instant occurredAt
) implements DomainEvent {

    @Override
    public String aggregateId() {
        return orderId;
    }

    @Override
    public String correlationId() {
        return sagaId;
    }
}
```

Aggregate Root 在狀態異動方法內註冊事件，並統一提供 `List<DomainEvent> pullDomainEvents()` 供持久化適配器擷取並清空：

```java
public final class Order {
    private final List<DomainEvent> domainEvents = new ArrayList<>();

    public static Order place(String customerId, String productId, int quantity, long totalAmount) {
        Order order = ...;
        order.domainEvents.add(new OrderPlacedEvent(...));
        return order;
    }

    public List<DomainEvent> pullDomainEvents() {
        List<DomainEvent> snapshot = List.copyOf(this.domainEvents);
        this.domainEvents.clear();
        return snapshot;
    }
}
```

### 6.2 Infrastructure Layer：`XxxRepositoryAdapter` 自動派發

在個別 Domain 的 `RepositoryAdapter` 內，於持久化成功後直接將 `List<DomainEvent>` 交由統一的 `DomainEventAmqpPublisher`（內部委派單一 `DomainEventAssembler` 組裝路由與優先級）於交易提交後送出：

```java
@Component
class OrderRepositoryAdapter implements OrderRepositoryPort {

    private final OrderJpaRepository orderJpaRepository;
    private final OrderEntityMapper orderEntityMapper;
    private final DomainEventAmqpPublisher domainEventPublisher;

    @Override
    public Order save(Order order) {
        // 1. 持久化領域狀態
        OrderEntity persisted = orderJpaRepository.saveAndFlush(orderEntityMapper.toEntity(order));

        // 2. 擷取聚合根累積的領域事件，交由技術層於交易提交後統一組裝並發布至 AMQP 1.0
        domainEventPublisher.publishAfterCommit(order.pullDomainEvents());
        return orderEntityMapper.toDomain(persisted);
    }
}
```

### 6.3 交易一致性防護（`AFTER_COMMIT`）

> [!WARNING]
> 若直接在 `@Transactional` 方法中尚未 Commit 前同步呼叫 `AmqpMessageProducer.send(...)`，一旦後續發生例外導致資料庫 Rollback，下游微服務將會收到「資料庫裡根本不存在的幽靈事件」。

Infrastructure 層的 `DomainEventAmqpPublisher` 應採以下設計之一確保一致性：
1. **標準作法（Spring 交易同步）**：透過 Spring `ApplicationEventPublisher` 先發送內部事件，再由 `@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)` 接手呼叫 [AmqpMessageProducer.java](../../src/main/java/com/example/amqp/infrastructure/messaging/producer/AmqpMessageProducer.java) 送出至 AMQP 1.0 Broker（若當前無活躍交易則立即發送）。
2. **進階強一致性作法（未來選配）**：若系統無法容忍「DB Commit 成功後瞬間進程崩潰導致 AMQP 訊息未送出」的極端情況，可於同一個 `XxxRepositoryAdapter` 交易內寫入持久化事件表再由背景排程補發。

---

## 7. 統一傳輸信封與消費端對接

不論事件源自 `BaseEvent`（路徑 A）或 `DomainEvent`（路徑 B），最終進入 `infrastructure/messaging/producer/AmqpMessageProducer` 時，皆封裝為一致的 [AmqpMessagePayload.java](../../src/main/java/com/example/amqp/infrastructure/messaging/contract/payload/AmqpMessagePayload.java)：

| AMQP 傳輸欄位 | 來自 `BaseEvent` 路徑 | 來自 `DomainEvent` 路徑（由技術橋接器映射） |
| :--- | :--- | :--- |
| `id`（AMQP `message-id`） | `baseEvent.eventId()` | `domainEvent.eventId()` |
| `targetId`（Header `x-target-id`） | `baseEvent.targetId()` | `domainEvent.aggregateId()`（聚合根識別碼） |
| `priority`（AMQP `priority`） | `baseEvent.priority()` | 由 `DomainEventAssembler` 統一決定（常規 `4`、SAGA 補償/失敗 `9`） |
| `correlationId` | 呼叫端傳入或自動帶入 `id` | `domainEvent.correlationId()`（SAGA 帶入 `sagaId`，非 SAGA 預設 `eventId`） |
| `payload` | `BaseEvent` 實例本身 | `DomainEvent` 實例（或經防腐層投影後的公開資料載體） |
| `createdAt` | 發布建立時間 | `domainEvent.occurredAt()` |

**好處**：下游消費端的 [AmqpMessageListener.java](../../src/main/java/com/example/amqp/presentation/listener/AmqpMessageListener.java) → [ConsumeMessageResource.java](../../src/main/java/com/example/amqp/presentation/resource/in/ConsumeMessageResource.java) → [ConsumeMessageUseCase.java](../../src/main/java/com/example/amqp/application/port/in/ConsumeMessageUseCase.java) 無需區分上游是走哪一條發布路徑，皆以單一標準化信封格式反序列化與追蹤。

---

## 8. 開發者選型決策指南

當你需要向外發送一筆 Event（Message）時，可依下表快速決定要實作哪一個父類：

| 判斷問題 | 建議選用 | 理由 |
| :--- | :--- | :--- |
| 事件是否直接代表某個 **Aggregate Root 的核心狀態變更**（例如訂單建立、退款完成、任務關閉）？ | **`DomainEvent`**（由 `XxxRepositoryAdapter` 發出） | 狀態與事件同生共死，由領域模型主動保證不變量與事件觸發，不依賴呼叫端記得手動發送。 |
| 事件是否為**純外部通知、非同步工作派發、重試指令或無資料庫寫入的觸發動作**（例如寄送 OTP、觸發匯出報表）？ | **`BaseEvent`**（由 `MessagePublisherPort` 發出） | 不需為此硬造一個無狀態 Aggregate 或 Repository，直接於 Application 層明確指定位址與優先級發送。 |
| 事件是否需要**同時滿足「Aggregate 狀態變更」且「對外暴露與內部領域結構不同的公開格式」**？ | **內部產生 `DomainEvent`，由 Infrastructure 橋接器轉譯為 `BaseEvent` 或公開 Payload 發出** | 避免內部領域模型變更直接破壞外部微服務契約（Anti-Corruption Layer）。 |
